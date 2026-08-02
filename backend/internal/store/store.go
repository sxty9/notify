// Package store is notify's persistence layer: a single embedded pure-Go SQLite table of
// per-user notifications with a monotonic autoincrement seq. That seq is the one spine that
// drives the SSE stream id (so a reconnecting client replays exactly what it missed via
// Last-Event-ID) and the unread badge. Writes are serialised by one mutex (SQLite max-open-
// conns is 1); committed rows are fanned out to live subscribers by the push hub.
package store

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// ErrNotFound is returned for a missing notification.
var ErrNotFound = errors.New("not found")

// Notification is one entry as it is stored, emitted over SSE and returned to the shell. Seq is
// the monotonic id; User routes it (never serialised — a client only ever sees its own).
type Notification struct {
	Seq     int64  `json:"seq"`
	ID      string `json:"id"`
	User    string `json:"-"`
	Service string `json:"service"`
	Title   string `json:"title"`
	Body    string `json:"body,omitempty"`
	URL     string `json:"url,omitempty"`
	Icon    string `json:"icon,omitempty"`
	Level   string `json:"level"`
	// Created is the FIRST time this notification was seen; it never moves once set.
	Created time.Time `json:"created"`
	// LastAt is the MOST RECENT time the same (user, Dedupe) disturbance arrived — equal to Created
	// for a one-off. Count is how often it has arrived: a recurrence updates this one row in place
	// rather than adding another, so the surface can show "still happening" without a flood of rows.
	LastAt time.Time `json:"lastAt"`
	Count  int64     `json:"count"`
	Read   bool      `json:"read"`
	// Dedupe is an optional idempotency key (never serialised to the client). A second Emit with the
	// same (user, Dedupe) does NOT add a row: it updates the existing one in place — bumping Count and
	// LastAt and refreshing the presentation — and is delivered (fanned out) only ONCE, on first sight.
	// So a fault recurring every few seconds reaches the user once and afterwards only updates.
	Dedupe string `json:"-"`
}

const schema = `
CREATE TABLE IF NOT EXISTS notifications(
  seq      INTEGER PRIMARY KEY AUTOINCREMENT,
  id       TEXT NOT NULL,
  user     TEXT NOT NULL,
  service  TEXT NOT NULL,
  title    TEXT NOT NULL,
  body     TEXT NOT NULL DEFAULT '',
  url      TEXT NOT NULL DEFAULT '',
  icon     TEXT NOT NULL DEFAULT '',
  level    TEXT NOT NULL DEFAULT 'info',
  dedupe   TEXT NOT NULL DEFAULT '',
  created  INTEGER NOT NULL,
  read_at  INTEGER NOT NULL DEFAULT 0,
  count    INTEGER NOT NULL DEFAULT 1,
  last_at  INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS notif_user ON notifications(user, seq);
`

// migrations are additive, idempotent ALTERs that bring an index created before recurrence tracking
// (count/last_at) up to the current shape. SQLite's ADD COLUMN has no IF NOT EXISTS, so re-running
// against an already-migrated index raises a "duplicate column" error, which is expected and ignored.
var migrations = []string{
	`ALTER TABLE notifications ADD COLUMN count INTEGER NOT NULL DEFAULT 1`,
	`ALTER TABLE notifications ADD COLUMN last_at INTEGER NOT NULL DEFAULT 0`,
}

// Store owns the SQLite database and the change observers.
type Store struct {
	db *sql.DB
	mu sync.Mutex // serialises mutations (one writer)

	subMu sync.RWMutex
	subs  []func(Notification)
}

// OnChange registers an observer invoked (synchronously, after commit) for every new
// notification. The push hub uses this to fan out to SSE clients; observers must not block.
func (s *Store) OnChange(fn func(Notification)) {
	s.subMu.Lock()
	s.subs = append(s.subs, fn)
	s.subMu.Unlock()
}

func (s *Store) emit(n Notification) {
	s.subMu.RLock()
	subs := s.subs
	s.subMu.RUnlock()
	for _, fn := range subs {
		fn(n)
	}
}

// Open initialises the data root and the SQLite index.
func Open(root string) (*Store, error) {
	if root == "" {
		root = "/var/lib/notify"
	}
	for _, d := range []string{root, filepath.Join(root, "index")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}
	db, err := sql.Open("sqlite", filepath.Join(root, "index", "notify.db")+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, err
	}
	for _, stmt := range migrations {
		if _, err := db.Exec(stmt); err != nil && !strings.Contains(err.Error(), "duplicate column") {
			_ = db.Close()
			return nil, err
		}
	}
	return &Store{db: db}, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

func randID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// Emit stores a new notification and fans it out to live subscribers. When dedupe is non-empty and
// a notification with the same (user, dedupe) already exists, no new row is created: the existing
// one is UPDATED IN PLACE (its occurrence count and last-seen time bumped, its wording refreshed)
// and returned with created=false, and nothing is pushed — so a disturbance that recurs is delivered
// exactly once and afterwards only quietly updated, never re-alerting a notice the user already read.
func (s *Store) Emit(n Notification) (Notification, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if n.Dedupe != "" {
		var seq, created, readAt, count int64
		var id string
		switch err := s.db.QueryRow(`SELECT seq,id,created,read_at,count FROM notifications WHERE user=? AND dedupe=? LIMIT 1`, n.User, n.Dedupe).Scan(&seq, &id, &created, &readAt, &count); err {
		case nil:
			// A recurrence of the same disturbance updates the existing row IN PLACE instead of adding a
			// second one: it bumps the occurrence count and last-seen time and refreshes the wording, but
			// KEEPS the identity (seq, id), the first-seen time and the read state, and does NOT fan out
			// again — the disturbance was already delivered once, and a notice the user already read must
			// not become attention-demanding anew. Reported with created=false and the original identity.
			now := time.Now()
			if _, err := s.db.Exec(
				`UPDATE notifications SET count=count+1,last_at=?,title=?,body=?,url=?,icon=?,level=? WHERE seq=?`,
				now.Unix(), n.Title, n.Body, n.URL, n.Icon, n.Level, seq,
			); err != nil {
				return Notification{}, false, err
			}
			if count < 1 {
				count = 1
			}
			n.Seq = seq
			n.ID = id
			n.Created = time.Unix(created, 0)
			n.LastAt = now
			n.Count = count + 1
			n.Read = readAt != 0
			return n, false, nil
		case sql.ErrNoRows:
			// fall through to insert
		default:
			return Notification{}, false, err
		}
	}

	n.ID = randID()
	if n.Created.IsZero() {
		n.Created = time.Now()
	}
	// A one-off's last-seen time is its first-seen time, and it has been seen once.
	if n.LastAt.IsZero() {
		n.LastAt = n.Created
	}
	n.Count = 1
	res, err := s.db.Exec(
		`INSERT INTO notifications(id,user,service,title,body,url,icon,level,dedupe,created,read_at,count,last_at) VALUES(?,?,?,?,?,?,?,?,?,?,0,1,?)`,
		n.ID, n.User, n.Service, n.Title, n.Body, n.URL, n.Icon, n.Level, n.Dedupe, n.Created.Unix(), n.LastAt.Unix(),
	)
	if err != nil {
		return Notification{}, false, err
	}
	if seq, err := res.LastInsertId(); err == nil {
		n.Seq = seq
	}
	s.emit(n)
	return n, true, nil
}

// listColumns is the standard projection for a Notification row, shared by every list query so
// the scan order in scanNotifications stays in lock-step with the SELECT.
const listColumns = `seq,id,service,title,body,url,icon,level,created,read_at,count,last_at`

// scanNotifications reads a full result set of listColumns into Notifications and closes rows.
func scanNotifications(rows *sql.Rows) ([]Notification, error) {
	defer rows.Close()
	var out []Notification
	for rows.Next() {
		var n Notification
		var created, readAt, count, lastAt int64
		if err := rows.Scan(&n.Seq, &n.ID, &n.Service, &n.Title, &n.Body, &n.URL, &n.Icon, &n.Level, &created, &readAt, &count, &lastAt); err != nil {
			return nil, err
		}
		n.Created = time.Unix(created, 0)
		n.Read = readAt != 0
		if count < 1 {
			count = 1
		}
		n.Count = count
		if lastAt == 0 {
			lastAt = created // legacy rows migrated in: the only occurrence is the first one
		}
		n.LastAt = time.Unix(lastAt, 0)
		out = append(out, n)
	}
	return out, rows.Err()
}

// List returns the caller's most recent notifications (newest first, capped at limit) and the
// count of unread ones. The page and the unread count are read inside one transaction so the pair
// is always a single consistent snapshot: a notification committed concurrently can never appear
// in the count without appearing in the page (no observable intermediate state).
func (s *Store) List(user string, limit int) ([]Notification, int, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	tx, err := s.db.Begin()
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback() // no-op once Commit succeeds; releases the read snapshot on any error path
	rows, err := tx.Query(
		`SELECT `+listColumns+` FROM notifications WHERE user=? ORDER BY seq DESC LIMIT ?`,
		user, limit,
	)
	if err != nil {
		return nil, 0, err
	}
	out, err := scanNotifications(rows)
	if err != nil {
		return nil, 0, err
	}
	var unread int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM notifications WHERE user=? AND read_at=0`, user).Scan(&unread); err != nil {
		return nil, 0, err
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return out, unread, nil
}

// MarkRead marks the given notification ids (scoped to the caller) as read.
func (s *Store) MarkRead(user string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().Unix()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	stmt, err := tx.Prepare(`UPDATE notifications SET read_at=? WHERE user=? AND id=? AND read_at=0`)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	defer stmt.Close()
	for _, id := range ids {
		if _, err := stmt.Exec(now, user, id); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

// MarkAllRead marks every unread notification for the caller as read.
func (s *Store) MarkAllRead(user string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE notifications SET read_at=? WHERE user=? AND read_at=0`, time.Now().Unix(), user)
	return err
}

// MaxSeq returns the caller's highest notification seq (0 if none) — the SSE "hello" cursor.
func (s *Store) MaxSeq(user string) (int64, error) {
	var seq sql.NullInt64
	if err := s.db.QueryRow(`SELECT MAX(seq) FROM notifications WHERE user=?`, user).Scan(&seq); err != nil {
		return 0, err
	}
	return seq.Int64, nil
}

// ChangesSince returns the caller's notifications with seq greater than the given cursor, oldest
// first — the Last-Event-ID replay for a reconnecting SSE client.
func (s *Store) ChangesSince(user string, seq int64) ([]Notification, error) {
	rows, err := s.db.Query(
		`SELECT `+listColumns+` FROM notifications WHERE user=? AND seq>? ORDER BY seq ASC LIMIT 200`,
		user, seq,
	)
	if err != nil {
		return nil, err
	}
	return scanNotifications(rows)
}

// Compact trims history: it deletes read notifications older than `before`, and always keeps at
// least the most recent 100 per user (a floor so a burst isn't lost). Called on a daily ticker.
func (s *Store) Compact(before time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(
		`DELETE FROM notifications WHERE read_at<>0 AND created < ?
		 AND seq NOT IN (SELECT seq FROM notifications n2 WHERE n2.user=notifications.user ORDER BY seq DESC LIMIT 100)`,
		before.Unix(),
	)
	return err
}
