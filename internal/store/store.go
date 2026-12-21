package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

type PushChange struct {
	Key     string
	Value   string
	Deleted bool
}

type PushResult struct {
	Key       string
	Rev       int64
	UpdatedAt int64
}

type Change struct {
	Key       string
	Value     string
	Deleted   bool
	Rev       int64
	UpdatedAt int64
}

type PullResult struct {
	Changes []Change
	HasMore bool
	Latest  int64
}

type GroupInfo struct {
	Group      string
	Rev        int64
	Keys       int
	Tombstones int
	CreatedAt  int64
	UpdatedAt  int64
}

type Store struct {
	db       *sql.DB
	serverID string
}

func sqliteDSN(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	slashed := filepath.ToSlash(abs)
	if !strings.HasPrefix(slashed, "/") {
		slashed = "/" + slashed
	}
	return "file://" + slashed + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)&_pragma=temp_store(MEMORY)", nil
}

func Open(path string) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("database path is empty")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if dir := filepath.Dir(abs); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create database directory: %w", err)
		}
	}
	dsn, err := sqliteDSN(abs)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("open database: %w", err)
	}
	schema := `
CREATE TABLE IF NOT EXISTS meta (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS groups (
	name TEXT PRIMARY KEY,
	rev INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS entries (
	group_name TEXT NOT NULL REFERENCES groups(name) ON DELETE CASCADE,
	value_key TEXT NOT NULL,
	value TEXT,
	deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
	rev INTEGER NOT NULL,
	updated_at INTEGER NOT NULL,
	PRIMARY KEY (group_name, value_key)
);
CREATE INDEX IF NOT EXISTS idx_entries_group_rev ON entries(group_name, rev);
`
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("initialize schema: %w", err)
	}
	serverID, err := ensureServerID(db)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("initialize server identity: %w", err)
	}
	return &Store{db: db, serverID: serverID}, nil
}

func ensureServerID(db *sql.DB) (string, error) {
	var serverID string
	err := db.QueryRow(`SELECT value FROM meta WHERE key = 'server_id'`).Scan(&serverID)
	if err == nil && serverID != "" {
		return serverID, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	serverID = hex.EncodeToString(raw)
	if _, err := db.Exec(`INSERT INTO meta(key, value) VALUES('server_id', ?) ON CONFLICT(key) DO NOTHING`, serverID); err != nil {
		return "", err
	}
	if err := db.QueryRow(`SELECT value FROM meta WHERE key = 'server_id'`).Scan(&serverID); err != nil {
		return "", err
	}
	return serverID, nil
}

func (s *Store) ServerID() string {
	return s.serverID
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) Push(ctx context.Context, group string, changes []PushChange) ([]PushResult, error) {
	results := make([]PushResult, 0, len(changes))
	if len(changes) == 0 {
		return results, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	now := time.Now().UnixMilli()
	if _, err := tx.ExecContext(ctx, `INSERT INTO groups(name, rev, created_at, updated_at) VALUES(?, 0, ?, ?) ON CONFLICT(name) DO NOTHING`, group, now, now); err != nil {
		return nil, err
	}
	var rev int64
	if err := tx.QueryRowContext(ctx, `SELECT rev FROM groups WHERE name = ?`, group).Scan(&rev); err != nil {
		return nil, err
	}
	for _, change := range changes {
		rev++
		var value any
		if !change.Deleted {
			value = change.Value
		}
		deleted := 0
		if change.Deleted {
			deleted = 1
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO entries(group_name, value_key, value, deleted, rev, updated_at)
VALUES(?, ?, ?, ?, ?, ?)
ON CONFLICT(group_name, value_key) DO UPDATE SET
	value = excluded.value,
	deleted = excluded.deleted,
	rev = excluded.rev,
	updated_at = excluded.updated_at`, group, change.Key, value, deleted, rev, now); err != nil {
			return nil, err
		}
		results = append(results, PushResult{Key: change.Key, Rev: rev, UpdatedAt: now})
	}
	if _, err := tx.ExecContext(ctx, `UPDATE groups SET rev = ?, updated_at = ? WHERE name = ?`, rev, now, group); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return results, nil
}

func (s *Store) Pull(ctx context.Context, group string, since int64, limit int) (PullResult, error) {
	result := PullResult{Changes: make([]Change, 0)}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return result, err
	}
	defer tx.Rollback()

	if err := tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT rev FROM groups WHERE name = ?), 0)`, group).Scan(&result.Latest); err != nil {
		return result, err
	}
	rows, err := tx.QueryContext(ctx, `
SELECT value_key, value, deleted, rev, updated_at
FROM entries
WHERE group_name = ? AND rev > ?
ORDER BY rev ASC
LIMIT ?`, group, since, limit+1)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var change Change
		var value sql.NullString
		var deleted int
		if err := rows.Scan(&change.Key, &value, &deleted, &change.Rev, &change.UpdatedAt); err != nil {
			return result, err
		}
		change.Deleted = deleted != 0
		if value.Valid {
			change.Value = value.String
		}
		result.Changes = append(result.Changes, change)
	}
	if err := rows.Err(); err != nil {
		return result, err
	}
	if len(result.Changes) > limit {
		result.HasMore = true
		result.Changes = result.Changes[:limit]
	}
	if err := tx.Commit(); err != nil {
		return result, err
	}
	return result, nil
}

func (s *Store) ListGroups(ctx context.Context) ([]GroupInfo, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT g.name, g.rev, g.created_at, g.updated_at,
	COALESCE(SUM(CASE WHEN e.deleted = 0 THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN e.deleted = 1 THEN 1 ELSE 0 END), 0)
FROM groups g
LEFT JOIN entries e ON e.group_name = g.name
GROUP BY g.name, g.rev, g.created_at, g.updated_at
ORDER BY g.name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := make([]GroupInfo, 0)
	for rows.Next() {
		var info GroupInfo
		if err := rows.Scan(&info.Group, &info.Rev, &info.CreatedAt, &info.UpdatedAt, &info.Keys, &info.Tombstones); err != nil {
			return nil, err
		}
		groups = append(groups, info)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return groups, nil
}
