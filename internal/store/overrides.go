package store

import (
	"context"
	"database/sql"
	"time"
)

type RepoOverride struct {
	NameKey   string
	Name      string
	Payload   string
	Deleted   bool
	UpdatedAt time.Time
}

type OverrideQueries interface {
	GetConfigOverrides(context.Context) (map[string]string, error)
	SetConfigOverride(context.Context, string, string) error
	DeleteConfigOverride(context.Context, string) (bool, error)
	ListRepoOverrides(context.Context) ([]RepoOverride, error)
	UpsertRepoOverride(context.Context, RepoOverride) error
	DeleteRepoOverride(context.Context, string) (bool, error)
	ListTemplateKinds(context.Context) (map[string]string, error)
}

type overrideDB interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

type overrideQueries struct{ db overrideDB }

// UpdateOverrides serializes validation and writes across SQLite connections.
func (s *Store) UpdateOverrides(ctx context.Context, fn func(OverrideQueries) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Acquire the write lock before reading either override table.
	if _, err := tx.ExecContext(ctx, "UPDATE config_overrides SET value = value WHERE 0"); err != nil {
		return err
	}
	if err := fn(overrideQueries{tx}); err != nil {
		return err
	}
	return tx.Commit()
}

// ReadOverrides supplies a consistent snapshot of both override tables.
func (s *Store) ReadOverrides(ctx context.Context, fn func(OverrideQueries) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return fn(overrideQueries{tx})
}

func (q overrideQueries) GetConfigOverrides(ctx context.Context) (map[string]string, error) {
	rows, err := q.db.QueryContext(ctx, "SELECT key, value FROM config_overrides")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		out[key] = value
	}
	return out, rows.Err()
}

func (q overrideQueries) SetConfigOverride(ctx context.Context, key, value string) error {
	_, err := q.db.ExecContext(ctx, `
		INSERT INTO config_overrides(key, value, updated_at) VALUES (?, ?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
	`, key, value, formatTime(time.Now()))
	return err
}

func (q overrideQueries) DeleteConfigOverride(ctx context.Context, key string) (bool, error) {
	return deleteOverride(ctx, q.db, "DELETE FROM config_overrides WHERE key = ? COLLATE NOCASE", key)
}

func (q overrideQueries) ListRepoOverrides(ctx context.Context) ([]RepoOverride, error) {
	rows, err := q.db.QueryContext(ctx, "SELECT name_key, name, payload, deleted, updated_at FROM repo_overrides ORDER BY name_key")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RepoOverride
	for rows.Next() {
		var r RepoOverride
		var updated string
		if err := rows.Scan(&r.NameKey, &r.Name, &r.Payload, &r.Deleted, &updated); err != nil {
			return nil, err
		}
		r.UpdatedAt, err = parseTime(updated)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (q overrideQueries) UpsertRepoOverride(ctx context.Context, r RepoOverride) error {
	if r.Payload == "" {
		r.Payload = "{}"
	}
	if r.UpdatedAt.IsZero() {
		r.UpdatedAt = time.Now()
	}
	_, err := q.db.ExecContext(ctx, `
		INSERT INTO repo_overrides(name_key, name, payload, deleted, updated_at) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(name_key) DO UPDATE SET name = excluded.name, payload = excluded.payload,
			deleted = excluded.deleted, updated_at = excluded.updated_at
	`, r.NameKey, r.Name, r.Payload, boolToInt(r.Deleted), formatTime(r.UpdatedAt))
	return err
}

func (q overrideQueries) DeleteRepoOverride(ctx context.Context, nameKey string) (bool, error) {
	return deleteOverride(ctx, q.db, "DELETE FROM repo_overrides WHERE name_key = ?", nameKey)
}

func (q overrideQueries) ListTemplateKinds(ctx context.Context) (map[string]string, error) {
	rows, err := q.db.QueryContext(ctx, "SELECT name_key, kind FROM templates")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var key, kind string
		if err := rows.Scan(&key, &kind); err != nil {
			return nil, err
		}
		out[key] = kind
	}
	return out, rows.Err()
}

func deleteOverride(ctx context.Context, db overrideDB, query, key string) (bool, error) {
	result, err := db.ExecContext(ctx, query, key)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}
