package store

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode"

	"forge.lomia.uk/CarbonC/deardev/internal/runner"
)

const templatesSchema = `
CREATE TABLE IF NOT EXISTS templates (
	name_key TEXT PRIMARY KEY,
	name TEXT NOT NULL,
	kind TEXT NOT NULL DEFAULT 'initial',
	body TEXT NOT NULL,
	updated_at TEXT NOT NULL
);`

type Template struct {
	Name      string    `json:"name"`
	Kind      string    `json:"kind"`
	Body      string    `json:"body"`
	UpdatedAt time.Time `json:"updated_at"`
}

func TemplateKey(name string) string { return strings.ToLower(strings.TrimSpace(name)) }

func scanTemplate(row rowScanner) (Template, error) {
	var t Template
	var updated string
	if err := row.Scan(&t.Name, &t.Kind, &t.Body, &updated); err != nil {
		return t, err
	}
	var err error
	t.UpdatedAt, err = parseTime(updated)
	return t, err
}

func (s *Store) ListTemplates(ctx context.Context) ([]Template, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name,kind,body,updated_at FROM templates ORDER BY name_key`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	templates := []Template{}
	for rows.Next() {
		t, err := scanTemplate(rows)
		if err != nil {
			return nil, err
		}
		templates = append(templates, t)
	}
	return templates, rows.Err()
}

func (s *Store) GetTemplate(ctx context.Context, name string) (Template, error) {
	return scanTemplate(s.db.QueryRowContext(ctx, `SELECT name,kind,body,updated_at FROM templates WHERE name_key = ?`, TemplateKey(name)))
}

func (s *Store) UpsertTemplate(ctx context.Context, t Template) error {
	t.Name = strings.TrimSpace(t.Name)
	if t.Name == "" || strings.IndexFunc(t.Name, unicode.IsSpace) >= 0 || strings.HasPrefix(t.Name, "-") {
		return errors.New("template name must be a single token and cannot start with '-'")
	}
	if t.Kind == "" {
		t.Kind = "initial"
	}
	if err := runner.ValidateTemplateForKind(t.Kind, t.Body, true); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO templates(name_key,name,kind,body,updated_at) VALUES (?,?,?,?,?)
ON CONFLICT(name_key) DO UPDATE SET name=excluded.name,kind=excluded.kind,body=excluded.body,updated_at=excluded.updated_at`,
		TemplateKey(t.Name), t.Name, t.Kind, t.Body, formatTime(time.Now().UTC()))
	return err
}

func (s *Store) DeleteTemplate(ctx context.Context, name string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM templates WHERE name_key=?`, TemplateKey(name))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}
