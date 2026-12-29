package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

const mxPromptsSchema = `
CREATE TABLE IF NOT EXISTS mx_prompts (
	event_id TEXT PRIMARY KEY,
	room_id TEXT NOT NULL,
	thread_id TEXT NOT NULL DEFAULT '',
	scope_kind TEXT NOT NULL CHECK (scope_kind IN ('task','mx')),
	scope_id TEXT NOT NULL DEFAULT '',
	question TEXT NOT NULL,
	options_json TEXT NOT NULL,
	status TEXT NOT NULL CHECK (status IN ('open','answered','closed')),
	answer TEXT NOT NULL DEFAULT '',
	answer_event_id TEXT NOT NULL DEFAULT '',
	delivery_status TEXT NOT NULL DEFAULT '' CHECK (delivery_status IN ('','delivered','failed')),
	close_reason TEXT NOT NULL DEFAULT '',
	poll_end_sent INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_mx_prompts_open_scope
	ON mx_prompts(room_id,scope_kind,scope_id) WHERE status='open' AND scope_id!='';
CREATE TABLE IF NOT EXISTS mx_prompt_cards (
	card_id TEXT PRIMARY KEY,
	poll_id TEXT NOT NULL REFERENCES mx_prompts(event_id)
);
CREATE TABLE IF NOT EXISTS mx_prompt_generations (
	poll_id TEXT PRIMARY KEY REFERENCES mx_prompts(event_id),
	generation TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mx_prompts_answer_event
	ON mx_prompts(room_id,answer_event_id) WHERE answer_event_id!='';
`

type MXPrompt struct {
	EventID, RoomID, ThreadID string
	CardID, Generation        string
	ScopeKind, ScopeID        string
	Question                  string
	Options                   []string
	Status, Answer            string
	AnswerEventID             string
	DeliveryStatus            string
	CloseReason               string
	PollEndSent               bool
	CreatedAt, UpdatedAt      time.Time
}

const mxPromptColumns = `event_id,room_id,thread_id,scope_kind,scope_id,question,options_json,
	status,answer,answer_event_id,delivery_status,close_reason,poll_end_sent,created_at,updated_at,
 COALESCE((SELECT generation FROM mx_prompt_generations WHERE poll_id=mx_prompts.event_id), '')`

// CreateMXPrompt registers the reply reference and supersedes the previous
// prompt in a task or connection in the same transaction.
func (s *Store) CreateMXPrompt(ctx context.Context, p MXPrompt, refKind string) error {
	options, err := json.Marshal(p.Options)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := formatTime(time.Now().UTC())
	if p.ScopeID != "" {
		if _, err := tx.ExecContext(ctx, closeMXPromptScopeSQL, "a new question was asked", now, p.RoomID, p.ScopeKind, p.ScopeID); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO mx_prompts
		(event_id,room_id,thread_id,scope_kind,scope_id,question,options_json,status,created_at,updated_at)
		VALUES (?,?,?,?,?,?,?,'open',?,?)`, p.EventID, p.RoomID, p.ThreadID, p.ScopeKind, p.ScopeID, p.Question, string(options), now, now); err != nil {
		return err
	}
	if p.ScopeKind == "task" {
		if _, err := tx.ExecContext(ctx, `INSERT INTO mx_prompt_generations(poll_id,generation)
			SELECT ?,value FROM kv WHERE key=?`, p.EventID, taskPromptGenerationKey(p.ScopeID)); err != nil {
			return err
		}
	}
	if p.CardID != "" {
		if _, err := tx.ExecContext(ctx, `INSERT INTO mx_prompt_cards(card_id,poll_id) VALUES (?,?)`, p.CardID, p.EventID); err != nil {
			return err
		}
	}
	for _, id := range []string{p.EventID, p.CardID} {
		if id == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO matrix_refs(room_id,event_id,kind,target,created_at)
			VALUES (?,?,?,?,?)`, p.RoomID, id, refKind, p.ScopeID, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func scanMXPrompt(row interface{ Scan(...any) error }) (*MXPrompt, error) {
	var p MXPrompt
	var options, created, updated string
	if err := row.Scan(&p.EventID, &p.RoomID, &p.ThreadID, &p.ScopeKind, &p.ScopeID, &p.Question, &options,
		&p.Status, &p.Answer, &p.AnswerEventID, &p.DeliveryStatus, &p.CloseReason, &p.PollEndSent, &created, &updated, &p.Generation); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(options), &p.Options); err != nil {
		return nil, err
	}
	var err error
	p.CreatedAt, err = parseTime(created)
	if err != nil {
		return nil, err
	}
	p.UpdatedAt, err = parseTime(updated)
	return &p, err
}

func (s *Store) GetMXPrompt(ctx context.Context, eventID string) (*MXPrompt, error) {
	return scanMXPrompt(s.db.QueryRowContext(ctx, `SELECT `+mxPromptColumns+` FROM mx_prompts WHERE event_id=COALESCE((SELECT poll_id FROM mx_prompt_cards WHERE card_id=?),?)`, eventID, eventID))
}

func (s *Store) FindMXPromptByAnswerEvent(ctx context.Context, roomID, eventID string) (*MXPrompt, error) {
	return scanMXPrompt(s.db.QueryRowContext(ctx, `SELECT `+mxPromptColumns+` FROM mx_prompts WHERE room_id=? AND answer_event_id=? AND answer_event_id!=''`, roomID, eventID))
}

func (s *Store) FindOpenMXPromptByScope(ctx context.Context, roomID, kind, scopeID string) (*MXPrompt, error) {
	return scanMXPrompt(s.db.QueryRowContext(ctx, `SELECT `+mxPromptColumns+` FROM mx_prompts WHERE room_id=? AND scope_kind=? AND scope_id=? AND status='open' AND scope_id!=''`, roomID, kind, scopeID))
}

func (s *Store) ClaimMXPromptAnswer(ctx context.Context, eventID, answer, answerEventID string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE mx_prompts SET status='answered',answer=?,answer_event_id=?,updated_at=?
		WHERE event_id=? AND status='open'`, answer, answerEventID, formatTime(time.Now().UTC()), eventID)
	return mxPromptChanged(res, err)
}

func (s *Store) MarkMXPromptDelivery(ctx context.Context, eventID, status string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE mx_prompts SET delivery_status=?,updated_at=?
		WHERE event_id=? AND status='answered' AND delivery_status=''`, status, formatTime(time.Now().UTC()), eventID)
	return err
}

func (s *Store) MarkMXPromptEndSent(ctx context.Context, eventID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE mx_prompts SET poll_end_sent=1,updated_at=?
		WHERE event_id=? AND status!='open'`, formatTime(time.Now().UTC()), eventID)
	return err
}

func (s *Store) CloseMXPrompt(ctx context.Context, eventID, reason string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE mx_prompts SET status='closed',close_reason=?,updated_at=? WHERE event_id=? AND status='open'`,
		reason, formatTime(time.Now().UTC()), eventID)
	return mxPromptChanged(res, err)
}

const closeMXPromptScopeSQL = `UPDATE mx_prompts SET status='closed',close_reason=?,updated_at=?
	WHERE room_id=? AND scope_kind=? AND scope_id=? AND status='open' AND scope_id!=''`

func (s *Store) CloseMXPromptByScope(ctx context.Context, roomID, kind, scopeID, reason string) (bool, error) {
	res, err := s.db.ExecContext(ctx, closeMXPromptScopeSQL, reason, formatTime(time.Now().UTC()), roomID, kind, scopeID)
	return mxPromptChanged(res, err)
}

func mxPromptChanged(result sql.Result, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

func (s *Store) ListPendingPollEnds(ctx context.Context, roomID string) ([]*MXPrompt, error) {
	return s.listMXPrompts(ctx, roomID, `poll_end_sent=0 AND (status='closed' OR (status='answered' AND delivery_status!=''))`)
}

func (s *Store) ListOpenStandalonePrompts(ctx context.Context, roomID string) ([]*MXPrompt, error) {
	return s.listMXPrompts(ctx, roomID, `status='open' AND scope_kind='mx'`)
}

func (s *Store) ListUndeliveredMXPromptAnswers(ctx context.Context, roomID string) ([]*MXPrompt, error) {
	return s.listMXPrompts(ctx, roomID, `status='answered' AND delivery_status=''`)
}

func (s *Store) listMXPrompts(ctx context.Context, roomID, where string) ([]*MXPrompt, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+mxPromptColumns+` FROM mx_prompts WHERE room_id=? AND (`+where+`) ORDER BY created_at,event_id`, roomID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var prompts []*MXPrompt
	for rows.Next() {
		p, err := scanMXPrompt(rows)
		if err != nil {
			return nil, err
		}
		prompts = append(prompts, p)
	}
	return prompts, rows.Err()
}

func taskPromptGenerationKey(taskID string) string {
	return "matrix:prompt_generation:" + taskID
}

func (s *Store) TaskPromptGeneration(ctx context.Context, taskID string) (string, error) {
	value, _, err := s.GetKV(ctx, taskPromptGenerationKey(taskID))
	return value, err
}
