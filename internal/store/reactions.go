package store

import (
	"context"
	"database/sql"
	"time"
)

const reactionSchema = `
CREATE TABLE IF NOT EXISTS matrix_reactions (
	room_id TEXT NOT NULL,
	target_event_id TEXT NOT NULL,
	scope_kind TEXT NOT NULL,
	scope_id TEXT NOT NULL,
	reaction_event_id TEXT NOT NULL DEFAULT '',
	emoji TEXT NOT NULL DEFAULT '',
	desired_emoji TEXT NOT NULL DEFAULT '',
	turn_gen INTEGER NOT NULL DEFAULT 0,
	updated_at TEXT NOT NULL,
	send_txn_id TEXT NOT NULL DEFAULT '',
	sending_emoji TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (room_id, target_event_id)
);
CREATE INDEX IF NOT EXISTS idx_matrix_reactions_scope ON matrix_reactions(room_id, scope_kind, scope_id, turn_gen);
CREATE INDEX IF NOT EXISTS idx_matrix_reactions_pending ON matrix_reactions(room_id)
WHERE emoji<>desired_emoji OR (reaction_event_id<>'' AND desired_emoji='') OR send_txn_id<>'';
`

type MatrixReaction struct {
	RoomID, TargetEventID, ScopeKind, ScopeID string
	ReactionEventID, Emoji, DesiredEmoji      string
	TurnGen                                   uint64
	SendTxnID, SendingEmoji                   string
}

type reactionWriter interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (s *Store) SetMatrixReactionDesired(ctx context.Context, r MatrixReaction) error {
	return setMatrixReactionDesired(ctx, s.db, r)
}

func setMatrixReactionDesired(ctx context.Context, db reactionWriter, r MatrixReaction) error {
	_, err := db.ExecContext(ctx, `INSERT INTO matrix_reactions
(room_id,target_event_id,scope_kind,scope_id,desired_emoji,turn_gen,updated_at) VALUES (?,?,?,?,?,?,?)
ON CONFLICT(room_id,target_event_id) DO UPDATE SET
scope_kind=excluded.scope_kind, scope_id=excluded.scope_id, desired_emoji=excluded.desired_emoji,
turn_gen=excluded.turn_gen, updated_at=excluded.updated_at
WHERE NOT (matrix_reactions.scope_kind='mx_root' AND (matrix_reactions.desired_emoji='✅' OR matrix_reactions.emoji='✅')
AND excluded.scope_kind='mx_root' AND excluded.desired_emoji='🔒')`,
		r.RoomID, r.TargetEventID, r.ScopeKind, r.ScopeID, r.DesiredEmoji, r.TurnGen, reactionTime())
	return err
}

// SetTaskLiveReaction promotes an admitted injection only while its execution owns the event.
func (s *Store) SetTaskLiveReaction(ctx context.Context, roomID, target string, gen uint64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE matrix_reactions SET desired_emoji='👀',updated_at=?
WHERE room_id=? AND target_event_id=? AND scope_kind='task' AND turn_gen=?`, reactionTime(), roomID, target, gen)
	return err
}

func (s *Store) MaxMatrixReactionTurn(ctx context.Context) (uint64, error) {
	var gen uint64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(turn_gen),0) FROM matrix_reactions`).Scan(&gen)
	return gen, err
}

const matrixReactionSelect = `SELECT room_id,target_event_id,scope_kind,scope_id,reaction_event_id,emoji,
desired_emoji,turn_gen,send_txn_id,sending_emoji FROM matrix_reactions`

func scanMatrixReaction(row interface{ Scan(...any) error }) (MatrixReaction, error) {
	var r MatrixReaction
	err := row.Scan(&r.RoomID, &r.TargetEventID, &r.ScopeKind, &r.ScopeID, &r.ReactionEventID, &r.Emoji,
		&r.DesiredEmoji, &r.TurnGen, &r.SendTxnID, &r.SendingEmoji)
	return r, err
}

func (s *Store) GetMatrixReaction(ctx context.Context, roomID, target string) (MatrixReaction, error) {
	return scanMatrixReaction(s.db.QueryRowContext(ctx, matrixReactionSelect+` WHERE room_id=? AND target_event_id=?`, roomID, target))
}

func (s *Store) ListPendingMatrixReactions(ctx context.Context, roomID string) ([]MatrixReaction, error) {
	rows, err := s.db.QueryContext(ctx, matrixReactionSelect+` WHERE room_id=? AND
(emoji<>desired_emoji OR (reaction_event_id<>'' AND desired_emoji='') OR send_txn_id<>'')`, roomID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []MatrixReaction
	for rows.Next() {
		r, err := scanMatrixReaction(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

// A persisted transaction ID lets reconciliation retrieve the bot's event ID
// even if the homeserver accepted the send just before the daemon exited.
func (s *Store) BeginMatrixReactionSend(ctx context.Context, r MatrixReaction, txnID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE matrix_reactions SET send_txn_id=?,sending_emoji=?,updated_at=?
WHERE room_id=? AND target_event_id=? AND desired_emoji=? AND reaction_event_id='' AND send_txn_id=''`,
		txnID, r.DesiredEmoji, reactionTime(), r.RoomID, r.TargetEventID, r.DesiredEmoji)
	return err
}

func (s *Store) SetMatrixReactionActual(ctx context.Context, r MatrixReaction, eventID, emoji string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE matrix_reactions SET reaction_event_id=?,emoji=?,send_txn_id='',
sending_emoji='',updated_at=? WHERE room_id=? AND target_event_id=?`, eventID, emoji, reactionTime(), r.RoomID, r.TargetEventID)
	return err
}

// UpsertTaskWithMatrixReactions makes a terminal task state and its cleanup
// visible in the same commit, including when the daemon exits before sending.
func (s *Store) UpsertTaskWithMatrixReactions(ctx context.Context, t *Task, roomID string, gen uint64, emoji, rootEmoji string) ([]string, error) {
	var targets []string
	err := s.upsertTask(ctx, t, func(tx *sql.Tx) error {
		if gen != 0 {
			rows, err := tx.QueryContext(ctx, `UPDATE matrix_reactions SET desired_emoji=?,turn_gen=0,updated_at=?
WHERE room_id=? AND scope_kind='task' AND scope_id=? AND turn_gen=? RETURNING target_event_id`,
				emoji, reactionTime(), roomID, t.ID, gen)
			if err != nil {
				return err
			}
			targets, err = scanEventIDs(rows)
			if err != nil {
				return err
			}
		}
		if t.MatrixThreadID != "" {
			targets = append(targets, t.MatrixThreadID)
			return setMatrixReactionDesired(ctx, tx, MatrixReaction{
				RoomID: roomID, TargetEventID: t.MatrixThreadID, ScopeKind: "task_root", ScopeID: t.ID, DesiredEmoji: rootEmoji,
			})
		}
		return nil
	})
	return targets, err
}

func (s *Store) UpsertInterruptedMatrixTask(ctx context.Context, t *Task, roomID string) error {
	return s.upsertTask(ctx, t, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE matrix_reactions SET
desired_emoji=CASE WHEN scope_kind='task' AND EXISTS (
	SELECT 1 FROM supplements WHERE task_id=? AND source_event_id=target_event_id AND consumed=0
) THEN '📥' ELSE '' END,turn_gen=0,updated_at=?
WHERE room_id=? AND scope_id=? AND (scope_kind='task_root' OR (scope_kind='task' AND turn_gen<>0))`,
			t.ID, reactionTime(), roomID, t.ID)
		return err
	})
}

func scanEventIDs(rows *sql.Rows) ([]string, error) {
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func reactionTime() string {
	return formatTime(time.Now().UTC())
}
