package store

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"fmt"
	"time"
)

const mxSchema = `
CREATE TABLE IF NOT EXISTS mx_connections (
	id TEXT PRIMARY KEY,
	room_id TEXT NOT NULL,
	thread_id TEXT NOT NULL,
	mode TEXT NOT NULL,
	session_id TEXT NOT NULL,
	directory TEXT NOT NULL,
	session_key TEXT NOT NULL DEFAULT '',
	expires_at INTEGER NOT NULL,
	closed INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS mx_received (
	seq INTEGER PRIMARY KEY,
	room_id TEXT NOT NULL,
	event_id TEXT NOT NULL,
	connection_id TEXT NOT NULL,
	sender TEXT NOT NULL DEFAULT '',
	pending TEXT NOT NULL,
	received_at TEXT NOT NULL DEFAULT '',
	state TEXT NOT NULL DEFAULT '',
	UNIQUE (room_id, event_id)
);
CREATE INDEX IF NOT EXISTS idx_mx_received_connection ON mx_received(connection_id, seq);
`

const (
	MXQueued     = "queued"
	MXProcessing = "processing"
	MXDone       = "done"
	MXFailed     = "failed"
)

type MXConnection struct {
	ID, RoomID, ThreadID, Mode, SessionID, Directory, SessionKey string
	ShutdownToken                                                string `json:"-"`
	ExpiresAt                                                    time.Time
	ShortID, UnreadCount                                         int64
	HasProcessing                                                bool
	Agent, Title, AgentState, StateDetail, StateUpdatedAt        string
	AgentPID, AgentProcUID                                       int
	AgentProcStartTime                                           int64
	AgentProcComm                                                string
}

type MXProcessIdentity struct {
	PID, UID  int
	StartTime int64
	Comm      string
}

type MXStatusUpdate struct {
	State, Detail, Agent string
	DetailSet            bool
	Process              *MXProcessIdentity
}

type MXMessage struct {
	Seq        int64     `json:"seq"`
	EventID    string    `json:"event_id,omitempty"`
	Sender     string    `json:"sender,omitempty"`
	Body       string    `json:"body"`
	ReceivedAt time.Time `json:"received_at,omitempty"`
}

func (s *Store) migrateMXTables() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for _, table := range []struct {
		name string
		cols []struct{ name, def string }
	}{
		{
			name: "mx_connections",
			cols: []struct{ name, def string }{
				{"session_key", "TEXT NOT NULL DEFAULT ''"},
				{"shutdown_token", "TEXT NOT NULL DEFAULT ''"},
				{"short_id", "INTEGER NOT NULL DEFAULT 0"},
				{"agent", "TEXT NOT NULL DEFAULT ''"},
				{"title", "TEXT NOT NULL DEFAULT ''"},
				{"agent_state", "TEXT NOT NULL DEFAULT 'unknown'"},
				{"state_detail", "TEXT NOT NULL DEFAULT ''"},
				{"state_updated_at", "TEXT NOT NULL DEFAULT ''"},
				{"agent_pid", "INTEGER NOT NULL DEFAULT 0"},
				{"agent_proc_starttime", "INTEGER NOT NULL DEFAULT 0"},
				{"agent_proc_uid", "INTEGER NOT NULL DEFAULT -1"},
				{"agent_proc_comm", "TEXT NOT NULL DEFAULT ''"},
			},
		},
		{
			name: "mx_received",
			cols: []struct{ name, def string }{
				{"sender", "TEXT NOT NULL DEFAULT ''"},
				{"received_at", "TEXT NOT NULL DEFAULT ''"},
				{"state", "TEXT NOT NULL DEFAULT ''"},
			},
		},
	} {
		rows, err := tx.Query("PRAGMA table_info(" + table.name + ")")
		if err != nil {
			return fmt.Errorf("inspect %s schema: %w", table.name, err)
		}
		existing := map[string]bool{}
		for rows.Next() {
			var cid int
			var name, ctype string
			var notnull, pk int
			var dflt sql.NullString
			if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
				rows.Close()
				return err
			}
			existing[name] = true
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		for _, col := range table.cols {
			if !existing[col.name] {
				if _, err := tx.Exec("ALTER TABLE " + table.name + " ADD COLUMN " + col.name + " " + col.def); err != nil {
					return fmt.Errorf("add %s.%s column: %w", table.name, col.name, err)
				}
			}
		}
		if table.name == "mx_connections" && !existing["shutdown_token"] {
			if _, err := tx.Exec(`UPDATE mx_connections SET agent_pid=0, agent_proc_starttime=0,
agent_proc_uid=-1, agent_proc_comm=''`); err != nil {
				return fmt.Errorf("reset legacy Matrix process claims: %w", err)
			}
		}
	}
	if _, err := tx.Exec(`CREATE INDEX IF NOT EXISTS idx_mx_connections_session_key
		ON mx_connections(room_id, session_key) WHERE session_key <> '' AND closed = 0`); err != nil {
		return fmt.Errorf("index mx_connections session_key: %w", err)
	}
	if _, err := tx.Exec(`UPDATE mx_received SET state='queued' WHERE state='' AND pending<>''`); err != nil {
		return err
	}
	if _, err := tx.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_mx_connections_short_id
		ON mx_connections(short_id) WHERE short_id > 0`); err != nil {
		return err
	}
	if _, err := tx.Exec(`CREATE INDEX IF NOT EXISTS idx_matrix_refs_mx_target
		ON matrix_refs(room_id,target) WHERE kind='independent' AND target<>''`); err != nil {
		return err
	}
	if err := backfillMXShortIDs(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func backfillMXShortIDs(tx *sql.Tx) error {
	ctx := context.Background()
	rows, err := tx.QueryContext(ctx, `SELECT id FROM mx_connections WHERE short_id=0 AND closed=0 AND expires_at>?
ORDER BY rowid`, time.Now().UnixMilli())
	if err != nil {
		return err
	}
	ids, err := scanEventIDs(rows)
	if err != nil {
		return err
	}
	for _, id := range ids {
		shortID, err := nextMXShortID(ctx, tx)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE mx_connections SET short_id=? WHERE id=?`, shortID, id); err != nil {
			return err
		}
	}
	return nil
}

func nextMXShortID(ctx context.Context, tx *sql.Tx) (int64, error) {
	var id int64
	err := tx.QueryRowContext(ctx, `INSERT INTO kv(key,value,updated_at)
VALUES ('mx:next_short_id', (SELECT COALESCE(MAX(short_id),0)+1 FROM mx_connections WHERE short_id>0), ?)
ON CONFLICT(key) DO UPDATE SET value=MAX(CAST(kv.value AS INTEGER)+1, CAST(excluded.value AS INTEGER)),
updated_at=excluded.updated_at RETURNING value`, reactionTime()).Scan(&id)
	return id, err
}

func (s *Store) CreateMXConnection(ctx context.Context, c MXConnection) error {
	return s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		shortID, err := nextMXShortID(ctx, tx)
		if err != nil {
			return err
		}
		if c.AgentPID == 0 {
			c.AgentProcUID = -1
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO mx_connections
(id,room_id,thread_id,mode,session_id,directory,session_key,expires_at,short_id,agent,title,
agent_pid,agent_proc_starttime,agent_proc_uid,agent_proc_comm,shutdown_token,agent_state,state_updated_at)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,COALESCE(NULLIF(?,''),'unknown'),?)`,
			c.ID, c.RoomID, c.ThreadID, c.Mode, c.SessionID, c.Directory, c.SessionKey, c.ExpiresAt.UnixMilli(),
			shortID, c.Agent, c.Title, c.AgentPID, c.AgentProcStartTime, c.AgentProcUID, c.AgentProcComm, c.ShutdownToken, c.AgentState, c.StateUpdatedAt); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO matrix_refs(room_id,event_id,kind,target,created_at)
VALUES (?,?,'independent',?,?)`, c.RoomID, c.ThreadID, c.ID, formatTime(time.Now().UTC()))
		return err
	})
}

const activeMXConnections = `SELECT id,room_id,thread_id,mode,session_id,directory,session_key,expires_at,
short_id,agent,title,agent_state,state_detail,state_updated_at,agent_pid,agent_proc_starttime,agent_proc_uid,agent_proc_comm,
(SELECT COUNT(*) FROM mx_received WHERE connection_id=c.id AND (state='queued' OR pending<>'')),
EXISTS(SELECT 1 FROM mx_received WHERE connection_id=c.id AND state='processing')
FROM mx_connections c WHERE room_id=? AND closed=0 AND expires_at>?`

func scanMXConnection(row interface{ Scan(...any) error }) (MXConnection, error) {
	var c MXConnection
	var expires int64
	err := row.Scan(&c.ID, &c.RoomID, &c.ThreadID, &c.Mode, &c.SessionID, &c.Directory, &c.SessionKey, &expires,
		&c.ShortID, &c.Agent, &c.Title, &c.AgentState, &c.StateDetail, &c.StateUpdatedAt, &c.AgentPID,
		&c.AgentProcStartTime, &c.AgentProcUID, &c.AgentProcComm, &c.UnreadCount, &c.HasProcessing)
	c.ExpiresAt = time.UnixMilli(expires).UTC()
	return c, err
}

func (s *Store) GetMXConnection(ctx context.Context, roomID, id string) (MXConnection, error) {
	return scanMXConnection(s.db.QueryRowContext(ctx, activeMXConnections+` AND id=?`, roomID, time.Now().UnixMilli(), id))
}

// VerifyMXShutdownToken checks the credential separately from routing lookups.
func (s *Store) VerifyMXShutdownToken(ctx context.Context, id, token string) (bool, error) {
	var stored string
	err := s.db.QueryRowContext(ctx, `SELECT shutdown_token FROM mx_connections WHERE id=? AND closed=0`, id).Scan(&stored)
	return stored != "" && subtle.ConstantTimeCompare([]byte(stored), []byte(token)) == 1, err
}

func (s *Store) GetMXConnectionBySessionKey(ctx context.Context, roomID, sessionKey string) (MXConnection, error) {
	return scanMXConnection(s.db.QueryRowContext(ctx, activeMXConnections+` AND session_key=? AND session_key<>''
ORDER BY expires_at DESC, rowid DESC LIMIT 1`, roomID, time.Now().UnixMilli(), sessionKey))
}

func (s *Store) GetMXConnectionByShortID(ctx context.Context, roomID string, shortID int64) (MXConnection, error) {
	return scanMXConnection(s.db.QueryRowContext(ctx, activeMXConnections+` AND short_id=? AND short_id>0`,
		roomID, time.Now().UnixMilli(), shortID))
}

// GetMXThreadRoot resolves the first reference, which is registered with the
// connection before any replies. It also works after the connection is pruned.
func (s *Store) GetMXThreadRoot(ctx context.Context, roomID, id string) (string, error) {
	var root string
	err := s.db.QueryRowContext(ctx, `SELECT event_id FROM matrix_refs
WHERE room_id=? AND target=? AND kind='independent' AND target<>'' ORDER BY rowid LIMIT 1`, roomID, id).Scan(&root)
	return root, err
}

func (s *Store) ListActiveMXConnections(ctx context.Context, roomID string) ([]MXConnection, error) {
	rows, err := s.db.QueryContext(ctx, activeMXConnections+` ORDER BY short_id`, roomID, time.Now().UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var connections []MXConnection
	for rows.Next() {
		c, err := scanMXConnection(rows)
		if err != nil {
			return nil, err
		}
		connections = append(connections, c)
	}
	return connections, rows.Err()
}

func (s *Store) UpdateMXConnectionStatus(ctx context.Context, id string, update MXStatusUpdate) error {
	p := update.Process
	if p == nil {
		p = &MXProcessIdentity{}
	}
	res, err := s.db.ExecContext(ctx, `UPDATE mx_connections SET
agent_state=COALESCE(NULLIF(?,''),agent_state),
state_detail=CASE WHEN ? THEN ? ELSE state_detail END,
agent=COALESCE(NULLIF(?,''),agent),
agent_pid=CASE WHEN ?>0 THEN ? ELSE agent_pid END,
agent_proc_starttime=CASE WHEN ?>0 THEN ? ELSE agent_proc_starttime END,
agent_proc_uid=CASE WHEN ?>0 THEN ? ELSE agent_proc_uid END,
agent_proc_comm=CASE WHEN ?>0 THEN ? ELSE agent_proc_comm END,
state_updated_at=? WHERE id=? AND closed=0 AND expires_at>?`,
		update.State, update.DetailSet || update.Detail != "" || update.State != "", update.Detail, update.Agent,
		p.PID, p.PID, p.PID, p.StartTime, p.PID, p.UID, p.PID, p.Comm, reactionTime(), id, time.Now().UnixMilli())
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return sql.ErrNoRows
	}
	return err
}

func (s *Store) CloseMXConnection(ctx context.Context, id string) error {
	_, _, err := s.CloseMXConnectionWithStatus(ctx, MXConnection{ID: id}, "")
	return err
}

func (s *Store) CloseMXConnectionWithStatus(ctx context.Context, c MXConnection, emoji string) ([]string, int64, error) {
	return s.CloseMXConnectionForCommand(ctx, c, emoji, "")
}

func (s *Store) CloseMXConnectionForCommand(ctx context.Context, c MXConnection, emoji, key string) (targets []string, unread int64, err error) {
	err = s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		targets, unread, err = closeMXConnection(ctx, tx, c, emoji)
		if err == nil && key != "" {
			return setKV(ctx, tx, key, "closed")
		}
		return err
	})
	return targets, unread, err
}

func closeMXConnection(ctx context.Context, tx *sql.Tx, c MXConnection, emoji string) ([]string, int64, error) {
	targets, err := transitionMXMessages(ctx, tx, c.ID, MXFailed, "❌", `UPDATE mx_received SET state=?,pending=''
WHERE connection_id=? AND (state='queued' OR pending<>'') RETURNING room_id,event_id`)
	if err != nil {
		return nil, 0, err
	}
	unread := int64(len(targets))
	processing, err := finishMXProcessing(ctx, tx, c.ID)
	if err != nil {
		return nil, 0, err
	}
	targets = append(targets, processing...)
	if c.ThreadID != "" && emoji != "" {
		if err := setMatrixReactionDesired(ctx, tx, MatrixReaction{
			RoomID: c.RoomID, TargetEventID: c.ThreadID, ScopeKind: "mx_root", ScopeID: c.ID, DesiredEmoji: emoji,
		}); err != nil {
			return nil, 0, err
		}
		targets = append(targets, c.ThreadID)
	}
	done := emoji == "✅"
	if _, err := tx.ExecContext(ctx, `UPDATE mx_connections SET closed=1,session_id='',directory='',session_key='',shutdown_token='',
agent_state=CASE WHEN ? THEN 'idle' ELSE agent_state END,
state_detail=CASE WHEN ? THEN '' ELSE state_detail END,
state_updated_at=CASE WHEN ? THEN ? ELSE state_updated_at END WHERE id=?`,
		done, done, done, reactionTime(), c.ID); err != nil {
		return nil, 0, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE mx_prompts SET status='closed',close_reason='the connection closed',updated_at=?
WHERE scope_kind='mx' AND scope_id=? AND scope_id!='' AND status='open'`, reactionTime(), c.ID); err != nil {
		return nil, 0, err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM mx_received WHERE connection_id=? AND state<>'failed'`, c.ID)
	return targets, unread, err
}

// RecordMXEvent claims an event and optionally saves its text for inbox delivery.
func (s *Store) RecordMXEvent(ctx context.Context, roomID, eventID, connectionID, sender, pending string) (int64, bool, error) {
	var seq int64
	state := ""
	if pending != "" {
		state = MXQueued
	}
	err := s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		// A callback can outlive a connection that was replaced under the same session
		// key. Keep sequence numbers increasing even after old inbox rows are deleted.
		var nextSeq int64
		err := tx.QueryRowContext(ctx, `INSERT INTO kv(key,value,updated_at)
VALUES ('mx:next_seq', (SELECT COALESCE(MAX(seq),0)+1 FROM mx_received), ?)
ON CONFLICT(key) DO UPDATE SET value=MAX(CAST(kv.value AS INTEGER)+1, CAST(excluded.value AS INTEGER)),
updated_at=excluded.updated_at RETURNING value`, reactionTime()).Scan(&nextSeq)
		if err != nil {
			return err
		}
		err = tx.QueryRowContext(ctx, `INSERT INTO mx_received(seq,room_id,event_id,connection_id,sender,pending,received_at,state)
SELECT ?,?,?,?,?,?,?,? WHERE NOT EXISTS (
	SELECT 1 FROM matrix_refs WHERE room_id=? AND event_id=? AND kind='independent'
) ON CONFLICT(room_id,event_id) DO NOTHING RETURNING seq`,
			nextSeq, roomID, eventID, connectionID, sender, pending, reactionTime(), state, roomID, eventID).Scan(&seq)
		if err == sql.ErrNoRows {
			return nil
		}
		if err != nil {
			return err
		}
		if connectionID != "" {
			if _, err := tx.ExecContext(ctx, `INSERT INTO matrix_refs(room_id,event_id,kind,target,created_at)
VALUES (?,?,'independent',?,?) ON CONFLICT(room_id,event_id) DO NOTHING`,
				roomID, eventID, connectionID, reactionTime()); err != nil {
				return err
			}
		}
		if state == "" {
			return nil
		}
		return setMatrixReactionDesired(ctx, tx, MatrixReaction{
			RoomID: roomID, TargetEventID: eventID, ScopeKind: "mx", ScopeID: connectionID, DesiredEmoji: "📥",
		})
	})
	return seq, seq != 0 && err == nil, err
}

// MXReceivedByState lists receipt targets within (afterSeq, throughSeq].
// A zero throughSeq leaves the upper bound open.
func (s *Store) MXReceivedByState(ctx context.Context, id, state string, afterSeq, throughSeq int64) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT event_id FROM mx_received
WHERE connection_id=? AND state=? AND seq>? AND (?=0 OR seq<=?) ORDER BY seq`, id, state, afterSeq, throughSeq, throughSeq)
	if err != nil {
		return nil, err
	}
	return scanEventIDs(rows)
}

func (s *Store) PeekMXInbox(ctx context.Context, id string, afterSeq int64) ([]MXMessage, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT seq,event_id,sender,pending,received_at
FROM mx_received WHERE connection_id=? AND seq>? AND pending<>'' ORDER BY seq`, id, afterSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMXMessages(rows)
}

func (s *Store) AckMXInbox(ctx context.Context, id string, upToSeq int64) (int64, error) {
	return s.ackMX(ctx, id, 0, upToSeq)
}

// AckMXMessage marks a single inbox message consumed without touching earlier skipped sequences.
func (s *Store) AckMXMessage(ctx context.Context, id string, seq int64) (int64, error) {
	return s.ackMX(ctx, id, seq-1, seq)
}

func (s *Store) ackMX(ctx context.Context, id string, afterSeq, throughSeq int64) (int64, error) {
	if throughSeq <= 0 {
		return 0, nil
	}
	var targets []string
	err := s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		var err error
		targets, err = consumeMXMessages(ctx, tx, id, afterSeq, throughSeq)
		return err
	})
	return int64(len(targets)), err
}

func consumeMXMessages(ctx context.Context, tx *sql.Tx, id string, afterSeq, throughSeq int64) ([]string, error) {
	return transitionMXMessages(ctx, tx, id, MXProcessing, "👀", `UPDATE mx_received SET pending='',state=?
WHERE connection_id=? AND seq>? AND seq<=? AND pending<>'' RETURNING room_id,event_id`, afterSeq, throughSeq)
}

func (s *Store) FinishMXProcessing(ctx context.Context, id string) ([]string, error) {
	var targets []string
	err := s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		var err error
		targets, err = finishMXProcessing(ctx, tx, id)
		return err
	})
	return targets, err
}

func (s *Store) MarkMXProcessingDoneUpTo(ctx context.Context, id string, upToSeq int64) ([]string, error) {
	if upToSeq <= 0 {
		return nil, nil
	}
	var targets []string
	err := s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		var err error
		targets, err = transitionMXMessages(ctx, tx, id, MXDone, "", `UPDATE mx_received SET state=?
WHERE connection_id=? AND state='processing' AND seq<=? RETURNING room_id,event_id`, upToSeq)
		return err
	})
	return targets, err
}

func finishMXProcessing(ctx context.Context, tx *sql.Tx, id string) ([]string, error) {
	return transitionMXMessages(ctx, tx, id, MXDone, "", `UPDATE mx_received SET state=?
WHERE connection_id=? AND state='processing' RETURNING room_id,event_id`)
}

func transitionMXMessages(ctx context.Context, tx *sql.Tx, id, state, emoji, query string, bounds ...any) ([]string, error) {
	rows, err := tx.QueryContext(ctx, query, append([]any{state, id}, bounds...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var reactions []MatrixReaction
	var targets []string
	for rows.Next() {
		r := MatrixReaction{ScopeKind: "mx", ScopeID: id, DesiredEmoji: emoji}
		if err := rows.Scan(&r.RoomID, &r.TargetEventID); err != nil {
			return nil, err
		}
		reactions = append(reactions, r)
		targets = append(targets, r.TargetEventID)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, r := range reactions {
		if err := setMatrixReactionDesired(ctx, tx, r); err != nil {
			return nil, err
		}
	}
	return targets, nil
}

func (s *Store) PopMXInboxItems(ctx context.Context, id string) ([]MXMessage, error) {
	var messages []MXMessage
	err := s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT seq,event_id,sender,pending,received_at
FROM mx_received WHERE connection_id=? AND pending<>'' ORDER BY seq`, id)
		if err != nil {
			return err
		}
		defer rows.Close()
		messages, err = scanMXMessages(rows)
		if err != nil {
			return err
		}
		if len(messages) == 0 {
			return nil
		}
		maxSeq := messages[len(messages)-1].Seq
		_, err = consumeMXMessages(ctx, tx, id, 0, maxSeq)
		return err
	})
	return messages, err
}

func (s *Store) PopMXInbox(ctx context.Context, id string) ([]string, error) {
	items, err := s.PopMXInboxItems(ctx, id)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, item.Body)
	}
	return out, nil
}

// PruneMX deletes expired standalone connections, their inbox records, and
// old one-off references. Connection references still identify closed threads.
func (s *Store) PruneMX(ctx context.Context, cutoff time.Time) (int64, error) {
	count, _, err := s.PruneMXWithStatus(ctx, cutoff)
	return count, err
}

type MXClosure struct {
	Connection MXConnection
	Targets    []string
	Unread     int64
}

// PruneMXWithStatus expires connections and records delivery failures before
// deleting their inboxes. A zero cutoff closes expired connections without
// deleting historical records.
func (s *Store) PruneMXWithStatus(ctx context.Context, cutoff time.Time) (total int64, closures []MXClosure, err error) {
	expires := time.Now()
	if cutoff.After(expires) {
		expires = cutoff
	}
	err = s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT id,room_id,thread_id,
(SELECT COUNT(*) FROM mx_received WHERE connection_id=c.id)
FROM mx_connections c WHERE closed=0 AND expires_at<=?`, expires.UnixMilli())
		if err != nil {
			return err
		}
		for rows.Next() {
			var closed MXClosure
			var received int64
			c := &closed.Connection
			if err := rows.Scan(&c.ID, &c.RoomID, &c.ThreadID, &received); err != nil {
				rows.Close()
				return err
			}
			closures = append(closures, closed)
			total += received
		}
		if err := rows.Err(); err != nil {
			return err
		}
		rows.Close()
		for i := range closures {
			closed := &closures[i]
			closed.Targets, closed.Unread, err = closeMXConnection(ctx, tx, closed.Connection, "🔒")
			if err != nil {
				return err
			}
		}
		if cutoff.IsZero() {
			return nil
		}

		cutoffTS := formatTime(cutoff.UTC())
		for _, cleanup := range []struct {
			query string
			arg   any
		}{
			{`DELETE FROM mx_received WHERE connection_id='' AND received_at<>'' AND received_at<?`, cutoffTS},
			{`DELETE FROM mx_received WHERE pending='' AND state='' AND received_at<? AND
connection_id IN (SELECT id FROM mx_connections WHERE closed=1)`, cutoffTS},
			{`DELETE FROM mx_received WHERE state='failed' AND received_at<?`, cutoffTS},
			{`DELETE FROM mx_connections WHERE expires_at<=?`, cutoff.UnixMilli()},
			{`DELETE FROM matrix_refs WHERE kind='independent' AND created_at<? AND target=''`, cutoffTS},
		} {
			res, err := tx.ExecContext(ctx, cleanup.query, cleanup.arg)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			total += n
		}
		return nil
	})
	return total, closures, err
}

func scanMXMessages(rows *sql.Rows) ([]MXMessage, error) {
	var messages []MXMessage
	for rows.Next() {
		var item MXMessage
		var ts string
		if err := rows.Scan(&item.Seq, &item.EventID, &item.Sender, &item.Body, &ts); err != nil {
			return nil, err
		}
		if ts != "" {
			if parsed, err := parseTime(ts); err == nil {
				item.ReceivedAt = parsed
			}
		}
		messages = append(messages, item)
	}
	return messages, rows.Err()
}

func (s *Store) RestoreMXWaitingState(ctx context.Context, id, state string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE mx_connections SET agent_state=?,state_updated_at=?
		WHERE id=? AND closed=0 AND agent_state='waiting'`, state, formatTime(time.Now().UTC()), id)
	return err
}

func (s *Store) ResetMXWaitingStates(ctx context.Context, roomID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE mx_connections SET agent_state='unknown',state_updated_at=?
		WHERE room_id=? AND closed=0 AND agent_state='waiting'`, formatTime(time.Now().UTC()), roomID)
	return err
}

func (s *Store) MXProcessingThrough(ctx context.Context, id string) (int64, error) {
	var seq int64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq),0) FROM mx_received
		WHERE connection_id=? AND state='processing'`, id).Scan(&seq)
	return seq, err
}
