package store

import (
	"context"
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
	UNIQUE (room_id, event_id)
);
CREATE INDEX IF NOT EXISTS idx_mx_received_connection ON mx_received(connection_id, seq);
`

type MXConnection struct {
	ID, RoomID, ThreadID, Mode, SessionID, Directory, SessionKey string
	ExpiresAt                                                    time.Time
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
			},
		},
		{
			name: "mx_received",
			cols: []struct{ name, def string }{
				{"sender", "TEXT NOT NULL DEFAULT ''"},
				{"received_at", "TEXT NOT NULL DEFAULT ''"},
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
	}
	if _, err := tx.Exec(`CREATE INDEX IF NOT EXISTS idx_mx_connections_session_key
		ON mx_connections(room_id, session_key) WHERE session_key <> '' AND closed = 0`); err != nil {
		return fmt.Errorf("index mx_connections session_key: %w", err)
	}
	return tx.Commit()
}

func (s *Store) CreateMXConnection(ctx context.Context, c MXConnection) error {
	return s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO mx_connections
(id,room_id,thread_id,mode,session_id,directory,session_key,expires_at) VALUES (?,?,?,?,?,?,?,?)`,
			c.ID, c.RoomID, c.ThreadID, c.Mode, c.SessionID, c.Directory, c.SessionKey, c.ExpiresAt.UnixMilli()); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO matrix_refs(room_id,event_id,kind,target,created_at)
VALUES (?,?,'independent',?,?)`, c.RoomID, c.ThreadID, c.ID, formatTime(time.Now().UTC()))
		return err
	})
}

func (s *Store) GetMXConnection(ctx context.Context, roomID, id string) (MXConnection, error) {
	c := MXConnection{ID: id, RoomID: roomID}
	var expires int64
	err := s.db.QueryRowContext(ctx, `SELECT thread_id,mode,session_id,directory,session_key,expires_at
FROM mx_connections WHERE id=? AND room_id=? AND closed=0 AND expires_at>?`,
		id, roomID, time.Now().UnixMilli()).Scan(&c.ThreadID, &c.Mode, &c.SessionID, &c.Directory, &c.SessionKey, &expires)
	c.ExpiresAt = time.UnixMilli(expires)
	return c, err
}

func (s *Store) GetMXConnectionBySessionKey(ctx context.Context, roomID, sessionKey string) (MXConnection, error) {
	c := MXConnection{RoomID: roomID, SessionKey: sessionKey}
	var expires int64
	err := s.db.QueryRowContext(ctx, `SELECT id,thread_id,mode,session_id,directory,expires_at
FROM mx_connections WHERE room_id=? AND session_key=? AND session_key<>'' AND closed=0 AND expires_at>?
ORDER BY expires_at DESC, rowid DESC LIMIT 1`,
		roomID, sessionKey, time.Now().UnixMilli()).Scan(&c.ID, &c.ThreadID, &c.Mode, &c.SessionID, &c.Directory, &expires)
	c.ExpiresAt = time.UnixMilli(expires)
	return c, err
}

func (s *Store) CloseMXConnection(ctx context.Context, id string) error {
	return s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE mx_connections SET closed=1,session_id='',directory='',session_key='' WHERE id=?`, id); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `DELETE FROM mx_received WHERE connection_id=?`, id)
		return err
	})
}

// RecordMXEvent claims an event and optionally saves its text for inbox delivery.
func (s *Store) RecordMXEvent(ctx context.Context, roomID, eventID, connectionID, sender, pending string) (int64, bool, error) {
	res, err := s.db.ExecContext(ctx, `INSERT INTO mx_received(room_id,event_id,connection_id,sender,pending,received_at)
VALUES (?,?,?,?,?,?) ON CONFLICT(room_id,event_id) DO NOTHING`,
		roomID, eventID, connectionID, sender, pending, formatTime(time.Now().UTC()))
	if err != nil {
		return 0, false, err
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		return 0, false, err
	}
	seq, err := res.LastInsertId()
	return seq, true, err
}

func (s *Store) ClearMXPending(ctx context.Context, roomID, eventID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE mx_received SET pending='' WHERE room_id=? AND event_id=?`, roomID, eventID)
	return err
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
	if upToSeq <= 0 {
		return 0, nil
	}
	res, err := s.db.ExecContext(ctx, `UPDATE mx_received SET pending=''
WHERE connection_id=? AND seq<=? AND pending<>''`, id, upToSeq)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// AckMXMessage marks a single inbox message consumed without touching earlier skipped sequences.
func (s *Store) AckMXMessage(ctx context.Context, id string, seq int64) (int64, error) {
	if seq <= 0 {
		return 0, nil
	}
	res, err := s.db.ExecContext(ctx, `UPDATE mx_received SET pending=''
WHERE connection_id=? AND seq=? AND pending<>''`, id, seq)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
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
		_, err = tx.ExecContext(ctx, `UPDATE mx_received SET pending='' WHERE connection_id=? AND seq<=? AND pending<>''`, id, maxSeq)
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

// PruneMX deletes expired standalone Matrix connections, their inbox records,
// and expired independent Matrix references older than cutoff.
func (s *Store) PruneMX(ctx context.Context, cutoff time.Time) (int64, error) {
	var total int64
	cutoffMs := cutoff.UnixMilli()
	cutoffTS := formatTime(cutoff.UTC())
	err := s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM mx_received
WHERE connection_id='' AND received_at<>'' AND received_at<?`, cutoffTS)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err == nil {
			total += n
		}
		res, err = tx.ExecContext(ctx, `DELETE FROM mx_received
WHERE connection_id<>'' AND connection_id IN (
	SELECT id FROM mx_connections WHERE closed=1 OR expires_at<=?
)`, time.Now().UnixMilli())
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err == nil {
			total += n
		}
		res, err = tx.ExecContext(ctx, `DELETE FROM mx_connections WHERE expires_at<=?`, cutoffMs)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err == nil {
			total += n
		}
		res, err = tx.ExecContext(ctx, `DELETE FROM matrix_refs
WHERE kind='independent' AND created_at<? AND (
	target='' OR target NOT IN (SELECT id FROM mx_connections WHERE closed=0 AND expires_at>?)
)`, cutoffTS, time.Now().UnixMilli())
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err == nil {
			total += n
		}
		return nil
	})
	return total, err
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
