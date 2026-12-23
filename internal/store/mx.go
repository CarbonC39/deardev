package store

import (
	"context"
	"database/sql"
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
	expires_at INTEGER NOT NULL,
	closed INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS mx_received (
	seq INTEGER PRIMARY KEY,
	room_id TEXT NOT NULL,
	event_id TEXT NOT NULL,
	connection_id TEXT NOT NULL,
	pending TEXT NOT NULL,
	UNIQUE (room_id, event_id)
);
CREATE INDEX IF NOT EXISTS idx_mx_received_connection ON mx_received(connection_id, seq);
`

type MXConnection struct {
	ID, RoomID, ThreadID, Mode, SessionID, Directory string
	ExpiresAt                                        time.Time
}

func (s *Store) CreateMXConnection(ctx context.Context, c MXConnection) error {
	return s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO mx_connections
(id,room_id,thread_id,mode,session_id,directory,expires_at) VALUES (?,?,?,?,?,?,?)`,
			c.ID, c.RoomID, c.ThreadID, c.Mode, c.SessionID, c.Directory, c.ExpiresAt.UnixMilli()); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO matrix_refs(room_id,event_id,kind,target,created_at)
VALUES (?,?,'independent',?,?)`, c.RoomID, c.ThreadID, c.ID, formatTime(time.Now()))
		return err
	})
}

func (s *Store) GetMXConnection(ctx context.Context, roomID, id string) (MXConnection, error) {
	c := MXConnection{ID: id, RoomID: roomID}
	var expires int64
	err := s.db.QueryRowContext(ctx, `SELECT thread_id,mode,session_id,directory,expires_at
FROM mx_connections WHERE id=? AND room_id=? AND closed=0 AND expires_at>?`,
		id, roomID, time.Now().UnixMilli()).Scan(&c.ThreadID, &c.Mode, &c.SessionID, &c.Directory, &expires)
	c.ExpiresAt = time.UnixMilli(expires)
	return c, err
}

func (s *Store) CloseMXConnection(ctx context.Context, id string) error {
	return s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE mx_connections SET closed=1,session_id='',directory='' WHERE id=?`, id); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `DELETE FROM mx_received WHERE connection_id=?`, id)
		return err
	})
}

// RecordMXEvent claims an event and optionally saves its text for inbox delivery.
func (s *Store) RecordMXEvent(ctx context.Context, roomID, eventID, connectionID, pending string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `INSERT INTO mx_received(room_id,event_id,connection_id,pending)
VALUES (?,?,?,?) ON CONFLICT(room_id,event_id) DO NOTHING`, roomID, eventID, connectionID, pending)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (s *Store) ClearMXPending(ctx context.Context, roomID, eventID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE mx_received SET pending='' WHERE room_id=? AND event_id=?`, roomID, eventID)
	return err
}

func (s *Store) PopMXInbox(ctx context.Context, id string) ([]string, error) {
	var messages []string
	err := s.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT pending FROM mx_received WHERE connection_id=? AND pending<>'' ORDER BY seq`, id)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var message string
			if err := rows.Scan(&message); err != nil {
				return err
			}
			messages = append(messages, message)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE mx_received SET pending='' WHERE connection_id=? AND pending<>''`, id)
		return err
	})
	return messages, err
}
