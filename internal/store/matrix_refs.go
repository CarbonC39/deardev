package store

import (
	"context"
	"time"
)

const matrixRefsSchema = `
CREATE TABLE IF NOT EXISTS matrix_refs (
	room_id TEXT NOT NULL,
	event_id TEXT NOT NULL,
	kind TEXT NOT NULL,
	target TEXT NOT NULL,
	created_at TEXT NOT NULL,
	PRIMARY KEY (room_id, event_id)
);`

type MatrixRef struct {
	RoomID, EventID, Kind, Target string
	CreatedAt                     time.Time
}

func (s *Store) SaveMatrixRef(ctx context.Context, roomID, eventID, kind, target string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO matrix_refs(room_id,event_id,kind,target,created_at)
VALUES (?,?,?,?,?) ON CONFLICT(room_id,event_id) DO UPDATE SET kind=excluded.kind,target=excluded.target`,
		roomID, eventID, kind, target, formatTime(time.Now().UTC()))
	return err
}

func (s *Store) GetMatrixRef(ctx context.Context, roomID, eventID string) (*MatrixRef, error) {
	ref := MatrixRef{RoomID: roomID, EventID: eventID}
	var created string
	if err := s.db.QueryRowContext(ctx, `SELECT kind,target,created_at FROM matrix_refs WHERE room_id=? AND event_id=?`,
		roomID, eventID).Scan(&ref.Kind, &ref.Target, &created); err != nil {
		return nil, err
	}
	var err error
	ref.CreatedAt, err = parseTime(created)
	return &ref, err
}

// ClaimKV reserves an operation keyed by an inbound event before making a remote write.
func (s *Store) ClaimKV(ctx context.Context, key, value string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `INSERT INTO kv(key,value,updated_at) VALUES (?,?,?) ON CONFLICT(key) DO NOTHING`,
		key, value, formatTime(time.Now().UTC()))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// MarkPRMerged records both poll markers atomically and claims a PR number once.
func (s *Store) MarkPRMerged(ctx context.Context, mergedKey, closedKey, number string) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	now := formatTime(time.Now().UTC())
	const upsert = `INSERT INTO kv(key,value,updated_at) VALUES (?,?,?)
ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at`
	res, err := tx.ExecContext(ctx, upsert+` WHERE kv.value != excluded.value`, mergedKey, number, now)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil || n == 0 {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, upsert, closedKey, number+":"+now, now); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
