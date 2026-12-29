package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestMXShortIDsMigrateAndSurvivePrune(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	_, err = db.Exec(mxSchema+`
INSERT INTO mx_connections(id,room_id,thread_id,mode,session_id,directory,expires_at,closed) VALUES
('old','room','root-old','inbox','','',?,0),
('closed','room','root-closed','inbox','','',?,1),
('expired','room','root-expired','inbox','','',?,0)`, now.Add(time.Hour).UnixMilli(), now.Add(time.Hour).UnixMilli(), now.Add(-time.Hour).UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	for pass := 0; pass < 2; pass++ {
		st, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		binding, err := st.GetMXConnectionByShortID(ctx, "room", 1)
		if err != nil || binding.ID != "old" || binding.AgentState != "unknown" || binding.AgentProcUID != -1 {
			t.Fatalf("backfilled binding %+v, err %v", binding, err)
		}
		var inactive int
		if err := st.db.QueryRow(`SELECT COUNT(*) FROM mx_connections WHERE short_id=0`).Scan(&inactive); err != nil || inactive != 2 {
			t.Fatalf("inactive rows = %d, err %v", inactive, err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
	}
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.CloseMXConnection(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PruneMX(ctx, now.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateMXConnection(ctx, MXConnection{ID: "new", ThreadID: "root-new", RoomID: "room",
		Mode: "inbox", ExpiresAt: now.Add(time.Hour), Agent: "pi", Title: "Investigate"}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetMXConnectionByShortID(ctx, "room", 1); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("pruned short ID lookup err %v", err)
	}
	if _, err := st.GetMXConnectionByShortID(ctx, "other", 2); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("cross-room lookup err %v", err)
	}
	active, err := st.ListActiveMXConnections(ctx, "room")
	if err != nil || len(active) != 1 || active[0].ShortID != 2 || active[0].Title != "Investigate" {
		t.Fatalf("active connections %+v, err %v", active, err)
	}
}

func TestMXConcurrentIDsAndBoundedProcessing(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	const count = 8
	var wg sync.WaitGroup
	for i := range count {
		wg.Go(func() {
			id := fmt.Sprintf("conn-%d", i)
			err := st.CreateMXConnection(ctx, MXConnection{ID: id, RoomID: "room", ThreadID: "root-" + id,
				Mode: "inbox", ExpiresAt: time.Now().Add(time.Hour)})
			if err != nil {
				t.Errorf("create %s: %v", id, err)
			}
		})
	}
	wg.Wait()
	conns, err := st.ListActiveMXConnections(ctx, "room")
	if err != nil || len(conns) != count {
		t.Fatalf("connections %+v, err %v", conns, err)
	}
	for i, c := range conns {
		if c.ShortID != int64(i+1) {
			t.Fatalf("connection %d has short ID %d", i, c.ShortID)
		}
	}

	id := conns[0].ID
	var seqs []int64
	for _, ev := range []string{"one", "two", "three"} {
		seq, claimed, err := st.RecordMXEvent(ctx, "room", ev, id, "user", ev)
		if err != nil || !claimed {
			t.Fatalf("record %s: %t %v", ev, claimed, err)
		}
		seqs = append(seqs, seq)
	}
	if n, err := st.AckMXInbox(ctx, id, seqs[1]); n != 2 || err != nil {
		t.Fatalf("ack %d, err %v", n, err)
	}
	if targets, err := st.MarkMXProcessingDoneUpTo(ctx, id, 0); len(targets) != 0 || err != nil {
		t.Fatalf("zero-boundary completion: %v, %v", targets, err)
	}
	if targets, err := st.MarkMXProcessingDoneUpTo(ctx, id, seqs[0]); !slices.Equal(targets, []string{"one"}) || err != nil {
		t.Fatalf("bounded completion: %v, %v", targets, err)
	}
	for ev, emoji := range map[string]string{"one": "", "two": "👀", "three": "📥"} {
		r, err := st.GetMatrixReaction(ctx, "room", ev)
		if err != nil || r.DesiredEmoji != emoji {
			t.Errorf("reaction for %s: %+v err %v", ev, r, err)
		}
	}
	active, err := st.GetMXConnection(ctx, "room", id)
	if err != nil || active.UnreadCount != 1 {
		t.Fatalf("unread count %+v, err %v", active, err)
	}
	if err := st.CloseMXConnection(ctx, id); err != nil {
		t.Fatal(err)
	}
	seq, claimed, err := st.RecordMXEvent(ctx, "room", "replacement", conns[1].ID, "user", "new")
	if err != nil || !claimed || seq <= seqs[2] {
		t.Fatalf("replacement sequence = %d, previous = %v, claimed = %t, err = %v", seq, seqs, claimed, err)
	}
}
