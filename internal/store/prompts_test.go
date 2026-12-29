package store

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

func TestMXPromptClaimAndReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	p := MXPrompt{EventID: "$poll", RoomID: "!room", ThreadID: "$thread", ScopeKind: "task", ScopeID: "task",
		Question: "Choose", Options: []string{"Alpha", "Beta"}}
	if err := db.CreateMXPrompt(ctx, p, "task"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var winners atomic.Int32
	for i := range 16 {
		wg.Go(func() {
			answer := fmt.Sprintf("answer-%d", i)
			ok, err := db.ClaimMXPromptAnswer(ctx, p.EventID, answer, "$"+answer)
			if err != nil {
				t.Error(err)
			}
			if ok {
				winners.Add(1)
			}
		})
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatalf("number of accepted answers = %d", winners.Load())
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	got, err := db.GetMXPrompt(ctx, p.EventID)
	if err != nil || got.Status != "answered" || got.Answer == "" || got.AnswerEventID != "$"+got.Answer ||
		!slices.Equal(got.Options, p.Options) || got.CreatedAt.IsZero() || got.UpdatedAt.Before(got.CreatedAt) {
		t.Fatalf("reopened poll = %+v, err = %v", got, err)
	}
	if closed, err := db.CloseMXPrompt(ctx, p.EventID, "stop"); closed || err != nil {
		t.Fatalf("close answered poll = %v, %v", closed, err)
	}
	answers, err := db.ListUndeliveredMXPromptAnswers(ctx, p.RoomID)
	if err != nil || len(answers) != 1 || answers[0].EventID != p.EventID {
		t.Fatalf("undelivered answers = %+v, %v", answers, err)
	}
	if err := db.MarkMXPromptDelivery(ctx, p.EventID, "delivered"); err != nil {
		t.Fatal(err)
	}
	pending, err := db.ListPendingPollEnds(ctx, p.RoomID)
	if err != nil || len(pending) != 1 || pending[0].DeliveryStatus != "delivered" {
		t.Fatalf("pending ends = %+v, %v", pending, err)
	}
	if err := db.MarkMXPromptEndSent(ctx, p.EventID); err != nil {
		t.Fatal(err)
	}
	pending, err = db.ListPendingPollEnds(ctx, p.RoomID)
	if err != nil || len(pending) != 0 {
		t.Fatalf("poll still pending = %+v, %v", pending, err)
	}
}

func TestMXPromptSupersessionAndStandaloneRoots(t *testing.T) {
	ctx := t.Context()
	db := openTestStore(t)
	p := MXPrompt{EventID: "$first", RoomID: "!room", ThreadID: "$thread", ScopeKind: "mx", ScopeID: "link",
		Question: "Choose", Options: []string{"Alpha", "Beta"}}
	if err := db.CreateMXPrompt(ctx, p, "independent"); err != nil {
		t.Fatal(err)
	}
	// A failed publication leaves the previous prompt open.
	if err := db.CreateMXPrompt(ctx, p, "independent"); err == nil {
		t.Fatal("duplicate event ID succeeded")
	}
	open, err := db.FindOpenMXPromptByScope(ctx, p.RoomID, p.ScopeKind, p.ScopeID)
	if err != nil || open.EventID != p.EventID {
		t.Fatalf("open prompt after failed publication = %+v, %v", open, err)
	}
	p.EventID = "$second"
	if err := db.CreateMXPrompt(ctx, p, "independent"); err != nil {
		t.Fatal(err)
	}
	pending, err := db.ListPendingPollEnds(ctx, p.RoomID)
	if err != nil || len(pending) != 1 || pending[0].EventID != "$first" || pending[0].CloseReason == "" {
		t.Fatalf("superseded prompt = %+v, %v", pending, err)
	}
	p.ThreadID, p.ScopeID = "", ""
	for _, eventID := range []string{"$one-off-a", "$one-off-b"} {
		p.EventID = eventID
		if err := db.CreateMXPrompt(ctx, p, "independent"); err != nil {
			t.Fatal(err)
		}
		ref, err := db.GetMatrixRef(ctx, p.RoomID, eventID)
		if err != nil || ref.Kind != "independent" || ref.Target != "" {
			t.Fatalf("one-off poll reference = %+v, %v", ref, err)
		}
	}
	standalone, err := db.ListOpenStandalonePrompts(ctx, p.RoomID)
	if err != nil || len(standalone) != 3 {
		t.Fatalf("open standalone prompts = %+v, %v", standalone, err)
	}
	_, err = db.GetMXPrompt(ctx, "$absent")
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("missing prompt err = %v", err)
	}
}
