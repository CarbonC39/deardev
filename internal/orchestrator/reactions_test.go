package orchestrator

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func TestLateReactionSendIsRedactedAfterCompletion(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	mx, rec := recordMatrixWithHook(t, func(req *http.Request, ev matrixEvent) {
		if ev.Rel.Event == "$user" && ev.Rel.Key == "👀" {
			close(started)
			select {
			case <-release:
			case <-req.Context().Done():
			}
		}
	})
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var released bool
	defer func() {
		if !released {
			close(release)
		}
	}()
	task := &store.Task{ID: "task", Repo: "owner/repo", MatrixThreadID: "$root", Status: store.StatusIdle}
	o.setReaction(ctx, "$user", "task", task.ID, "👀", 1)
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("send did not start")
	}

	cancel()
	o.taskMu.Lock()
	err := o.persistTerminalTaskLocked(ctx, task, false, 1, "", "✅")
	o.taskMu.Unlock()
	must(t, err)
	row, err := o.store.GetMatrixReaction(context.Background(), mx.RoomID(), "$user")
	must(t, err)
	if row.DesiredEmoji != "" || row.SendTxnID == "" {
		t.Fatalf("completion during send left reaction state %+v", row)
	}
	close(release)
	released = true
	o.wg.Wait()

	sent := rec.reaction(t, "$user", "👀")
	rec.requireActiveReactions(t, "$user")
	rec.requireActiveReactions(t, "$root", "✅")
	if !slices.Equal(rec.redacted, []string{sent}) {
		t.Fatalf("redacted %v, want only bot reaction %s", rec.redacted, sent)
	}
	row, err = o.store.GetMatrixReaction(context.Background(), mx.RoomID(), "$user")
	must(t, err)
	if row.Emoji != "" || row.ReactionEventID != "" || row.SendTxnID != "" {
		t.Fatalf("late send was not reconciled: %+v", row)
	}
}

func TestRecoverPendingReactionsOnStartup(t *testing.T) {
	transactions := make(chan string, 8)
	mx, rec := recordMatrixWithHook(t, func(req *http.Request, ev matrixEvent) {
		if ev.Rel.Type == "m.annotation" {
			_, txn, _ := strings.Cut(req.URL.Path, "/send/m.reaction/")
			transactions <- txn
		}
	})
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reaction := func(target, emoji string) store.MatrixReaction {
		return store.MatrixReaction{
			RoomID: mx.RoomID(), TargetEventID: target, ScopeKind: "mx", ScopeID: "connection", DesiredEmoji: emoji,
		}
	}

	clear := reaction("$clear", "📥")
	must(t, o.store.SetMatrixReactionDesired(ctx, clear))
	botID, err := mx.SendReaction(ctx, clear.TargetEventID, clear.DesiredEmoji)
	must(t, err)
	<-transactions
	must(t, o.store.SetMatrixReactionActual(ctx, clear, botID, clear.DesiredEmoji))
	clear.DesiredEmoji = ""
	must(t, o.store.SetMatrixReactionDesired(ctx, clear))

	pending := reaction("$pending", "👀")
	must(t, o.store.SetMatrixReactionDesired(ctx, pending))
	must(t, o.store.BeginMatrixReactionSend(ctx, pending, "persisted-txn"))
	pending.DesiredEmoji = ""
	must(t, o.store.SetMatrixReactionDesired(ctx, pending))
	must(t, o.store.SetMatrixReactionDesired(ctx, reaction("$new", "📥")))

	// Exercise the daemon startup path with unfinished send and cleanup rows.
	runDone := make(chan error, 1)
	go func() { runDone <- o.run(ctx) }()
	defer func() {
		cancel()
		must(t, <-runDone)
	}()
	rec.reaction(t, "$pending", "👀")
	rec.requireActiveReactions(t, "$pending")
	rec.requireActiveReactions(t, "$clear")
	rec.requireActiveReactions(t, "$new", "📥")
	if a, b := <-transactions, <-transactions; a != "persisted-txn" && b != "persisted-txn" {
		t.Fatalf("startup used transactions %q and %q", a, b)
	}
}

func TestInterruptedTaskDoesNotGetCompletionReaction(t *testing.T) {
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	ctx := context.Background()
	task := &store.Task{Repo: "owner/repo", Kind: store.TaskKindFreeform, Status: store.StatusRunning, MatrixThreadID: "$root"}
	must(t, o.store.UpsertTask(ctx, task))
	o.setReaction(ctx, task.MatrixThreadID, "task_root", task.ID, "❓", 0)
	o.setReaction(ctx, "$live", "task", task.ID, "👀", 1)
	o.wg.Wait()

	must(t, o.recoverInterruptedTasks(ctx))
	must(t, o.recoverPendingReactions(ctx))
	o.wg.Wait()
	got := taskFromStore(t, o, task.ID)
	if got.Status != store.StatusIdle || got.LastError != "interrupted by daemon restart" {
		t.Fatalf("recovered task = %+v", got)
	}
	rec.requireActiveReactions(t, task.MatrixThreadID)
	rec.requireActiveReactions(t, "$live")
	for _, event := range rec.snapshot() {
		if event.Rel.Event == task.MatrixThreadID && event.Rel.Key == "✅" {
			t.Fatal("interrupted task was marked complete")
		}
	}
}
