package orchestrator

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

var testPollOptions = []string{" Alpha ", "Beta"}

func waitForPoll(t *testing.T, rec *matrixRecorder, after int) matrixEvent {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
		events := rec.snapshot()
		if len(events) > after {
			for _, ev := range events[after:] {
				if ev.PollFallback != "" && ev.Rel.Type != "m.reference" {
					return ev
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("poll was not published")
	return matrixEvent{}
}

func pollFromStore(t *testing.T, o *Orchestrator, eventID string) *store.MXPrompt {
	t.Helper()
	p, err := o.store.GetMXPrompt(t.Context(), eventID)
	must(t, err)
	return p
}

func pollVote(id, pollID string, answers ...string) matrix.IncomingMessage {
	return matrix.IncomingMessage{EventID: id, Sender: mxTestUser, PollVote: &matrix.PollVote{PollEventID: pollID, Answers: answers}}
}

type pollAskResult struct {
	answer string
	err    error
}

func askStandalonePoll(t *testing.T, o *Orchestrator, req ipc.MXRequest, rec *matrixRecorder) (matrixEvent, <-chan pollAskResult) {
	t.Helper()
	after := len(rec.snapshot())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	ch := make(chan pollAskResult, 1)
	req.Action, req.Options = "ask", testPollOptions
	go func() {
		resp, err := o.MX(ctx, req)
		var answer string
		if resp != nil {
			answer = resp.Answer
		}
		ch <- pollAskResult{answer, err}
	}()
	return waitForPoll(t, rec, after), ch
}

func waitPollAnswer(t *testing.T, result <-chan pollAskResult) pollAskResult {
	t.Helper()
	select {
	case answer := <-result:
		return answer
	case <-time.After(5 * time.Second):
		t.Fatal("standalone poll did not return")
		return pollAskResult{}
	}
}

func TestOneOffPollVoteAndTextRace(t *testing.T) {
	ctx := t.Context()
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	poll, result := askStandalonePoll(t, o, ipc.MXRequest{Message: "Pick one"}, rec)
	if poll.Rel.Type != "" || !slices.Equal(poll.Mentions.UserIDs, []string{mxTestUser}) {
		t.Fatalf("one-off poll event = %+v", poll)
	}
	for _, vote := range []matrix.IncomingMessage{
		pollVote("$unvote", poll.ID),
		pollVote("$unknown", poll.ID, "bogus", "opt-0"),
		pollVote("$wrong-target", "$external", "opt-2"),
	} {
		must(t, o.handleMatrixMessage(ctx, vote))
	}
	if p := pollFromStore(t, o, poll.ID); p.Status != "open" || p.Answer != "" {
		t.Fatalf("invalid vote claimed poll %+v", p)
	}
	ref, err := o.store.GetMatrixRef(ctx, mx.RoomID(), poll.ID)
	must(t, err)
	if ref.Kind != mxRef || ref.Target != "" {
		t.Fatalf("one-off poll ref = %+v", ref)
	}

	// A competing reply and vote may both arrive before the ask returns.
	vote := pollVote("$vote", poll.ID, "unknown", "opt-2", "opt-2", "opt-1")
	reply := matrix.IncomingMessage{EventID: "$reply", Sender: mxTestUser,
		ThreadRootID: poll.ID, ReplyToEventID: poll.ID, Body: "A custom answer"}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, msg := range []matrix.IncomingMessage{vote, reply} {
		wg.Go(func() {
			<-start
			if err := o.handleMatrixMessage(ctx, msg); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	res := waitPollAnswer(t, result)
	must(t, res.err)
	o.wg.Wait()
	p := pollFromStore(t, o, poll.ID)
	if p.Answer != res.answer || p.Status != "answered" || p.DeliveryStatus != "delivered" || !p.PollEndSent ||
		(p.AnswerEventID == vote.EventID && p.Answer != "Beta") ||
		(p.AnswerEventID == reply.EventID && p.Answer != reply.Body) {
		t.Fatalf("answer = %+v, stored poll = %+v", res, p)
	}
	ends := 0
	for _, ev := range rec.snapshot() {
		if ev.Rel.Type == "m.reference" && ev.Rel.Event == poll.ID {
			ends++
			if !strings.Contains(ev.PollFallback, res.answer) {
				t.Fatalf("poll.end fallback = %q", ev.PollFallback)
			}
		}
	}
	if ends != 1 {
		t.Fatalf("sent %d poll ends", ends)
	}

	// Exercise the exact one-off reply path independently of the race winner.
	poll, result = askStandalonePoll(t, o, ipc.MXRequest{Message: "Second question"}, rec)
	must(t, o.handleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$unrelated", Sender: mxTestUser,
		ThreadRootID: poll.ID, ReplyToEventID: "$unrelated-event", Body: "Unrelated"}))
	if p := pollFromStore(t, o, poll.ID); p.Status != "open" {
		t.Fatalf("unrelated explicit reply claimed poll %+v", p)
	}
	reply.EventID, reply.ThreadRootID, reply.ReplyToEventID = "$reply2", poll.ID, poll.ID
	must(t, o.handleMatrixMessage(ctx, reply))
	if res := waitPollAnswer(t, result); res.err != nil || res.answer != reply.Body {
		t.Fatalf("one-off reply = %+v", res)
	}
}

func TestConnectedPollMarkdownAndSupersession(t *testing.T) {
	ctx := t.Context()
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	resp, err := o.MX(ctx, ipc.MXRequest{Action: "connect"})
	must(t, err)
	conn, err := o.store.GetMXConnection(ctx, mx.RoomID(), resp.ConnectionID)
	must(t, err)
	question := "**Review this change**\n\n```go\nreturn nil\n```"
	oldPoll, oldResult := askStandalonePoll(t, o, ipc.MXRequest{ConnectionID: conn.ID, Message: question}, rec)
	events := rec.snapshot()
	if oldPoll.Rel.Event != conn.ThreadID || oldPoll.Rel.Type != "m.thread" || !strings.Contains(oldPoll.PollFallback, "Which option") ||
		events[1].Rel.Event != conn.ThreadID || !strings.Contains(events[1].HTML, "<strong>Review this change</strong>") ||
		!strings.Contains(events[1].HTML, "<pre><code") || !strings.Contains(events[1].Body, matrix.PollReplyHint) ||
		events[2].ID != oldPoll.ID {
		t.Fatalf("context and poll events = %+v", events)
	}
	newPoll, result := askStandalonePoll(t, o, ipc.MXRequest{ConnectionID: conn.ID, Message: "Pick again"}, rec)
	if res := waitPollAnswer(t, oldResult); !errors.Is(res.err, ipc.ErrNotFound) {
		t.Fatalf("superseded ask = %+v", res)
	}
	must(t, o.handleMatrixMessage(ctx, pollVote("$old-vote", oldPoll.ID, "opt-1")))
	must(t, o.handleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$unrelated-text", Sender: mxTestUser,
		ThreadRootID: conn.ThreadID, ReplyToEventID: "$unrelated-event", Body: "Save to inbox"}))
	if p := pollFromStore(t, o, newPoll.ID); p.Status != "open" {
		t.Fatalf("unrelated text answered new poll: %+v", p)
	}
	must(t, o.handleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$text", Sender: mxTestUser, ThreadRootID: conn.ThreadID,
		ReplyToEventID: "$unrelated-event", ReplyIsFallback: true, Body: "Text answer"}))
	if res := waitPollAnswer(t, result); res.err != nil || res.answer != "Text answer" {
		t.Fatalf("new ask = %+v", res)
	}
	inbox, err := o.MX(ctx, ipc.MXRequest{Action: "inbox", ConnectionID: conn.ID})
	must(t, err)
	if !slices.Equal(inbox.Messages, []string{"Save to inbox"}) {
		t.Fatalf("connection inbox = %+v", inbox)
	}
	o.wg.Wait()
	if p := pollFromStore(t, o, oldPoll.ID); p.Status != "closed" || !p.PollEndSent || p.CloseReason != "a new question was asked" {
		t.Fatalf("superseded poll = %+v", p)
	}
}

func TestStandalonePollLifecycle(t *testing.T) {
	for _, action := range []string{"timeout", "expiry", "disconnect", "done"} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			mx, rec := recordMatrix(t)
			o := workflowOrchestrator(t, &config.Config{}, nil, mx)
			req := ipc.MXRequest{Message: "Continue?"}
			var wantErr error
			switch action {
			case "timeout":
				req.Timeout, wantErr = 150*time.Millisecond, context.DeadlineExceeded
			case "expiry":
				req.ConnectionID, wantErr = "expiring-connection", context.DeadlineExceeded
				must(t, o.store.CreateMXConnection(ctx, store.MXConnection{ID: req.ConnectionID, RoomID: mx.RoomID(),
					ThreadID: "$expiring", Mode: "inbox", ExpiresAt: time.Now().Add(200 * time.Millisecond)}))
			case "disconnect", "done":
				wantErr = ipc.ErrNotFound
				resp, err := o.MX(ctx, ipc.MXRequest{Action: "connect"})
				must(t, err)
				req.ConnectionID = resp.ConnectionID
			}
			poll, result := askStandalonePoll(t, o, req, rec)
			if action == "disconnect" || action == "done" {
				_, err := o.MX(ctx, ipc.MXRequest{Action: action, ConnectionID: req.ConnectionID, Message: "Finished"})
				must(t, err)
			}
			if res := waitPollAnswer(t, result); !errors.Is(res.err, wantErr) {
				t.Fatalf("closed ask = %+v, want %v", res, wantErr)
			}
			o.wg.Wait()
			if p := pollFromStore(t, o, poll.ID); p.Status != "closed" || p.Answer != "" || !p.PollEndSent || p.CloseReason == "" {
				t.Fatalf("closed poll = %+v", p)
			}
			must(t, o.handleMatrixMessage(ctx, pollVote("$late", poll.ID, "opt-1")))
			if p := pollFromStore(t, o, poll.ID); p.Status != "closed" || p.Answer != "" {
				t.Fatalf("late vote changed closed poll %+v", p)
			}
		})
	}
}

func TestManagedPollBeforeExitAndAfterRestart(t *testing.T) {
	ctx := t.Context()
	mx, rec := recordMatrix(t)
	cfg := testConfig(t)
	r := newControlledRunner(t)
	o := workflowOrchestrator(t, cfg, nil, mx, r)
	client := startTestIPC(t, o)

	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$new-poll-task", IsCommand: true, Body: "!new owner/repo -- plan migration"})
	turn := r.next(t)
	task := taskFromStore(t, o, turn.request.TaskID)
	after := len(rec.snapshot())
	_, err := client.ToolMXAsk(ctx, turn.auth(), ipc.ToolMXMessageRequest{Question: "Which migration?", Options: testPollOptions})
	must(t, err)
	poll := waitForPoll(t, rec, after)
	if poll.Rel.Event != task.MatrixThreadID || poll.Rel.Type != "m.thread" {
		t.Fatalf("managed poll event = %+v", poll)
	}
	must(t, o.handleMatrixMessage(ctx, pollVote("$fast-vote", poll.ID, "opt-1")))
	if p := pollFromStore(t, o, poll.ID); p.Answer != "Alpha" || p.DeliveryStatus != "delivered" {
		t.Fatalf("fast poll answer = %+v", p)
	}
	rec.reaction(t, "$fast-vote", "📥")
	turn.finish(t, "")
	next := r.next(t)
	if next.request.TaskID != task.ID || !strings.Contains(next.request.Prompt, "Alpha") {
		t.Fatalf("queued fast vote missing in resumed turn: %+v", next.request)
	}
	after = len(rec.snapshot())
	_, err = client.ToolMXAsk(ctx, next.auth(), ipc.ToolMXMessageRequest{Question: "Still proceed?", Options: testPollOptions})
	must(t, err)
	activePoll := waitForPoll(t, rec, after)
	next.finish(t, "")
	o.wg.Wait()
	if got := taskFromStore(t, o, task.ID); got.Status != store.StatusWaiting {
		t.Fatalf("unanswered poll task = %s", got.Status)
	}

	// Simulate a restart with an IPC waiter lost and two poll ends not sent.
	for _, id := range []string{"$orphan", "$answered", "$closed"} {
		must(t, o.store.CreateMXPrompt(ctx, store.MXPrompt{EventID: id, RoomID: mx.RoomID(),
			ScopeKind: "mx", Question: "Persisted question", Options: []string{"one", "two"}}, mxRef))
	}
	_, err = o.store.ClaimMXPromptAnswer(ctx, "$answered", "one", "$old-answer")
	must(t, err)
	must(t, o.store.MarkMXPromptDelivery(ctx, "$answered", "delivered"))
	_, err = o.store.CloseMXPrompt(ctx, "$closed", "the question timed out")
	must(t, err)
	restarted := workflowOrchestrator(t, cfg, nil, mx, r)
	must(t, restarted.recoverInterruptedTasks(ctx))
	must(t, restarted.recoverPendingPolls(ctx))
	restarted.wg.Wait()
	for _, id := range []string{"$orphan", "$answered", "$closed"} {
		if p := pollFromStore(t, restarted, id); p.Status == "open" || !p.PollEndSent {
			t.Fatalf("recovery did not end poll %+v", p)
		}
	}
	if p := pollFromStore(t, restarted, activePoll.ID); p.Status != "open" || p.PollEndSent {
		t.Fatalf("restart closed active managed poll %+v", p)
	}

	must(t, restarted.handleMatrixMessage(ctx, pollVote("$post-restart", activePoll.ID, "opt-2")))
	resumed := r.next(t)
	if resumed.request.TaskID != task.ID || !strings.Contains(resumed.request.Prompt, "Beta") {
		t.Fatalf("vote after restart did not resume task: %+v", resumed.request)
	}
	resumed.finish(t, "")
	restarted.wg.Wait()
	if p := pollFromStore(t, restarted, activePoll.ID); p.Answer != "Beta" || !p.PollEndSent {
		t.Fatalf("post-restart answer = %+v", p)
	}
}

func TestManagedPollTextSupersessionStopAndClean(t *testing.T) {
	ctx := t.Context()
	mx, rec := recordMatrix(t)
	r := newControlledRunner(t)
	o := workflowOrchestrator(t, testConfig(t), nil, mx, r)
	client := startTestIPC(t, o)
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$new-task", IsCommand: true, Body: "!new owner/repo -- compare changes"})
	turn := r.next(t)
	task := taskFromStore(t, o, turn.request.TaskID)
	ask := func(turn observedTurn, question string) matrixEvent {
		t.Helper()
		after := len(rec.snapshot())
		_, err := client.ToolMXAsk(ctx, turn.auth(), ipc.ToolMXMessageRequest{Question: question, Options: testPollOptions})
		must(t, err)
		return waitForPoll(t, rec, after)
	}
	first := ask(turn, "First?")
	second := ask(turn, "Second?")
	if p := pollFromStore(t, o, first.ID); p.Status != "closed" {
		t.Fatalf("new managed poll did not supersede old prompt: %+v", p)
	}
	must(t, o.handleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$other", ReplyToEventID: "$unrelated-event",
		ThreadRootID: task.MatrixThreadID, Body: "Additional guidance"}))
	if p := pollFromStore(t, o, second.ID); p.Status != "open" {
		t.Fatalf("unrelated managed text claimed poll %+v", p)
	}
	must(t, o.handleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$answer", ReplyToEventID: second.ID,
		ThreadRootID: task.MatrixThreadID, Body: "Use the new design"}))
	if p := pollFromStore(t, o, second.ID); p.Answer != "Use the new design" || p.DeliveryStatus != "delivered" {
		t.Fatalf("managed text did not win poll %+v", p)
	}
	turn.finish(t, "")
	next := r.next(t)
	if !strings.Contains(next.request.Prompt, "Use the new design") {
		t.Fatalf("managed text not delivered: %+v", next.request)
	}
	third := ask(next, "Stop me?")
	next.finish(t, "")
	o.wg.Wait()
	must(t, o.handleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$stop", IsCommand: true, ThreadRootID: task.MatrixThreadID, Body: "!stop"}))
	o.wg.Wait()
	if p := pollFromStore(t, o, third.ID); p.Status != "closed" || !p.PollEndSent || p.CloseReason != "the task was stopped" {
		t.Fatalf("stop did not close poll %+v", p)
	}

	// An idle task can retain an open prompt after an interrupted run.
	must(t, o.store.CreateMXPrompt(ctx, store.MXPrompt{EventID: "$clean-poll", RoomID: mx.RoomID(),
		ThreadID: task.MatrixThreadID, ScopeKind: "task", ScopeID: task.ID, Question: "Choose", Options: testPollOptions}, "task"))
	_, err := o.CleanupTask(ctx, task.ID)
	must(t, err)
	o.wg.Wait()
	if p := pollFromStore(t, o, "$clean-poll"); p.Status != "closed" || !p.PollEndSent || p.CloseReason != "the task was cleaned" {
		t.Fatalf("cleanup did not close poll %+v", p)
	}
}

func TestStructuredCommandsUseThreadContext(t *testing.T) {
	ctx := t.Context()
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	for _, task := range []*store.Task{
		{ID: "first", Repo: "owner/first", IssueTitle: "First task", Status: store.StatusIdle, MatrixThreadID: "$first"},
		{ID: "second", Repo: "owner/second", IssueTitle: "Second task", Status: store.StatusIdle, MatrixThreadID: "$second"},
	} {
		must(t, o.store.UpsertTask(ctx, task))
	}
	managed := matrix.IncomingMessage{EventID: "$managed-info", IsCommand: true, ThreadRootID: "$first",
		Body: "!task second", StructuredCommand: &matrix.Command{Kind: matrix.CmdTask, Raw: "!task"}}
	must(t, o.handleMatrixMessage(ctx, managed))
	events := rec.snapshot()
	if last := events[len(events)-1]; last.Rel.Event != "$first" || !strings.Contains(last.Body, "First task") {
		t.Fatalf("managed context reply = %+v", last)
	}
	managed.EventID = "$managed-conflict"
	managed.StructuredCommand.Target = "second"
	must(t, o.handleMatrixMessage(ctx, managed))
	rec.reaction(t, managed.EventID, "❌")

	resp, err := o.MX(ctx, ipc.MXRequest{Action: "connect"})
	must(t, err)
	conn, err := o.store.GetMXConnection(ctx, mx.RoomID(), resp.ConnectionID)
	must(t, err)
	standalone := matrix.IncomingMessage{EventID: "$standalone-info", Sender: mxTestUser, IsCommand: true,
		ThreadRootID: conn.ThreadID, Body: "!disconnect", StructuredCommand: &matrix.Command{Kind: matrix.CmdTask, Raw: "!task"}}
	must(t, o.handleMatrixMessage(ctx, standalone))
	events = rec.snapshot()
	if last := events[len(events)-1]; last.Rel.Event != conn.ThreadID || !strings.Contains(last.Body, "Connection c") {
		t.Fatalf("standalone context reply = %+v", last)
	}
	standalone.EventID = "$standalone-conflict"
	standalone.StructuredCommand = &matrix.Command{Kind: matrix.CmdDisconnect, Target: "c999", Raw: "!disconnect"}
	must(t, o.handleMatrixMessage(ctx, standalone))
	rec.reaction(t, standalone.EventID, "❌")
	standalone.EventID = "$standalone-close"
	standalone.StructuredCommand.Target = ""
	must(t, o.handleMatrixMessage(ctx, standalone))
	rec.reaction(t, standalone.EventID, "🔒")
}

func TestRecoverClaimedManagedPollAnswer(t *testing.T) {
	ctx := t.Context()
	mx, rec := recordMatrix(t)
	r := newControlledRunner(t)
	cfg := testConfig(t)
	o := workflowOrchestrator(t, cfg, nil, mx, r)
	_, err := o.NewTask(ctx, ipc.NewTaskRequest{Repo: "owner/repo", Goal: "Recover answer"})
	must(t, err)
	turn := r.next(t)
	after := len(rec.snapshot())
	_, err = o.ToolMXAsk(ctx, turn.auth(), ipc.ToolMXMessageRequest{Question: "Choose", Options: testPollOptions})
	must(t, err)
	poll := waitForPoll(t, rec, after)
	turn.finish(t, "")
	o.wg.Wait()
	claimed, err := o.store.ClaimMXPromptAnswer(ctx, poll.ID, "Beta", "$claimed")
	must(t, err)
	if !claimed {
		t.Fatal("failed to claim answer to recover")
	}
	// Simulate a crash after enqueue committed and before the task was resumed.
	id, err := o.store.EnqueueMatrixSupplement(ctx, turn.request.TaskID, "append", "Beta", mx.RoomID(), "$claimed")
	must(t, err)
	if id == 0 {
		t.Fatal("failed to enqueue answer to recover")
	}

	db, err := store.Open(filepath.Join(cfg.DataDir, "state.db"))
	must(t, err)
	defer db.Close()
	restart, err := New(Options{Config: cfg, Store: db, Matrix: mx, Runners: o.runners, Logger: o.logger})
	must(t, err)
	defer restart.power.Close()
	runCtx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		restart.stopAllActive(time.Second)
		restart.wg.Wait()
	}()
	restart.runCtx.Store(&runCtx)
	must(t, restart.recoverPendingPolls(ctx))
	resumed := r.next(t)
	if !strings.Contains(resumed.request.Prompt, "Beta") {
		t.Fatalf("durable, undelivered answer was lost: %s", resumed.request.Prompt)
	}
	resumed.finish(t, "")
	restart.wg.Wait()
	if p := pollFromStore(t, restart, poll.ID); !p.PollEndSent || p.DeliveryStatus != "delivered" {
		t.Fatalf("recovered answer = %+v", p)
	}
}
