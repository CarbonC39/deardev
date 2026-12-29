package orchestrator

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

const mxTestUser = "@alice:example.test"

func TestMXConnectionInboxAndClose(t *testing.T) {
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	ctx := context.Background()
	res, err := o.MX(ctx, ipc.MXRequest{Action: "connect"})
	must(t, err)
	if res.ConnectionID == "" || res.Mode != "inbox" {
		t.Fatalf("connect = %+v", res)
	}
	binding, err := o.store.GetMXConnection(ctx, mx.RoomID(), res.ConnectionID)
	must(t, err)
	if ttl := time.Until(binding.ExpiresAt); ttl < 23*time.Hour || ttl > 24*time.Hour {
		t.Fatalf("binding TTL = %s", ttl)
	}
	msg := matrix.IncomingMessage{Sender: mxTestUser, EventID: "$message", ThreadRootID: binding.ThreadID, Body: "Save this"}
	o.HandleMatrixMessage(ctx, msg)
	o.HandleMatrixMessage(ctx, msg)
	spoof := msg
	spoof.Sender, spoof.EventID = "@stranger:example.test", "$unauthorized"
	o.HandleMatrixMessage(ctx, spoof)
	cmd := msg
	cmd.EventID, cmd.Body, cmd.IsCommand = "$command", "!status", true
	o.HandleMatrixMessage(ctx, cmd)
	rec.reaction(t, "$message", "📥")
	events := rec.snapshot()
	if len(events) != 3 || !strings.Contains(events[0].Body, "Inbox connected") || !strings.Contains(events[2].Body, "Connections:") || events[2].Rel.Event != binding.ThreadID {
		t.Fatalf("Matrix events = %+v", events)
	}

	// Reopen the database to verify the inbox and deduplication records
	// survive daemon restarts.
	db, err := store.Open(filepath.Join(o.cfg.DataDir, "state.db"))
	must(t, err)
	defer db.Close()
	reopened, err := New(Options{Config: o.cfg, Store: db, Matrix: mx, Runners: o.runners, Logger: o.logger})
	must(t, err)
	defer reopened.power.Close()
	defer reopened.wg.Wait()
	reopened.HandleMatrixMessage(ctx, msg)
	inbox := ipc.MXRequest{Action: "inbox", ConnectionID: res.ConnectionID}
	got, err := reopened.MX(ctx, inbox)
	must(t, err)
	if !slices.Equal(got.Messages, []string{msg.Body}) {
		t.Fatalf("inbox = %+v", got)
	}
	got, err = reopened.MX(ctx, inbox)
	must(t, err)
	if len(got.Messages) != 0 {
		t.Fatalf("inbox was not consumed: %+v", got)
	}
	rec.requireActiveReactions(t, "$message", "👀")
	_, err = reopened.MX(ctx, ipc.MXRequest{Action: "done", ConnectionID: res.ConnectionID, Message: "Complete"})
	must(t, err)
	rec.requireActiveReactions(t, "$message")
	rec.requireActiveReactions(t, binding.ThreadID, "✅")
	if !slices.ContainsFunc(rec.snapshot(), func(ev matrixEvent) bool {
		return strings.Contains(ev.Body, "Complete") && ev.Rel.Event == binding.ThreadID && len(ev.Mentions.UserIDs) == 1
	}) {
		t.Fatalf("missing completion message: %+v", rec.snapshot())
	}
	_, err = reopened.MX(ctx, ipc.MXRequest{Action: "disconnect", ConnectionID: res.ConnectionID})
	if !errors.Is(err, ipc.ErrNotFound) {
		t.Fatalf("disconnect after done: %v", err)
	}
	rec.requireActiveReactions(t, binding.ThreadID, "✅")
	_, err = reopened.MX(ctx, inbox)
	if !errors.Is(err, ipc.ErrNotFound) {
		t.Fatalf("closed inbox error = %v", err)
	}
	cmd.EventID = "$closed-command"
	reopened.HandleMatrixMessage(ctx, cmd)
	rec.reaction(t, "$closed-command", "❌")
	closedEvents := rec.snapshot()
	if notice := closedEvents[len(closedEvents)-1]; notice.Rel.Event != binding.ThreadID || !strings.Contains(notice.Body, "closed or expired") {
		t.Fatalf("missing closed connection notice: %+v", notice)
	}
}

func TestMXAskOverIPC(t *testing.T) {
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv := ipc.NewServer(o.cfg.SocketPath, o)
	must(t, srv.Start(ctx))
	defer srv.Close()
	t.Setenv("DEARDEV_TASK_ID", "")
	t.Setenv("DEARDEV_TASK_TOKEN", "")
	client := ipc.NewClient(o.cfg.SocketPath)
	type result struct {
		resp *ipc.MXResponse
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		resp, err := client.MX(ctx, ipc.MXRequest{Action: "ask", Message: "A question"})
		ch <- result{resp, err}
	}()
	waitForEvent := func(index int) matrixEvent {
		t.Helper()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				t.Fatal("no Matrix event sent")
			case res := <-ch:
				t.Fatalf("ask finished early: %+v", res)
			case <-ticker.C:
				if events := rec.snapshot(); len(events) > index {
					return events[index]
				}
			}
		}
	}
	question := waitForEvent(0)
	if !slices.Equal(question.Mentions.UserIDs, []string{mxTestUser}) {
		t.Fatalf("mentions = %+v", question.Mentions)
	}
	// A thread reply (even with ReplyIsFallback=true) answers a one-off ask.
	reply := matrix.IncomingMessage{Sender: mxTestUser, EventID: "$answer", ThreadRootID: question.ID,
		ReplyToEventID: question.ID, ReplyIsFallback: true, Body: "Thread answer"}
	o.HandleMatrixMessage(ctx, reply)
	select {
	case <-ctx.Done():
		t.Fatal("ask did not return")
	case res := <-ch:
		must(t, res.err)
		if res.resp.Answer != "Thread answer" || res.resp.ConnectionID != "" || res.resp.Mode != "" || len(res.resp.Messages) != 0 {
			t.Fatalf("ask response = %+v", res.resp)
		}
	}
	rec.requireActiveReactions(t, "$answer", "✅")

	// A follow-up reply after the one-off ask has already been answered gets explicit feedback.
	late := matrix.IncomingMessage{Sender: mxTestUser, EventID: "$late-answer", ThreadRootID: question.ID,
		ReplyToEventID: question.ID, Body: "Second answer"}
	o.HandleMatrixMessage(ctx, late)
	rec.reaction(t, "$late-answer", "❌")
	if !slices.ContainsFunc(rec.snapshot(), func(ev matrixEvent) bool {
		return strings.Contains(ev.Body, "already been answered or timed out")
	}) {
		t.Fatalf("expected late one-off answer notice, got %+v", rec.snapshot())
	}
	_, err := client.MX(ctx, ipc.MXRequest{Action: "ask", Message: "Timeout", Timeout: 50 * time.Millisecond})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ask timeout error = %v", err)
	}
	canceled, stop := context.WithCancel(ctx)
	defer stop()
	nextEvent := len(rec.snapshot())
	go func() {
		resp, err := client.MX(canceled, ipc.MXRequest{Action: "ask", Message: "Canceled"})
		ch <- result{resp, err}
	}()
	waitForEvent(nextEvent)
	stop()
	select {
	case <-ctx.Done():
		t.Fatal("canceled ask did not return")
	case res := <-ch:
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("ask cancellation error = %v", res.err)
		}
	}
	for _, action := range []string{"send", "done"} {
		resp, err := client.MX(ctx, ipc.MXRequest{Action: action, Message: action})
		must(t, err)
		if resp.ConnectionID != "" {
			t.Fatalf("one-off %s created a connection: %+v", action, resp)
		}
	}
	t.Setenv("DEARDEV_TASK_TOKEN", "task-token")
	_, err = client.MX(ctx, ipc.MXRequest{Action: "send", Message: "Task auth"})
	if !errors.Is(err, ipc.ErrUnauthorized) {
		t.Fatalf("task auth error = %v", err)
	}
}

func TestMXCodexQueueAndFallback(t *testing.T) {
	mx, rec := recordMatrix(t)
	dir := t.TempDir()
	bin := filepath.Join(dir, "codex")
	must(t, os.WriteFile(bin, []byte(`#!/bin/sh
test "$#" = 7 && test "$1" = queue && test "$2" = --thread &&
test "$3" = local-session && test "$4" = --message && test "$5" = "Queue this" &&
test "$6" = -C && test "$7" = "$PWD" && test -z "$MX_TEST_TOKEN"
`), 0700))
	t.Setenv("MX_TEST_TOKEN", "test secret")
	cfg := &config.Config{}
	cfg.Matrix.AccessTokenEnv = "MX_TEST_TOKEN"
	o := workflowOrchestrator(t, cfg, nil, mx, runner.NewCodexRunner(runner.CodexOptions{Bin: bin}))
	ctx := context.Background()
	conn, err := o.MX(ctx, ipc.MXRequest{Action: "connect", Agent: "codex", SessionID: "local-session", Directory: dir})
	must(t, err)
	if conn.Mode != "codex" {
		t.Fatalf("connect = %+v", conn)
	}
	root := rec.snapshot()[0].ID
	msg := matrix.IncomingMessage{Sender: mxTestUser, EventID: "$queued", ThreadRootID: root, Body: "Queue this"}
	o.HandleMatrixMessage(ctx, msg)
	msg.EventID, msg.Body = "$fallback", "Keep this"
	o.HandleMatrixMessage(ctx, msg)
	rec.requireActiveReactions(t, "$queued", "👀")
	rec.reaction(t, "$fallback", "📥")
	status, err := o.MX(ctx, ipc.MXRequest{Action: "status", ConnectionID: conn.ConnectionID})
	must(t, err)
	if c := status.Connection; c == nil || c.State != "running" || c.Agent != "codex" {
		t.Fatalf("Codex injection status = %+v", c)
	}
	inbox, err := o.MX(ctx, ipc.MXRequest{Action: "inbox", ConnectionID: conn.ConnectionID})
	must(t, err)
	if !slices.Equal(inbox.Messages, []string{"Keep this"}) {
		t.Fatalf("inbox = %+v", inbox)
	}
	_, err = o.MX(ctx, ipc.MXRequest{Action: "disconnect", ConnectionID: conn.ConnectionID})
	must(t, err)
	rec.reaction(t, root, "🔒")

	// Resume=true with codex passes --resume to codex queue; Resume=true without codex errors.
	if _, err := o.MX(ctx, ipc.MXRequest{Action: "connect", Resume: true}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("non-codex resume err = %v, want ErrBadRequest", err)
	}
	resumeBin := filepath.Join(dir, "codex-resume")
	must(t, os.WriteFile(resumeBin, []byte(`#!/bin/sh
test "$#" = 8 && test "$1" = queue && test "$2" = --thread &&
test "$3" = resume-session && test "$4" = --message && test "$5" = "Wake up" &&
test "$6" = --resume && test "$7" = -C && test "$8" = "$PWD"
`), 0o700))
	o.wg.Wait()
	oResume := workflowOrchestrator(t, cfg, nil, mx, runner.NewCodexRunner(runner.CodexOptions{Bin: resumeBin}))
	connRes, err := oResume.MX(ctx, ipc.MXRequest{Action: "connect", Agent: "codex", SessionID: "resume-session", Directory: dir, Resume: true})
	must(t, err)
	if connRes.Mode != "codex-resume" {
		t.Fatalf("resume connect = %+v", connRes)
	}
	allEvs := rec.snapshot()
	resumeRoot := allEvs[len(allEvs)-1].ID
	oResume.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: "$wake", ThreadRootID: resumeRoot, Body: "Wake up"})
	rec.reaction(t, "$wake", "👀")
}

func TestMXExpiredConnection(t *testing.T) {
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	ctx := context.Background()
	c := store.MXConnection{ID: "expired", RoomID: mx.RoomID(), ThreadID: "$old", Mode: "inbox", ExpiresAt: time.Now().Add(-time.Minute)}
	must(t, o.store.CreateMXConnection(ctx, c))
	_, err := o.MX(ctx, ipc.MXRequest{Action: "send", ConnectionID: c.ID, Message: "Too late"})
	if !errors.Is(err, ipc.ErrNotFound) {
		t.Fatalf("expired connection error = %v", err)
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: "$command",
		ThreadRootID: c.ThreadID, Body: "!status", IsCommand: true})
	rec.reaction(t, "$command", "❌")
	if events := rec.snapshot(); len(events) != 2 || events[1].Rel.Event != c.ThreadID || !strings.Contains(events[1].Body, "closed or expired") {
		t.Fatalf("unexpected events for expired command: %+v", events)
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: "$late",
		ThreadRootID: c.ThreadID, Body: "More information"})
	rec.reaction(t, "$late", "❌")
	events := rec.snapshot()
	if len(events) != 4 || events[3].Rel.Event != c.ThreadID || !strings.Contains(events[3].Body, "not delivered") {
		t.Fatalf("missing expiry notice: %+v", events)
	}
}

func TestMXConnectedThreadAskAndUnsupportedMedia(t *testing.T) {
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := o.MX(ctx, ipc.MXRequest{Action: "connect"})
	must(t, err)
	binding, err := o.store.GetMXConnection(ctx, mx.RoomID(), conn.ConnectionID)
	must(t, err)

	// Unsupported attachment (including stale) in standalone thread gets ⚠️ + notice (deduped).
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{
		Sender: mxTestUser, EventID: "$img", ThreadRootID: binding.ThreadID, Stale: true,
		UnsupportedReason: "Only text messages are supported here; please send plain text or a link.",
	})
	rec.reaction(t, "$img", "⚠️")

	// Start an ask inside the connected thread: an explicit reply to an unrelated event
	// must NOT hijack the pending ask, while a plain thread reply answers it.
	ansCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		resp, err := o.MX(ctx, ipc.MXRequest{Action: "ask", ConnectionID: conn.ConnectionID, Message: "Ship it?"})
		if err != nil {
			errCh <- err
			return
		}
		ansCh <- resp.Answer
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if slices.ContainsFunc(rec.snapshot(), func(ev matrixEvent) bool {
			return strings.Contains(ev.Body, "Ship it?")
		}) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Explicit reply to an older unrelated message goes to inbox (📥), not the new ask.
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{
		Sender: mxTestUser, EventID: "$reply-old-q",
		ThreadRootID: binding.ThreadID, ReplyToEventID: "$expired-old-question", ReplyIsFallback: false,
		Body: "Reply to old question",
	})
	rec.reaction(t, "$reply-old-q", "📥")
	// Plain thread fallback reply answers the sole active ask.
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{
		Sender: mxTestUser, EventID: "$plain-thread-answer",
		ThreadRootID: binding.ThreadID, ReplyToEventID: binding.ThreadID, ReplyIsFallback: true,
		Body: "Yes, ship it",
	})
	select {
	case err := <-errCh:
		t.Fatalf("ask error: %v", err)
	case ans := <-ansCh:
		if ans != "Yes, ship it" {
			t.Fatalf("answer = %q, want %q", ans, "Yes, ship it")
		}
	case <-ctx.Done():
		t.Fatal("ask did not complete")
	}
	rec.requireActiveReactions(t, "$plain-thread-answer", "✅")
}

type fakeInjectRunner struct {
	*controlledRunner
	mu        sync.Mutex
	injectErr error
	injected  []string
}

func (f *fakeInjectRunner) Name() string { return "codex" }

func (f *fakeInjectRunner) Inject(_ context.Context, _, _, message string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.injectErr != nil {
		return f.injectErr
	}
	f.injected = append(f.injected, message)
	return nil
}

func TestManagedLiveInjectFallbackAndAskReset(t *testing.T) {
	ctx := context.Background()
	mx, rec := recordMatrix(t)
	r := &fakeInjectRunner{controlledRunner: newControlledRunner(t)}
	cfg := testConfig(t)
	cfg.DefaultAgent = "codex"
	o := workflowOrchestrator(t, cfg, nil, mx, r)
	client := startTestIPC(t, o)

	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$new", IsCommand: true, Body: "!new owner/repo -- check live inject"})
	turn := r.next(t)
	id := turn.request.TaskID
	task := taskFromStore(t, o, id)
	auth := turn.auth()

	// Wait until session ID is persisted so live injection can run.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if taskFromStore(t, o, id).SessionID != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	requireEditNotice := func(original string) {
		t.Helper()
		eventID := original + "-edit"
		must(t, o.handleMatrixMessage(ctx, matrix.IncomingMessage{
			EventID: eventID, ReplyToEventID: original,
			UnsupportedReason: "Message edits are unsupported here. Please send a new message.",
		}))
		rec.requireActiveReactions(t, eventID, "⚠️")
		if !slices.ContainsFunc(rec.snapshot(), func(ev matrixEvent) bool {
			return ev.Rel.Event == task.MatrixThreadID && strings.Contains(ev.Body, "Message edits are unsupported")
		}) {
			t.Fatal("edit feedback was not sent to the task thread")
		}
	}

	// Agent asks a question, then user answers quickly while agent is still running.
	_, err := client.ToolMXAsk(ctx, auth, ipc.ToolMXMessageRequest{Question: "Need approval"})
	must(t, err)
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$live", ThreadRootID: task.MatrixThreadID, Body: "Approved"})
	rec.requireActiveReactions(t, "$live", "👀")
	requireEditNotice("$live")

	// Because live injection succeeded, ex.asked was cleared so ToolMXDone succeeds in the same turn.
	_, err = client.ToolMXDone(ctx, auth, ipc.ToolMXMessageRequest{Summary: "Completed after approval"})
	must(t, err)
	turn.finish(t, "")
	o.wg.Wait()
	rec.requireActiveReactions(t, "$live")
	rec.requireActiveReactions(t, task.MatrixThreadID, "✅")
	if got := taskFromStore(t, o, id); got.Status != store.StatusIdle {
		t.Fatalf("task status after live-injected answer + done = %s, want idle", got.Status)
	}

	// Now simulate LiveInjector failure: HandleMatrixMessage must degrade to queued supplement
	// and react 📥 (not 👀) to accurately reflect queued delivery.
	r.mu.Lock()
	r.injectErr = errors.New("queue unavailable")
	r.mu.Unlock()
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$resume", ThreadRootID: task.MatrixThreadID, Body: "Start turn 2"})
	turn2 := r.next(t)
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$fallback-msg", ThreadRootID: task.MatrixThreadID, Body: "Queued fallback note"})
	rec.reaction(t, "$fallback-msg", "📥")
	requireEditNotice("$fallback-msg")
	turn2.finish(t, "")
	turn3 := r.next(t)
	if !strings.Contains(turn3.request.Prompt, "Queued fallback note") {
		t.Fatalf("fallback prompt = %q, expected queued note", turn3.request.Prompt)
	}
	turn3.finish(t, "")
	o.wg.Wait()

	// Stale unsupported attachment on a task thread gets ⚠️ instead of being silently dropped.
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{
		EventID: "$stale-img", ThreadRootID: task.MatrixThreadID, Stale: true,
		UnsupportedReason: "Only text messages are supported here; please send plain text or a link.",
	})
	rec.reaction(t, "$stale-img", "⚠️")

	// Stale reply on an idle task gets ❌ + notice instead of silent drop.
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$stale-idle", ThreadRootID: task.MatrixThreadID, Stale: true, Body: "Late note"})
	rec.reaction(t, "$stale-idle", "❌")
	if !slices.ContainsFunc(rec.snapshot(), func(ev matrixEvent) bool {
		return strings.Contains(ev.Body, "arrived while deardev was offline")
	}) {
		t.Fatalf("expected stale offline notice")
	}

	// Stale reply on a waiting task is delivered and wakes the task.
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$start-wait", ThreadRootID: task.MatrixThreadID, Body: "Ask again"})
	turn4 := r.next(t)
	_, err = client.ToolMXAsk(ctx, turn4.auth(), ipc.ToolMXMessageRequest{Question: "Still there?"})
	must(t, err)
	turn4.finish(t, "")
	o.wg.Wait()
	if got := taskFromStore(t, o, id); got.Status != store.StatusWaiting {
		t.Fatalf("expected waiting status, got %s", got.Status)
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$stale-wait", ThreadRootID: task.MatrixThreadID, Stale: true, Body: "Yes I am"})
	turn5 := r.next(t)
	if !strings.Contains(turn5.request.Prompt, "Yes I am") {
		t.Fatalf("stale waiting reply was not delivered: %q", turn5.request.Prompt)
	}
	turn5.finish(t, "")
	o.wg.Wait()
	rec.reaction(t, "$stale-wait", "🚀")
}

func TestMXSessionKeyPeekAckWaitWatchAndGC(t *testing.T) {
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := startTestIPC(t, o)
	t.Setenv("DEARDEV_TASK_ID", "")
	t.Setenv("DEARDEV_TASK_TOKEN", "")

	// Connect with session key and initial context message.
	conn, err := client.MX(ctx, ipc.MXRequest{
		Action:     "connect",
		SessionKey: "pi:sess-1",
		Message:    "Working on **feature X**",
	})
	must(t, err)
	if conn.SessionKey != "pi:sess-1" {
		t.Fatalf("connect resp = %+v", conn)
	}
	root := rec.snapshot()[0]
	if !strings.Contains(root.Body, "Working on **feature X**") || !strings.Contains(root.HTML, "<strong>feature X</strong>") {
		t.Fatalf("connect card = %+v", root)
	}

	// Missing binary for --codex fails at connect time instead of pretending codex mode works.
	oBadCodex := workflowOrchestrator(t, &config.Config{}, nil, mx, runner.NewCodexRunner(runner.CodexOptions{Bin: filepath.Join(t.TempDir(), "missing-codex")}))
	if _, err := oBadCodex.MX(ctx, ipc.MXRequest{Action: "connect", Agent: "codex", SessionID: "sid-1", Directory: t.TempDir()}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("missing codex binary err = %v, want ErrBadRequest", err)
	}

	// Send via session key lands in the bound thread; auto session key with unknown key falls back to one-off.
	_, err = client.MX(ctx, ipc.MXRequest{Action: "send", SessionKey: "pi:sess-1", Message: "Update 1"})
	must(t, err)
	if events := rec.snapshot(); events[len(events)-1].Rel.Event != root.ID {
		t.Fatalf("send via session key did not target thread: %+v", events[len(events)-1])
	}
	_, err = client.MX(ctx, ipc.MXRequest{Action: "send", SessionKey: "agy:unknown", AutoSessionKey: true, Message: "One-off"})
	must(t, err)
	if events := rec.snapshot(); events[len(events)-1].Rel.Event != "" {
		t.Fatalf("auto session key fallback should send one-off: %+v", events[len(events)-1])
	}

	// Inbound message without watcher gets 📥; peek does not consume; ack consumes up to seq.
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: "$m1", ThreadRootID: root.ID, Body: "First reply"})
	rec.reaction(t, "$m1", "📥")
	peeked, err := client.MX(ctx, ipc.MXRequest{Action: "inbox", SessionKey: "pi:sess-1", Peek: true})
	must(t, err)
	if len(peeked.Items) != 1 || peeked.Items[0].Body != "First reply" || peeked.Items[0].Sender != mxTestUser {
		t.Fatalf("peeked = %+v", peeked)
	}
	// Still present on second peek.
	peeked2, err := client.MX(ctx, ipc.MXRequest{Action: "inbox", SessionKey: "pi:sess-1", Peek: true})
	must(t, err)
	if len(peeked2.Items) != 1 {
		t.Fatalf("peek consumed messages: %+v", peeked2)
	}
	acked, err := client.MX(ctx, ipc.MXRequest{Action: "inbox", SessionKey: "pi:sess-1", AckSeq: peeked.Items[0].Seq})
	must(t, err)
	if acked.Acked != 1 {
		t.Fatalf("acked = %+v", acked)
	}
	rec.requireActiveReactions(t, "$m1", "👀")

	// inbox --wait blocks until a message arrives.
	waitCh := make(chan *ipc.MXResponse, 1)
	waitErr := make(chan error, 1)
	go func() {
		resp, err := client.MX(ctx, ipc.MXRequest{Action: "inbox", SessionKey: "pi:sess-1", Wait: true, Timeout: 3 * time.Second})
		if err != nil {
			waitErr <- err
			return
		}
		waitCh <- resp
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !o.hasMXSubscribers(conn.ConnectionID) {
		time.Sleep(5 * time.Millisecond)
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: "$m2", ThreadRootID: root.ID, Body: "Woken reply"})
	rec.reaction(t, "$m2", "👀")
	select {
	case err := <-waitErr:
		t.Fatalf("wait inbox error: %v", err)
	case resp := <-waitCh:
		if len(resp.Messages) != 1 || resp.Messages[0] != "Woken reply" {
			t.Fatalf("wait inbox resp = %+v", resp)
		}
	case <-ctx.Done():
		t.Fatal("wait inbox timed out")
	}

	// Reject explicit Ack=true with AckSeq=0 and AfterSeq without Peek.
	if _, err := client.MX(ctx, ipc.MXRequest{Action: "inbox", SessionKey: "pi:sess-1", Ack: true, AckSeq: 0}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("ack=0 err = %v, want ErrBadRequest", err)
	}
	if _, err := client.MX(ctx, ipc.MXRequest{Action: "inbox", SessionKey: "pi:sess-1", AfterSeq: 1}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("after without peek err = %v, want ErrBadRequest", err)
	}

	// watch --after + --auto-ack must only ack emitted messages and preserve skipped earlier ones.
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: "$skip-earlier", ThreadRootID: root.ID, Body: "Earlier unread"})
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: "$exact-later", ThreadRootID: root.ID, Body: "Later unread"})
	two, err := client.MX(ctx, ipc.MXRequest{Action: "inbox", SessionKey: "pi:sess-1", Peek: true})
	must(t, err)
	if len(two.Items) != 2 {
		t.Fatalf("expected 2 unread items, got %+v", two.Items)
	}
	skippedSeq := two.Items[0].Seq
	// Exact ack clears only the target seq without touching earlier unread messages.
	exactAck, err := client.MX(ctx, ipc.MXRequest{Action: "inbox", ConnectionID: conn.ConnectionID, Ack: true, AckSeq: two.Items[1].Seq, Exact: true})
	must(t, err)
	if exactAck.Acked != 1 {
		t.Fatalf("exactAck = %+v", exactAck)
	}
	afterExact, err := client.MX(ctx, ipc.MXRequest{Action: "inbox", ConnectionID: conn.ConnectionID, Peek: true})
	must(t, err)
	if len(afterExact.Items) != 1 || afterExact.Items[0].Seq != skippedSeq {
		t.Fatalf("exact ack dropped earlier unread item: %+v", afterExact.Items)
	}

	// MXWatch streams NDJSON messages live and closes cleanly on disconnect.
	watched := make(chan ipc.MXMessage, 4)
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- client.MXWatch(ctx, ipc.MXRequest{SessionKey: "pi:sess-1", AfterSeq: skippedSeq, AutoAck: true}, func(msg ipc.MXMessage) error {
			watched <- msg
			return nil
		})
	}()
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !o.hasMXSubscribers(conn.ConnectionID) {
		time.Sleep(5 * time.Millisecond)
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: "$m3", ThreadRootID: root.ID, Body: "Streamed reply"})
	rec.reaction(t, "$m3", "👀")
	select {
	case msg := <-watched:
		if msg.Body != "Streamed reply" || msg.EventID != "$m3" || msg.ConnectionID != conn.ConnectionID {
			t.Fatalf("watched msg = %+v", msg)
		}
	case <-ctx.Done():
		t.Fatal("watch did not emit streamed reply")
	}
	// Earlier skipped message must still be pending in inbox.
	remaining, err := client.MX(ctx, ipc.MXRequest{Action: "inbox", SessionKey: "pi:sess-1", Peek: true})
	must(t, err)
	if len(remaining.Items) != 1 || remaining.Items[0].Seq != skippedSeq || remaining.Items[0].Body != "Earlier unread" {
		t.Fatalf("watch --after --auto-ack clobbered skipped message: %+v", remaining.Items)
	}

	// Disconnect closes watch stream cleanly and removes active binding.
	_, err = client.MX(ctx, ipc.MXRequest{Action: "disconnect", SessionKey: "pi:sess-1"})
	must(t, err)
	select {
	case err := <-watchDone:
		must(t, err)
	case <-ctx.Done():
		t.Fatal("watch did not exit on disconnect")
	}

	// GC prunes old expired MX records while leaving active ones intact.
	oldConn := store.MXConnection{
		ID: "very-old", RoomID: mx.RoomID(), ThreadID: "$very-old-thread",
		Mode: "inbox", ExpiresAt: time.Now().Add(-10 * 24 * time.Hour),
	}
	must(t, o.store.CreateMXConnection(ctx, oldConn))
	_, _, err = o.store.RecordMXEvent(ctx, mx.RoomID(), "$old-ev", oldConn.ID, mxTestUser, "stale")
	must(t, err)
	pruned, err := o.store.PruneMX(ctx, time.Now().Add(-7*24*time.Hour))
	must(t, err)
	if pruned < 2 {
		t.Fatalf("expected PruneMX to prune old connection and received rows, pruned=%d", pruned)
	}
}

func TestMXWatchReceiptStaysQueuedUntilAckAndAskClearsIt(t *testing.T) {
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := o.MX(ctx, ipc.MXRequest{Action: "connect", Agent: "opencode"})
	must(t, err)
	root := rec.snapshot()[0].ID
	watched := make(chan ipc.MXMessage, 1)
	watchReady := make(chan struct{})
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- o.MXWatch(ctx, ipc.MXRequest{ConnectionID: conn.ConnectionID}, func() { close(watchReady) },
			func(msg ipc.MXMessage) error {
				watched <- msg
				return nil
			})
	}()
	select {
	case <-watchReady:
	case <-ctx.Done():
		t.Fatal("watch did not start")
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: "$watched", ThreadRootID: root, Body: "Watch this"})
	var msg ipc.MXMessage
	select {
	case msg = <-watched:
	case <-ctx.Done():
		t.Fatal("watch did not emit")
	}
	requireState := func(state string, ids ...string) {
		t.Helper()
		got, err := o.store.MXReceivedByState(ctx, conn.ConnectionID, state, 0, 0)
		must(t, err)
		if !slices.Equal(got, ids) {
			t.Fatalf("%s receipts = %v, want %v", state, got, ids)
		}
	}
	requireState(store.MXQueued, "$watched")
	rec.requireActiveReactions(t, "$watched", "📥")
	_, err = o.MX(ctx, ipc.MXRequest{Action: "inbox", ConnectionID: conn.ConnectionID, AckSeq: msg.Seq, Exact: true})
	must(t, err)
	requireState(store.MXQueued)
	requireState(store.MXProcessing, "$watched")
	rec.requireActiveReactions(t, "$watched", "👀")

	asked := make(chan error, 1)
	go func() {
		resp, err := o.MX(ctx, ipc.MXRequest{Action: "ask", ConnectionID: conn.ConnectionID, Message: "Ready?"})
		if err == nil && resp.Answer != "Yes" {
			err = errors.New("unexpected ask response")
		}
		asked <- err
	}()
	for !slices.ContainsFunc(rec.snapshot(), func(ev matrixEvent) bool { return strings.Contains(ev.Body, "Ready?") }) {
		if ctx.Err() != nil {
			t.Fatal("ask did not post")
		}
		time.Sleep(5 * time.Millisecond)
	}
	waiting, err := o.MX(ctx, ipc.MXRequest{Action: "status", ConnectionID: conn.ConnectionID})
	must(t, err)
	if c := waiting.Connection; c == nil || c.State != "waiting" || !c.WaitingAsk || !c.WatcherAttached {
		t.Fatalf("waiting status = %+v", c)
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: "$yes", ThreadRootID: root, Body: "Yes"})
	must(t, <-asked)
	requireState(store.MXProcessing)
	requireState(store.MXDone, "$watched")
	rec.requireActiveReactions(t, "$watched")
	rec.requireActiveReactions(t, "$yes", "✅")

	_, err = o.MX(ctx, ipc.MXRequest{Action: "disconnect", ConnectionID: conn.ConnectionID})
	must(t, err)
	must(t, <-watchDone)
	rec.requireActiveReactions(t, root, "🔒")
}

func TestMXDisconnectPreservesCompletedRoot(t *testing.T) {
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	ctx := context.Background()
	conn, err := o.MX(ctx, ipc.MXRequest{Action: "connect"})
	must(t, err)
	root := rec.snapshot()[0].ID
	o.setReaction(ctx, root, "mx_root", conn.ConnectionID, "✅", 0)
	rec.requireActiveReactions(t, root, "✅")

	_, err = o.MX(ctx, ipc.MXRequest{Action: "disconnect", ConnectionID: conn.ConnectionID})
	must(t, err)
	o.wg.Wait()
	rec.requireActiveReactions(t, root, "✅")
}
