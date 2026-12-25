package orchestrator

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
	res, err := o.MX(ctx, ipc.MXRequest{Action: "connect", Agent: "other"})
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
	events := rec.snapshot()
	if len(events) != 3 || !strings.Contains(events[0].Body, "Inbox connected") {
		t.Fatalf("Matrix events = %+v", events)
	}
	rec.reaction(t, "$message", "📥")
	rec.reaction(t, "$command", "❌")

	// Reopen the database to verify the inbox and deduplication records
	// survive daemon restarts.
	db, err := store.Open(filepath.Join(o.cfg.DataDir, "state.db"))
	must(t, err)
	defer db.Close()
	reopened, err := New(Options{Config: o.cfg, Store: db, Matrix: mx, Runners: o.runners, Logger: o.logger})
	must(t, err)
	defer reopened.power.Close()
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
	_, err = reopened.MX(ctx, ipc.MXRequest{Action: "done", ConnectionID: res.ConnectionID, Message: "Complete"})
	must(t, err)
	events = rec.snapshot()
	if len(events) != 4 || !strings.Contains(events[3].Body, "Complete") || events[3].Rel.Event != binding.ThreadID || len(events[3].Mentions.UserIDs) != 1 {
		t.Fatalf("completion events = %+v", events)
	}
	_, err = reopened.MX(ctx, inbox)
	if !errors.Is(err, ipc.ErrNotFound) {
		t.Fatalf("closed inbox error = %v", err)
	}
	cmd.EventID = "$closed-command"
	reopened.HandleMatrixMessage(ctx, cmd)
	rec.reaction(t, "$closed-command", "❌")
	if len(rec.snapshot()) != 5 {
		t.Fatal("closed independent thread leaked into task command handling")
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
	reply := matrix.IncomingMessage{Sender: mxTestUser, EventID: "$fallback", ThreadRootID: question.ID,
		ReplyToEventID: question.ID, ReplyIsFallback: true, Body: "Ordinary thread message"}
	o.HandleMatrixMessage(ctx, reply)
	reply.EventID, reply.ReplyIsFallback, reply.Body = "$answer", false, "Direct answer"
	o.HandleMatrixMessage(ctx, reply)
	select {
	case <-ctx.Done():
		t.Fatal("ask did not return")
	case res := <-ch:
		must(t, res.err)
		if res.resp.Answer != "Direct answer" || res.resp.ConnectionID != "" || res.resp.Mode != "" || len(res.resp.Messages) != 0 {
			t.Fatalf("ask response = %+v", res.resp)
		}
	}
	rec.reaction(t, "$answer", "✅")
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
	events := rec.snapshot()
	if len(events) != 3 {
		t.Fatalf("Matrix events = %+v", events)
	}
	rec.reaction(t, "$queued", "👀")
	rec.reaction(t, "$fallback", "📥")
	inbox, err := o.MX(ctx, ipc.MXRequest{Action: "inbox", ConnectionID: conn.ConnectionID})
	must(t, err)
	if !slices.Equal(inbox.Messages, []string{"Keep this"}) {
		t.Fatalf("inbox = %+v", inbox)
	}
	_, err = o.MX(ctx, ipc.MXRequest{Action: "disconnect", ConnectionID: conn.ConnectionID})
	must(t, err)
	rec.reaction(t, root, "🔒")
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
	if len(rec.snapshot()) != 1 {
		t.Fatal("expired thread leaked into task command handling")
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: "$late",
		ThreadRootID: c.ThreadID, Body: "More information"})
	rec.reaction(t, "$late", "❌")
	events := rec.snapshot()
	if len(events) != 3 || events[2].Rel.Event != c.ThreadID || !strings.Contains(events[2].Body, "not delivered") {
		t.Fatalf("missing expiry notice: %+v", events)
	}
}
