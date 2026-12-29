package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func TestMXStatusReportClearsOnlyDeliveredBoundary(t *testing.T) {
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	ctx := context.Background()
	const session = "pi:private-session"
	conn, err := o.MX(ctx, ipc.MXRequest{Action: "connect", SessionKey: session, PID: os.Getpid(), Message: "Watch the build"})
	must(t, err)
	id := conn.ConnectionID
	root := rec.snapshot()[0].ID
	status, err := o.MX(ctx, ipc.MXRequest{Action: "status", SessionKey: session})
	must(t, err)
	if c := status.Connection; c == nil || c.Tag != "c1" || c.Agent != "pi" || c.State != "unknown" || c.Title != "Watch the build" {
		t.Fatalf("initial status = %+v", c)
	}
	if _, err := o.MX(ctx, ipc.MXRequest{Action: "status", ConnectionID: "c1"}); !errors.Is(err, ipc.ErrNotFound) {
		t.Fatalf("short ID accepted as connection credential: %v", err)
	}

	for _, ev := range []string{"$first", "$next", "$unread"} {
		o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: ev, ThreadRootID: root, Body: ev})
	}
	items, err := o.store.PeekMXInbox(ctx, id, 0)
	must(t, err)
	_, err = o.MX(ctx, ipc.MXRequest{Action: "inbox", ConnectionID: id, AckSeq: items[0].Seq})
	must(t, err)
	rec.requireActiveReactions(t, "$first", "👀")
	acked := make(chan error, 1)
	go func() {
		_, err := o.MX(ctx, ipc.MXRequest{Action: "inbox", ConnectionID: id, AckSeq: items[1].Seq, Exact: true})
		acked <- err
	}()
	status, err = o.MX(ctx, ipc.MXRequest{Action: "status", ConnectionID: id, Agent: "pi", State: "idle",
		Detail: "Finished " + session + " " + id, PID: 1 << 30, UpToSeq: items[0].Seq})
	must(t, err)
	must(t, <-acked)
	c := status.Connection
	if c == nil || c.State != "idle" || c.StateUpdatedAt == "" || c.StaleProcess || !strings.Contains(c.StateDetail, "Finished") {
		t.Fatalf("reported status = %+v", c)
	}
	raw, err := json.Marshal(status)
	must(t, err)
	if strings.Contains(string(raw), session) || strings.Contains(string(raw), id) || strings.Contains(string(raw), "connection_id") {
		t.Fatalf("status exposed a credential: %s", raw)
	}
	if runtime.GOOS == "linux" {
		stored, err := o.store.GetMXConnection(ctx, mx.RoomID(), id)
		must(t, err)
		if stored.AgentPID != os.Getpid() || stored.AgentProcStartTime == 0 {
			t.Fatalf("invalid PID replaced verified identity: %+v", stored)
		}
	}
	rec.requireActiveReactions(t, "$first")
	rec.requireActiveReactions(t, "$next", "👀")
	rec.requireActiveReactions(t, "$unread", "📥")
	status, err = o.MX(ctx, ipc.MXRequest{Action: "status", ConnectionID: id, State: "idle"})
	must(t, err)
	if status.Connection.UnreadCount != 1 {
		t.Fatalf("unread count = %d", status.Connection.UnreadCount)
	}
	rec.requireActiveReactions(t, "$next", "👀")
}

func TestMXClosedWhitelistAndMainRoomCommands(t *testing.T) {
	mx, rec := recordMatrix(t)
	enabled := false
	o := workflowOrchestrator(t, &config.Config{Power: config.PowerConfig{Enabled: &enabled}}, nil, mx)
	ctx := context.Background()
	expiry := time.Now().Add(time.Hour)
	first := store.MXConnection{ID: "private-auth-token", SessionKey: "agy:private-session", Directory: "/private/project",
		RoomID: mx.RoomID(), ThreadID: "$first-root", Mode: "inbox", Agent: "agy", ExpiresAt: expiry, Title: "Inspect <build>"}
	second := store.MXConnection{ID: "second-token", RoomID: mx.RoomID(), ThreadID: "$second-root", Mode: "inbox",
		Agent: "opencode", ExpiresAt: expiry}
	must(t, o.store.CreateMXConnection(ctx, first))
	must(t, o.store.CreateMXConnection(ctx, second))
	_, err := o.MX(ctx, ipc.MXRequest{Action: "status", ConnectionID: first.ID, State: "running",
		Detail: "Inspecting " + first.Directory + " " + first.SessionKey + " " + first.ID})
	must(t, err)
	index := 0
	send := func(root, reply, body string, stale bool) (string, []matrixEvent) {
		t.Helper()
		before := len(rec.snapshot())
		index++
		id := fmt.Sprintf("$command-%d", index)
		must(t, o.handleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: id,
			ThreadRootID: root, ReplyToEventID: reply, ReplyIsFallback: root != "" && reply != "",
			Body: body, IsCommand: true, Stale: stale}))
		return id, rec.snapshot()[before:]
	}
	checkReply := func(events []matrixEvent, root, text string) {
		t.Helper()
		n := 0
		for _, event := range events {
			if event.Body == "" {
				continue
			}
			n++
			if event.Rel.Event != root || !strings.Contains(event.Body, text) {
				t.Fatalf("unexpected command reply: %+v", event)
			}
			for _, secret := range []string{first.ID, first.SessionKey, first.Directory} {
				if strings.Contains(event.Body, secret) || strings.Contains(event.HTML, secret) {
					t.Fatalf("secret in reply: %+v", event)
				}
			}
		}
		if n != 1 {
			t.Fatalf("expected one reply, got %+v", events)
		}
	}
	for _, tc := range []struct{ cmd, text string }{
		{"!status", "Connections:"}, {"!task c1", "Connection c1"}, {"!info #C1", "State: running"},
		{"!help", "deardev command reference"}, {"!task c2", "does not match"},
		{"!disconnect c2", "does not match"}, {"!shutdown when-idle", "unavailable"},
		{"!shutdown --force", "Forced shutdown"}, {"!shutdown after c2", "does not match"},
		{"!new repo do work", "only available for managed tasks"}, {"!run repo#1", "only available for managed tasks"},
		{"!issue repo title", "only available for managed tasks"}, {"!logs", "only available for managed tasks"},
		{"!steer continue", "only available for managed tasks"}, {"!fresh", "only available for managed tasks"},
		{"!stop", "only available for managed tasks"}, {"!clean", "only available for managed tasks"},
		{"!other", "Send !help"},
	} {
		_, events := send(first.ThreadID, first.ThreadID, tc.cmd, false)
		checkReply(events, first.ThreadID, tc.text)
	}
	_, events := send(first.ThreadID, second.ThreadID, "!status", false)
	checkReply(events, first.ThreadID, "different conversations")
	staleID, events := send(first.ThreadID, "", "!disconnect", true)
	checkReply(events, first.ThreadID, "offline")
	rec.requireActiveReactions(t, staleID, "❌")
	_, events = send("", "", "!status", false)
	checkReply(events, "", "c1 agy [running]")
	_, events = send("", "", "!task c1", false)
	checkReply(events, "", "Inspect <build>")
	if !strings.Contains(events[0].HTML, "Inspect &lt;build&gt;") {
		t.Fatalf("connection detail HTML not escaped: %s", events[0].HTML)
	}
	commandID, _ := send("", "", "!disconnect #C1", false)
	rec.requireActiveReactions(t, commandID, "🔒")
	rec.requireActiveReactions(t, first.ThreadID, "🔒")

	// A direct reply to an earlier card stays rooted in the original connection.
	_, cards := send("", first.ThreadID, "!info", false)
	card := cards[len(cards)-1]
	closedID, events := send("", card.ID, "!shutdown --force", false)
	checkReply(events, first.ThreadID, "closed or expired")
	rec.requireActiveReactions(t, closedID, "❌")
	commandID, _ = send(second.ThreadID, "", "!close c2", false)
	rec.requireActiveReactions(t, commandID, "🔒")
	rec.requireActiveReactions(t, second.ThreadID, "🔒")
	beforeReplay := len(rec.snapshot())
	must(t, o.handleMatrixMessage(ctx, matrix.IncomingMessage{Sender: mxTestUser, EventID: commandID,
		ThreadRootID: second.ThreadID, Body: "!close c2", IsCommand: true}))
	if len(rec.snapshot()) != beforeReplay {
		t.Fatal("replayed disconnect received a second response")
	}

	old := store.MXConnection{ID: "old", RoomID: mx.RoomID(), ThreadID: "$expired-root", Mode: "inbox",
		ExpiresAt: time.Now().Add(-48 * time.Hour)}
	must(t, o.store.CreateMXConnection(ctx, old))
	_, err = o.store.PruneMX(ctx, time.Now().Add(-24*time.Hour))
	must(t, err)
	expiredID, events := send(old.ThreadID, "", "!status", false)
	checkReply(events, old.ThreadID, "closed or expired")
	rec.requireActiveReactions(t, expiredID, "❌")
}
