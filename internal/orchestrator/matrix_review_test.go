package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func TestStructuredShutdownAndDisconnectAcrossSyncGap(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mx, _ := recordMatrix(t)
	o := workflowOrchestrator(t, standalonePowerConfig(true, time.Hour), nil, mx)
	first := connectForShutdown(t, o, 0, false)
	second := connectForShutdown(t, o, 0, false)
	const bot = "@bot:example.test"
	makeEvent := func(name, input, eventID string) map[string]any {
		t.Helper()
		for _, cmd := range matrix.BotCommands(nil) {
			if cmd.Command == name {
				content, err := cmd.ParseInput(bot, []string{"!"}, input)
				must(t, err)
				return map[string]any{"type": "m.room.message", "event_id": eventID, "sender": mxTestUser, "content": content}
			}
		}
		t.Fatalf("no registered command %s", name)
		return nil
	}
	after := makeEvent("shutdown", "!shutdown after c1", "$arm")
	cancelEvent := makeEvent("shutdown", "!shutdown cancel", "$cancel")
	disconnect := makeEvent("disconnect", "!disconnect c2", "$disconnect")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/whoami"):
			fmt.Fprint(w, `{"user_id":"`+bot+`"}`)
		case strings.HasSuffix(r.URL.Path, "/filter"):
			fmt.Fprint(w, `{"filter_id":"test"}`)
		case strings.HasSuffix(r.URL.Path, "/messages"):
			query := r.URL.Query()
			if query.Get("dir") != "b" || query.Get("to") != "previous" {
				t.Errorf("unexpected pagination query %s", query.Encode())
			}
			switch query.Get("from") {
			case "gap":
				_ = json.NewEncoder(w).Encode(map[string]any{"chunk": []any{disconnect, cancelEvent}, "end": "older"})
			case "older":
				_ = json.NewEncoder(w).Encode(map[string]any{"chunk": []any{after}, "end": "previous"})
			default:
				http.Error(w, "unexpected pagination token", http.StatusBadRequest)
			}
		case strings.HasSuffix(r.URL.Path, "/sync"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"next_batch": "latest",
				"rooms": map[string]any{"join": map[string]any{mx.RoomID(): map[string]any{
					"timeline": map[string]any{"limited": true, "prev_batch": "gap", "events": []any{disconnect}},
				}}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	syncClient := matrix.NewClient(srv.URL, "test", mx.RoomID(), []string{mxTestUser})
	var order []string
	err := syncClient.RunSyncLoopWithHandoff(ctx, "previous", func(next string) error {
		if next != "latest" || strings.Join(order, " ") != "$arm $cancel $disconnect" {
			t.Fatalf("cursor %s after %v", next, order)
		}
		cancel()
		return nil
	}, func(ctx context.Context, msg matrix.IncomingMessage) error {
		order = append(order, msg.EventID)
		if err := o.handleMatrixMessage(ctx, msg); err != nil {
			return err
		}
		switch msg.EventID {
		case "$arm":
			if !reportMXState(t, o, first, "").AutoShutdown {
				t.Fatal("structured after command did not arm c1")
			}
		case "$cancel":
			if reportMXState(t, o, first, "").AutoShutdown || o.power.State().CountdownActive {
				t.Fatal("structured cancel did not clear the request")
			}
		}
		return nil
	})
	if err != context.Canceled {
		t.Fatalf("sync returned %v", err)
	}
	if _, err := o.MX(t.Context(), ipc.MXRequest{Action: "status", ConnectionID: second.ID}); err == nil {
		t.Fatal("structured disconnect left c2 open")
	}
}

func TestMatrixNewReplayAfterTaskCommit(t *testing.T) {
	ctx := t.Context()
	cfg := testConfig(t)
	mx, _ := recordMatrix(t)
	r := newControlledRunner(t)
	o := workflowOrchestrator(t, cfg, nil, mx, r)
	msg := matrix.IncomingMessage{EventID: "$new-replay", Sender: mxTestUser, IsCommand: true, Body: "!new owner/repo -- Replay once"}
	must(t, o.handleMatrixMessage(ctx, msg))
	turn := r.next(t)
	turn.finish(t, "")
	o.wg.Wait()
	// Lose the command's final receipt, retaining the atomic task write.
	must(t, o.store.DeleteKV(ctx, "matrix:command:"+mx.RoomID()+"\x00"+msg.EventID+":complete"))
	db, err := store.Open(filepath.Join(cfg.DataDir, "state.db"))
	must(t, err)
	defer db.Close()
	restart, err := New(Options{Config: cfg, Store: db, Matrix: mx, Runners: o.runners, Logger: o.logger})
	must(t, err)
	defer restart.power.Close()
	must(t, restart.handleMatrixMessage(ctx, msg))
	tasks, err := db.ListTasks(ctx, 10)
	must(t, err)
	if len(tasks) != 1 || tasks[0].ID != turn.request.TaskID {
		t.Fatalf("replay created additional tasks: %v", tasks)
	}
}

func TestMXStatusCannotBindAnUnrelatedAgentPID(t *testing.T) {
	mx, _ := recordMatrix(t)
	o := workflowOrchestrator(t, standalonePowerConfig(false, time.Hour), nil, mx)
	client := startTestIPC(t, o)
	ctx := t.Context()
	resp, err := client.MX(ctx, ipc.MXRequest{Action: "connect", Agent: "opencode", SessionKey: "opencode:review"})
	must(t, err)
	_, err = o.Shutdown(ctx, ipc.ShutdownRequest{AfterConnection: "c1"})
	must(t, err)
	pid := startTestAgent(t)
	_, err = client.MX(ctx, ipc.MXRequest{Action: "status", SessionKey: "opencode:review", State: "idle", PID: pid})
	must(t, err)
	c, err := o.store.GetMXConnection(ctx, mx.RoomID(), resp.ConnectionID)
	must(t, err)
	if c.AgentPID != 0 {
		t.Fatal("an unrelated agent was bound to the connection")
	}
	inbox, err := client.MX(ctx, ipc.MXRequest{Action: "inbox", SessionKey: "opencode:review", Peek: true})
	must(t, err)
	if inbox.ShutdownToken != "" || resp.ShutdownToken == "" || resp.ShutdownToken == resp.ConnectionID {
		t.Fatal("shutdown and routing credentials are not isolated")
	}
}

func TestOneOffPollAcceptsReplyToQuestionCard(t *testing.T) {
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	poll, result := askStandalonePoll(t, o, ipc.MXRequest{Message: "**Which route?**"}, rec)
	events := rec.snapshot()
	if len(events) < 2 || events[0].ID == poll.ID {
		t.Fatal("expected a separate question card")
	}
	msg := matrix.IncomingMessage{EventID: "$card-answer", Sender: mxTestUser, ReplyToEventID: events[0].ID, Body: "Take the scenic route"}
	must(t, o.handleMatrixMessage(t.Context(), msg))
	answer := waitPollAnswer(t, result)
	must(t, answer.err)
	if answer.answer != msg.Body {
		t.Fatalf("answer = %q", answer.answer)
	}
	o.wg.Wait()
}

func TestMXAskTimeoutRestoresIdleState(t *testing.T) {
	for _, options := range [][]string{nil, {"Yes", "No"}} {
		t.Run(fmt.Sprint(options), func(t *testing.T) {
			mx, _ := recordMatrix(t)
			o := workflowOrchestrator(t, &config.Config{}, nil, mx)
			ctx := t.Context()
			c := connectForShutdown(t, o, 0, false)
			reportMXState(t, o, c, "idle")
			_, err := o.MX(ctx, ipc.MXRequest{Action: "ask", ConnectionID: c.ID, Message: "Continue?", Options: options, Timeout: 100 * time.Millisecond})
			if err == nil {
				t.Fatal("expected ask timeout")
			}
			state := reportMXState(t, o, c, "")
			if state.State != "idle" || state.WaitingAsk {
				t.Fatalf("state after ask timeout = %+v", state)
			}
			o.wg.Wait()
		})
	}
}

func TestFreshClosesOldPollAndRejectsItsVote(t *testing.T) {
	ctx := t.Context()
	mx, rec := recordMatrix(t)
	r := newControlledRunner(t)
	o := workflowOrchestrator(t, testConfig(t), nil, mx, r)
	res, err := o.NewTask(ctx, ipc.NewTaskRequest{Repo: "owner/repo", Goal: "Choose a plan"})
	must(t, err)
	first := r.next(t)
	before := len(rec.snapshot())
	_, err = o.ToolMXAsk(ctx, first.auth(), ipc.ToolMXMessageRequest{Question: "Old plan?", Options: testPollOptions})
	must(t, err)
	poll := waitForPoll(t, rec, before)
	first.finish(t, "")
	o.wg.Wait()

	_, err = o.FreshTask(ctx, res.TaskID, ipc.FreshRequest{})
	must(t, err)
	second := r.next(t)
	second.finish(t, "")
	o.wg.Wait()
	vote := pollVote("$obsolete-vote", poll.ID, "opt-1")
	must(t, o.handleMatrixMessage(ctx, vote))
	rec.requireActiveReactions(t, vote.EventID, "❌")
	if p := pollFromStore(t, o, poll.ID); p.Status != "closed" || p.Answer != "" || !p.PollEndSent {
		t.Fatalf("obsolete poll = %+v", p)
	}
}

func TestMXConnectRecognizesAnOwnedAgentPID(t *testing.T) {
	if socket := os.Getenv("DEARDEV_TEST_AGENT_CONNECT_SOCKET"); socket != "" {
		client := ipc.NewClient(socket)
		response, err := client.MX(t.Context(), ipc.MXRequest{Action: "connect", Agent: "opencode"})
		must(t, err)
		must(t, json.NewEncoder(os.Stdout).Encode(response.ConnectionID))
		os.Exit(0)
	}
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux Unix peer credentials")
	}
	mx, _ := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	startTestIPC(t, o)
	testBinary, err := os.Executable()
	must(t, err)
	bin := filepath.Join(t.TempDir(), "opencode")
	must(t, os.Symlink(testBinary, bin))
	cmd := exec.CommandContext(t.Context(), bin, "-test.run=^TestMXConnectRecognizesAnOwnedAgentPID$")
	cmd.Env = append(os.Environ(), "DEARDEV_TEST_AGENT_CONNECT_SOCKET="+o.cfg.SocketPath)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("agent fixture: %v (%s)", err, out)
	}
	var connectionID string
	must(t, json.Unmarshal(out, &connectionID))
	c, err := o.store.GetMXConnection(t.Context(), mx.RoomID(), connectionID)
	must(t, err)
	if c.AgentPID != cmd.Process.Pid || c.AgentProcStartTime == 0 {
		t.Fatal("verified IPC caller did not establish a process identity")
	}
}

func TestStandaloneInfoRetriesOnlyUnfinishedReply(t *testing.T) {
	ctx := t.Context()
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch attempts.Add(1) {
		case 1:
			http.Error(w, "temporary reply failure", http.StatusBadRequest)
		default:
			fmt.Fprint(w, `{"event_id":"$info-card"}`)
		}
	}))
	defer srv.Close()
	mx := matrix.NewClient(srv.URL, "test", "!room:example.test", []string{mxTestUser})
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	connection := store.MXConnection{ID: "info-connection", ThreadID: "$info-thread",
		RoomID: mx.RoomID(), Mode: "inbox", ExpiresAt: time.Now().Add(time.Hour)}
	must(t, o.store.CreateMXConnection(ctx, connection))
	msg := matrix.IncomingMessage{EventID: "$info", Sender: mxTestUser, ThreadRootID: connection.ThreadID, IsCommand: true, Body: "!info"}
	if err := o.handleMatrixMessage(ctx, msg); err == nil {
		t.Fatal("failed reply was treated as complete")
	}
	must(t, o.handleMatrixMessage(ctx, msg))
	must(t, o.handleMatrixMessage(ctx, msg))
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want one failed send and one successful retry", attempts.Load())
	}
}

func TestMXDoneReportsUnreadDeliveryFailure(t *testing.T) {
	mx, rec := recordMatrix(t)
	o := workflowOrchestrator(t, &config.Config{}, nil, mx)
	c := connectForShutdown(t, o, 0, false)
	msg := matrix.IncomingMessage{EventID: "$unread-on-close", Sender: mxTestUser, ThreadRootID: c.ThreadID, Body: "Pending guidance"}
	must(t, o.handleMatrixMessage(t.Context(), msg))
	rec.requireActiveReactions(t, msg.EventID, "📥")
	result := runMXDone(t, o, c)
	if result.UndeliveredCount != 1 {
		t.Fatalf("unread count = %d", result.UndeliveredCount)
	}
	rec.requireActiveReactions(t, msg.EventID, "❌")
	targets, err := o.store.MXReceivedByState(t.Context(), c.ID, store.MXFailed, 0, 0)
	must(t, err)
	if len(targets) != 1 || targets[0] != msg.EventID {
		t.Fatalf("failed receipts = %v", targets)
	}
	o.wg.Wait()
}
