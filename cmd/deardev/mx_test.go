package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
)

func stubMX(t *testing.T, fn func(context.Context, *ipc.Client, ipc.MXRequest) (*ipc.MXResponse, error)) {
	t.Helper()
	prev := callMX
	callMX = fn
	t.Cleanup(func() { callMX = prev })
}

func stubMXWatch(t *testing.T, fn func(context.Context, *ipc.Client, ipc.MXRequest, func(ipc.MXMessage) error) error) {
	t.Helper()
	prev := callMXWatch
	callMXWatch = fn
	t.Cleanup(func() { callMXWatch = prev })
}

func clearMXTaskEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DEARDEV_TASK_ID", "")
	t.Setenv("DEARDEV_TASK_TOKEN", "")
	t.Setenv("DEARDEV_CONNECTION", "")
	t.Setenv("DEARDEV_SESSION_KEY", "")
	t.Setenv("CODEX_THREAD_ID", "")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("DEARDEV_SOCKET", filepath.Join(t.TempDir(), "mx-test.sock"))
}

func TestMXConnectDefaultAndCodex(t *testing.T) {
	clearMXTaskEnv(t)
	var got []ipc.MXRequest
	stubMX(t, func(ctx context.Context, client *ipc.Client, req ipc.MXRequest) (*ipc.MXResponse, error) {
		if client == nil {
			t.Fatal("expected daemon client")
		}
		got = append(got, req)
		return &ipc.MXResponse{ConnectionID: "conn-1", Mode: "inbox"}, nil
	})

	out, stderr, err := runCLI("", "mx", "connect")
	if err != nil {
		t.Fatal(err)
	}
	if out != "conn-1\n" {
		t.Fatalf("connect stdout %q, want %q", out, "conn-1\n")
	}
	if !strings.Contains(stderr, "mode: inbox") {
		t.Fatalf("connect stderr %q, expected inbox mode hint", stderr)
	}
	if want := (ipc.MXRequest{Action: "connect", Agent: "standalone"}); !reflect.DeepEqual(got[0], want) {
		t.Fatalf("default connect req %+v, want %+v", got[0], want)
	}

	out, _, err = runCLI("", "mx", "connect", "--json")
	if err != nil {
		t.Fatal(err)
	}
	var resp ipc.MXResponse
	if err := json.Unmarshal([]byte(out), &resp); err != nil {
		t.Fatalf("invalid json %q: %v", out, err)
	}
	if resp.ConnectionID != "conn-1" || resp.Mode != "inbox" {
		t.Fatalf("connect json resp %+v", resp)
	}

	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := runCLI("", "mx", "connect", "--codex"); err == nil {
		t.Fatal("expected error when --codex is used without CODEX_THREAD_ID")
	}
	t.Setenv("CODEX_THREAD_ID", "thread-42")
	out, stderr, err = runCLI("", "mx", "connect", "--codex", "Investigating", "auth")
	if err != nil {
		t.Fatal(err)
	}
	if out != "conn-1\n" || !strings.Contains(stderr, "mode: inbox") {
		t.Fatalf("codex fallback stdout %q stderr %q", out, stderr)
	}
	wantCodex := ipc.MXRequest{
		Action:     "connect",
		SessionKey: "codex:thread-42",
		Agent:      "codex",
		PID:        os.Getppid(),
		SessionID:  "thread-42",
		Directory:  cwd,
		Message:    "Investigating auth",
	}
	if !reflect.DeepEqual(got[2], wantCodex) {
		t.Fatalf("codex connect req %+v, want %+v", got[2], wantCodex)
	}
}

func TestMXInboxAndDisconnectConnectionResolution(t *testing.T) {
	clearMXTaskEnv(t)
	var got []ipc.MXRequest
	var nextResp *ipc.MXResponse
	stubMX(t, func(ctx context.Context, client *ipc.Client, req ipc.MXRequest) (*ipc.MXResponse, error) {
		got = append(got, req)
		return nextResp, nil
	})

	for _, args := range [][]string{{"mx", "inbox"}, {"mx", "disconnect"}} {
		if _, _, err := runCLI("", args...); err == nil {
			t.Fatalf("%v should require a connection ID", args)
		}
	}
	if len(got) != 0 {
		t.Fatalf("unexpected IPC calls: %+v", got)
	}

	t.Setenv("DEARDEV_CONNECTION", "env-conn")
	nextResp = &ipc.MXResponse{ConnectionID: "env-conn", Messages: []string{"first", "second"}}
	out, _, err := runCLI("", "mx", "inbox")
	if err != nil {
		t.Fatal(err)
	}
	if out != "first\nsecond\n" {
		t.Fatalf("inbox stdout %q", out)
	}
	if want := (ipc.MXRequest{Action: "inbox", ConnectionID: "env-conn"}); !reflect.DeepEqual(got[0], want) {
		t.Fatalf("inbox req %+v, want %+v", got[0], want)
	}

	nextResp = &ipc.MXResponse{ConnectionID: "flag-conn", Messages: nil}
	out, _, err = runCLI("", "mx", "inbox", "--connection", "flag-conn")
	if err != nil {
		t.Fatal(err)
	}
	if out != "" {
		t.Fatalf("empty inbox stdout %q, want empty", out)
	}
	if want := (ipc.MXRequest{Action: "inbox", ConnectionID: "flag-conn"}); !reflect.DeepEqual(got[1], want) {
		t.Fatalf("override inbox req %+v, want %+v", got[1], want)
	}

	nextResp = &ipc.MXResponse{ConnectionID: "flag-conn", Messages: []string{"hello"}}
	out, _, err = runCLI("", "mx", "inbox", "--connection", "flag-conn", "--json")
	if err != nil {
		t.Fatal(err)
	}
	var resp ipc.MXResponse
	if err := json.Unmarshal([]byte(out), &resp); err != nil {
		t.Fatalf("invalid json %q: %v", out, err)
	}
	if !reflect.DeepEqual(resp.Messages, []string{"hello"}) {
		t.Fatalf("inbox json messages %+v", resp.Messages)
	}

	nextResp = &ipc.MXResponse{ConnectionID: "env-conn"}
	out, _, err = runCLI("", "mx", "disconnect")
	if err != nil || out != "" {
		t.Fatalf("disconnect stdout %q err %v", out, err)
	}
	if want := (ipc.MXRequest{Action: "disconnect", ConnectionID: "env-conn"}); !reflect.DeepEqual(got[3], want) {
		t.Fatalf("disconnect req %+v, want %+v", got[3], want)
	}

	out, _, err = runCLI("", "mx", "disconnect", "--connection", "flag-conn", "--json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(out), &resp); err != nil || resp.ConnectionID != "env-conn" {
		t.Fatalf("disconnect json stdout %q err %v", out, err)
	}
}

func TestMXStandaloneSendAskDone(t *testing.T) {
	clearMXTaskEnv(t)
	var got []ipc.MXRequest
	var answer string
	stubMX(t, func(ctx context.Context, client *ipc.Client, req ipc.MXRequest) (*ipc.MXResponse, error) {
		got = append(got, req)
		if req.Action == "ask" {
			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("expected deadline on ask context")
			}
			return &ipc.MXResponse{ConnectionID: req.ConnectionID, Answer: answer}, nil
		}
		return &ipc.MXResponse{ConnectionID: req.ConnectionID}, nil
	})

	// One-off send from stdin without a connection ID.
	out, _, err := runCLI("line 1\n", "mx", "send", "-")
	if err != nil || out != "" {
		t.Fatalf("send stdout %q err %v", out, err)
	}
	if want := (ipc.MXRequest{Action: "send", Message: "line 1\n"}); !reflect.DeepEqual(got[0], want) {
		t.Fatalf("send req %+v, want %+v", got[0], want)
	}

	// One-off ask with default 30m timeout; stdout contains only the answer.
	answer = "ship it"
	out, stderr, err := runCLI("", "mx", "ask", "Ready?")
	if err != nil {
		t.Fatal(err)
	}
	if out != "ship it\n" || stderr != "" {
		t.Fatalf("ask stdout %q stderr %q", out, stderr)
	}
	if want := (ipc.MXRequest{Action: "ask", Message: "Ready?", Timeout: 30 * time.Minute}); !reflect.DeepEqual(got[1], want) {
		t.Fatalf("ask req %+v, want %+v", got[1], want)
	}

	// Answer already ending with newline does not gain an extra blank line.
	answer = "yes\n"
	out, _, err = runCLI("", "mx", "ask", "--timeout", "2m", "Proceed?")
	if err != nil || out != "yes\n" {
		t.Fatalf("ask stdout %q err %v", out, err)
	}
	if got[2].Timeout != 2*time.Minute {
		t.Fatalf("ask timeout %v, want 2m", got[2].Timeout)
	}

	// Empty answer prints nothing.
	answer = ""
	out, _, err = runCLI("", "mx", "ask", "Wait?")
	if err != nil || out != "" {
		t.Fatalf("empty ask stdout %q err %v", out, err)
	}

	// --json emits structured response.
	answer = "option A"
	out, _, err = runCLI("", "mx", "ask", "--json", "Which option?")
	if err != nil {
		t.Fatal(err)
	}
	var resp ipc.MXResponse
	if err := json.Unmarshal([]byte(out), &resp); err != nil || resp.Answer != "option A" {
		t.Fatalf("ask json %q err %v", out, err)
	}

	// Invalid timeout fails locally.
	if _, _, err := runCLI("", "mx", "ask", "--timeout", "0s", "Bad?"); err == nil {
		t.Fatal("expected error for zero timeout")
	}

	// Done forwards DEARDEV_CONNECTION when set.
	t.Setenv("DEARDEV_CONNECTION", "conn-9")
	out, _, err = runCLI("", "mx", "done", "all", "done")
	if err != nil || out != "" {
		t.Fatalf("done stdout %q err %v", out, err)
	}
	if want := (ipc.MXRequest{Action: "done", ConnectionID: "conn-9", Message: "all done"}); !reflect.DeepEqual(got[len(got)-1], want) {
		t.Fatalf("done req %+v, want %+v", got[len(got)-1], want)
	}
}

func TestMXManagedTaskNeverDowngrades(t *testing.T) {
	socket, calls := agentSocket(t)
	t.Setenv("DEARDEV_SOCKET", socket)
	t.Setenv("DEARDEV_CONNECTION", "should-be-ignored")
	stubMX(t, func(ctx context.Context, client *ipc.Client, req ipc.MXRequest) (*ipc.MXResponse, error) {
		t.Fatalf("managed mode downgraded to standalone MX: %+v", req)
		return nil, errors.New("unexpected standalone call")
	})

	for _, tc := range []struct {
		name  string
		id    string
		token string
	}{
		{"only task id", "agent-task", ""},
		{"only task token", "", "agent-token"},
		{"both set", "agent-task", "agent-token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DEARDEV_TASK_ID", tc.id)
			t.Setenv("DEARDEV_TASK_TOKEN", tc.token)
			for _, verb := range []string{"send", "ask", "done"} {
				out, _, err := runCLI("", "mx", verb, "hi")
				if err != nil {
					t.Fatalf("mx %s err: %v", verb, err)
				}
				if out != "" {
					t.Fatalf("mx %s stdout %q, want empty", verb, out)
				}
				req, call := getCLIRequest[ipc.ToolMXMessageRequest](t, calls, "/tool/mx/"+verb)
				if req.Message != "hi" || call.task != tc.id || call.token != tc.token {
					t.Fatalf("mx %s call=%+v req=%+v", verb, call, req)
				}
			}
		})
	}

	t.Setenv("DEARDEV_TASK_ID", "agent-task")
	t.Setenv("DEARDEV_TASK_TOKEN", "agent-token")
	for _, args := range [][]string{{"mx", "connect"}, {"mx", "inbox"}, {"mx", "watch"}, {"mx", "status"}, {"mx", "disconnect"}, {"mx", "install"}, {"mx", "check"}} {
		if _, _, err := runCLI("", args...); err == nil || !strings.Contains(err.Error(), "standalone mode") {
			t.Fatalf("%v should fail clearly in managed mode, got err=%v", args, err)
		}
	}
	if _, _, err := runCLI("", "mx", "send", "--connection", "conn-1", "hi"); err == nil {
		t.Fatal("expected error when --connection is passed in managed mode")
	}
	if _, _, err := runCLI("", "mx", "send", "--session-key", "sk-1", "hi"); err == nil {
		t.Fatal("expected error when --session-key is passed in managed mode")
	}
	if _, _, err := runCLI("", "mx", "ask", "--timeout", "1m", "hi"); err == nil {
		t.Fatal("expected error when --timeout is passed in managed mode")
	}
	out, _, err := runCLI("", "mx", "send", "--json", "hi")
	if err != nil {
		t.Fatal(err)
	}
	var action ipc.ActionResponse
	if err := json.Unmarshal(bytes.TrimSpace([]byte(out)), &action); err != nil || !action.OK {
		t.Fatalf("managed --json stdout %q err %v", out, err)
	}
	getCLIRequest[ipc.ToolMXMessageRequest](t, calls, "/tool/mx/send")
}

func TestMXInboxPeekAckWaitAndWatchCLI(t *testing.T) {
	clearMXTaskEnv(t)
	var got []ipc.MXRequest
	stubMX(t, func(ctx context.Context, client *ipc.Client, req ipc.MXRequest) (*ipc.MXResponse, error) {
		got = append(got, req)
		if req.AckSeq > 0 {
			return &ipc.MXResponse{ConnectionID: "c1", Acked: 2}, nil
		}
		return &ipc.MXResponse{
			ConnectionID: "c1",
			Messages:     []string{"line1\nline2", "second"},
			Items: []ipc.MXMessage{
				{Seq: 1, Body: "line1\nline2"},
				{Seq: 2, Body: "second"},
			},
		}, nil
	})
	var watchReq ipc.MXRequest
	stubMXWatch(t, func(ctx context.Context, client *ipc.Client, req ipc.MXRequest, onMessage func(ipc.MXMessage) error) error {
		watchReq = req
		if err := onMessage(ipc.MXMessage{Seq: 5, Sender: "@alice:test", Body: "ping"}); err != nil {
			return err
		}
		return onMessage(ipc.MXMessage{Seq: 6, Sender: "@alice:test", Body: "pong"})
	})

	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "conv-99")
	out, _, err := runCLI("", "mx", "inbox", "--peek", "--after", "1")
	if err != nil {
		t.Fatal(err)
	}
	if out != "line1\nline2\n---\nsecond\n" {
		t.Fatalf("multiline inbox stdout = %q", out)
	}
	if want := (ipc.MXRequest{Action: "inbox", SessionKey: "agy:conv-99", AutoSessionKey: true, Peek: true, AfterSeq: 1}); !reflect.DeepEqual(got[0], want) {
		t.Fatalf("peek req = %+v, want %+v", got[0], want)
	}

	if _, _, err := runCLI("", "mx", "inbox", "--ack", "0"); err == nil {
		t.Fatal("expected error for --ack 0")
	}
	if _, _, err := runCLI("", "mx", "inbox", "--ack", "2", "--peek"); err == nil {
		t.Fatal("expected error combining --ack and --peek")
	}
	if _, _, err := runCLI("", "mx", "inbox", "--after", "1"); err == nil {
		t.Fatal("expected error passing --after without --peek")
	}
	if _, _, err := runCLI("", "mx", "inbox", "--timeout", "1m"); err == nil {
		t.Fatal("expected error passing --timeout without --wait")
	}
	if _, _, err := runCLI("", "mx", "inbox", "--connection", "c1", "--session-key", "sk1"); err == nil {
		t.Fatal("expected error combining --connection and --session-key")
	}

	if _, _, err := runCLI("", "mx", "inbox", "--exact"); err == nil {
		t.Fatal("expected error passing --exact without --ack")
	}
	// Explicit --session-key takes precedence over exported DEARDEV_CONNECTION.
	t.Setenv("DEARDEV_CONNECTION", "exported-conn")
	out, _, err = runCLI("", "mx", "inbox", "--session-key", "explicit-sk", "--ack", "2", "--exact")
	if err != nil || out != "" {
		t.Fatalf("ack stdout=%q err=%v", out, err)
	}
	if !got[1].Ack || !got[1].Exact || got[1].AckSeq != 2 || got[1].ConnectionID != "" || got[1].SessionKey != "explicit-sk" || got[1].AutoSessionKey {
		t.Fatalf("ack req = %+v", got[1])
	}
	t.Setenv("DEARDEV_CONNECTION", "")

	out, _, err = runCLI("", "mx", "inbox", "--wait", "--timeout", "10s")
	if err != nil {
		t.Fatal(err)
	}
	if !got[2].Wait || got[2].Timeout != 10*time.Second {
		t.Fatalf("wait req = %+v", got[2])
	}

	out, _, err = runCLI("", "mx", "watch", "--after", "4", "--auto-ack", "--timeout", "5s")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 2 {
		t.Fatalf("watch NDJSON lines = %q", out)
	}
	var m1, m2 ipc.MXMessage
	if err := json.Unmarshal([]byte(lines[0]), &m1); err != nil || m1.Seq != 5 || m1.Body != "ping" {
		t.Fatalf("line 1 = %q err=%v", lines[0], err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &m2); err != nil || m2.Seq != 6 || m2.Body != "pong" {
		t.Fatalf("line 2 = %q err=%v", lines[1], err)
	}
	if want := (ipc.MXRequest{Action: "watch", SessionKey: "agy:conv-99", AutoSessionKey: true, AfterSeq: 4, AutoAck: true, Timeout: 5 * time.Second}); !reflect.DeepEqual(watchReq, want) {
		t.Fatalf("watch req = %+v, want %+v", watchReq, want)
	}
}

func TestMXConnectResumeHookAgyAndInstallCheck(t *testing.T) {
	clearMXTaskEnv(t)

	// --resume requires --codex.
	if _, _, err := runCLI("", "mx", "connect", "--resume"); err == nil {
		t.Fatal("expected error for --resume without --codex")
	}

	var got []ipc.MXRequest
	var ackErr error
	stubMX(t, func(ctx context.Context, client *ipc.Client, req ipc.MXRequest) (*ipc.MXResponse, error) {
		got = append(got, req)
		if req.Action == "connect" {
			return &ipc.MXResponse{ConnectionID: "c-res", Mode: "codex-resume", SessionKey: req.SessionKey}, nil
		}
		if req.Ack {
			if ackErr != nil {
				return nil, ackErr
			}
			return &ipc.MXResponse{ConnectionID: "c-agy", Acked: 2}, nil
		}
		return &ipc.MXResponse{
			ConnectionID: "c-agy",
			Items: []ipc.MXMessage{
				{Seq: 10, Sender: "@alice:test", Body: "First"},
				{Seq: 11, Sender: "@bob:test", Body: "Second"},
			},
		}, nil
	})

	t.Setenv("CODEX_THREAD_ID", "thread-9")
	out, _, err := runCLI("", "mx", "connect", "--codex", "--resume")
	if err != nil || out != "c-res\n" {
		t.Fatalf("connect --codex --resume out=%q err=%v", out, err)
	}
	if !got[0].Resume || got[0].Agent != "codex" {
		t.Fatalf("connect req = %+v", got[0])
	}

	// agy PreInvocation hook injects unread messages and acks maxSeq without force_continue.
	preIn := `{"conversationId":"conv-1","hookEventName":"PreInvocation"}`
	out, _, err = runCLI(preIn, "mx", "hook", "agy")
	if err != nil {
		t.Fatalf("mx hook agy PreInvocation err: %v", err)
	}
	var hookOut struct {
		InjectSteps []struct {
			UserMessage string `json:"userMessage"`
		} `json:"injectSteps"`
		TerminationBehavior string `json:"terminationBehavior"`
	}
	if err := json.Unmarshal([]byte(out), &hookOut); err != nil {
		t.Fatalf("invalid hook output %q: %v", out, err)
	}
	if len(hookOut.InjectSteps) != 1 || !strings.Contains(hookOut.InjectSteps[0].UserMessage, "[Matrix from @alice:test]\nFirst") ||
		!strings.Contains(hookOut.InjectSteps[0].UserMessage, "[Matrix from @bob:test]\nSecond") || hookOut.TerminationBehavior != "" {
		t.Fatalf("unexpected PreInvocation output: %+v", hookOut)
	}
	if !reflect.DeepEqual(got[1], ipc.MXRequest{Action: "status", SessionKey: "agy:conv-1", State: "running", Agent: "agy", PID: os.Getppid()}) ||
		got[2].SessionKey != "agy:conv-1" || !got[2].Peek || !got[3].Ack || got[3].AckSeq != 11 || got[3].ConnectionID != "c-agy" {
		t.Fatalf("hook IPC calls = %+v", got[1:])
	}

	// agy PostInvocation hook sets terminationBehavior=force_continue.
	postCalls := len(got)
	postIn := `{"conversationId":"conv-1","hookEventName":"PostInvocation"}`
	out, _, err = runCLI(postIn, "mx", "hook", "agy")
	if err != nil {
		t.Fatalf("mx hook agy PostInvocation err: %v", err)
	}
	hookOut = struct {
		InjectSteps []struct {
			UserMessage string `json:"userMessage"`
		} `json:"injectSteps"`
		TerminationBehavior string `json:"terminationBehavior"`
	}{}
	if err := json.Unmarshal([]byte(out), &hookOut); err != nil || hookOut.TerminationBehavior != "force_continue" {
		t.Fatalf("unexpected PostInvocation output %q err=%v", out, err)
	}

	for _, req := range got[postCalls:] {
		if req.Action == "status" && req.State == "idle" {
			t.Fatalf("force_continue reported idle: %+v", req)
		}
	}
	// If writing stdout fails (e.g. broken pipe), hook must NOT acknowledge the inbox.
	ackCountBefore := 0
	for _, r := range got {
		if r.Ack {
			ackCountBefore++
		}
	}
	errCmd := newRootCmd()
	errCmd.SetIn(strings.NewReader(postIn))
	errCmd.SetOut(failingWriter{})
	errCmd.SetErr(&bytes.Buffer{})
	errCmd.SetArgs([]string{"mx", "hook", "agy"})
	if err := errCmd.Execute(); err == nil {
		t.Fatal("expected write error when stdout fails")
	}
	ackCountAfter := 0
	for _, r := range got {
		if r.Ack {
			ackCountAfter++
		}
	}
	if ackCountAfter != ackCountBefore {
		t.Fatalf("hook acked inbox despite stdout write failure: before=%d after=%d", ackCountBefore, ackCountAfter)
	}

	// Ack failure after successful stdout write still returns the written injection cleanly.
	ackErr = errors.New("db busy")
	out, _, err = runCLI(postIn, "mx", "hook", "agy")
	if err != nil || !strings.Contains(out, "force_continue") {
		t.Fatalf("expected injection output on post-write ack error, got %q err=%v", out, err)
	}
	ackErr = nil

	// Managed mode hook always fails open with {} and does not hit standalone IPC.
	t.Setenv("DEARDEV_TASK_ID", "task-1")
	before := len(got)
	out, _, err = runCLI(postIn, "mx", "hook", "agy")
	if err != nil || strings.TrimSpace(out) != "{}" || len(got) != before {
		t.Fatalf("managed hook out=%q err=%v calls=%d", out, err, len(got)-before)
	}
	t.Setenv("DEARDEV_TASK_ID", "")

	// Install & check adapters into a temp HOME.
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	out, _, err = runCLI("", "mx", "install")
	if err != nil || !strings.Contains(out, "pi") || !strings.Contains(out, "opencode") || !strings.Contains(out, "agy") {
		t.Fatalf("mx install out=%q err=%v", out, err)
	}
	out, _, err = runCLI("", "mx", "check")
	if err != nil || strings.Contains(out, "Missing") {
		t.Fatalf("mx check out=%q err=%v", out, err)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("broken pipe")
}

func TestMXStatusCLI(t *testing.T) {
	clearMXTaskEnv(t)
	var got []ipc.MXRequest
	stubMX(t, func(_ context.Context, _ *ipc.Client, req ipc.MXRequest) (*ipc.MXResponse, error) {
		got = append(got, req)
		return &ipc.MXResponse{Connection: &ipc.MXConnectionSummary{
			ShortID: 1, Tag: "c1", Agent: "pi", State: "idle", WatcherAttached: true,
		}}, nil
	})
	out, _, err := runCLI("", "mx", "status", "--connection", "private-token")
	if err != nil || !strings.Contains(out, "c1 pi [idle]") || strings.Contains(out, "private-token") {
		t.Fatalf("status output %q, err %v", out, err)
	}
	if want := (ipc.MXRequest{Action: "status", ConnectionID: "private-token"}); !reflect.DeepEqual(got[0], want) {
		t.Fatalf("query = %+v, want %+v", got[0], want)
	}
	out, _, err = runCLI("", "mx", "status", "--session-key", "pi:private", "--agent", "pi",
		"--state", "idle", "--detail", "", "--pid", "42", "--up-to-seq", "10", "--json")
	if want := (ipc.MXRequest{Action: "status", SessionKey: "pi:private", Agent: "pi", State: "idle",
		DetailSet: true, PID: 42, UpToSeq: 10}); err != nil || len(got) != 2 || !reflect.DeepEqual(got[1], want) {
		t.Fatalf("report = %+v, err %v", got, err)
	}
	var resp ipc.MXResponse
	if err := json.Unmarshal([]byte(out), &resp); err != nil || resp.Connection == nil || resp.Connection.Tag != "c1" || strings.Contains(out, "private") {
		t.Fatalf("status json %s, err %v", out, err)
	}
	for _, flags := range [][]string{{"--state", "exited"}, {"--state", ""}, {"--up-to-seq", "2"}, {"--agent", "other"}} {
		if _, _, err := runCLI("", append([]string{"mx", "status", "--connection", "token"}, flags...)...); err == nil {
			t.Fatalf("accepted invalid flags %v", flags)
		}
	}
	for _, name := range []string{"DEARDEV_TASK_ID", "DEARDEV_TASK_TOKEN"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "managed")
			if _, _, err := runCLI("", "mx", "status", "--connection", "token"); err == nil || !strings.Contains(err.Error(), "standalone mode") {
				t.Fatalf("managed error = %v", err)
			}
		})
	}
	if len(got) != 2 {
		t.Fatalf("unexpected status requests: %+v", got)
	}
}

func TestAgyIdleOnlyAfterEmptyInbox(t *testing.T) {
	clearMXTaskEnv(t)
	var calls []ipc.MXRequest
	stubMX(t, func(_ context.Context, _ *ipc.Client, req ipc.MXRequest) (*ipc.MXResponse, error) {
		calls = append(calls, req)
		return &ipc.MXResponse{}, nil
	})
	out, _, err := runCLI(`{"conversationId":"one","hookEventName":"PostInvocation"}`, "mx", "hook", "agy")
	want := ipc.MXRequest{Action: "status", Agent: "agy", SessionKey: "agy:one", PID: os.Getppid(), State: "idle"}
	if err != nil || out != "{}\n" || len(calls) != 2 || !calls[0].Peek || !reflect.DeepEqual(calls[1], want) {
		t.Fatalf("empty PostInvocation output %q err %v, calls %+v", out, err, calls)
	}
}

func TestMXAskPollOptions(t *testing.T) {
	clearMXTaskEnv(t)
	var called bool
	stubMX(t, func(_ context.Context, _ *ipc.Client, req ipc.MXRequest) (*ipc.MXResponse, error) {
		called = true
		if req.Action != "ask" || req.Message != "Which release?" || !reflect.DeepEqual(req.Options, []string{"Alpha, beta", "Stable"}) {
			t.Fatalf("unexpected poll request %+v", req)
		}
		return &ipc.MXResponse{Answer: "Stable"}, nil
	})
	out, _, err := runCLI("", "mx", "ask", "-o", " Alpha, beta ", "Which release?", "--option", "Stable")
	if err != nil || !called || out != "Stable\n" {
		t.Fatalf("poll ask stdout = %q, called = %t, err = %v", out, called, err)
	}
	for _, args := range [][]string{
		{"mx", "ask", "Only one", "-o", "one"},
		{"mx", "ask", "Blank", "-o", "one", "-o", "  "},
		{"mx", "ask", "Multiple", "--multi", "-o", "one", "-o", "two"},
		{"mx", "send", "Options unavailable", "-o", "one"},
	} {
		called = false
		if _, _, err := runCLI("", args...); err == nil || called {
			t.Errorf("invalid invocation %v, called = %t, err = %v", args, called, err)
		}
	}
}

func TestMXAskPollOptionsManaged(t *testing.T) {
	clearMXTaskEnv(t)
	socket, calls := agentSocket(t)
	t.Setenv("DEARDEV_SOCKET", socket)
	t.Setenv("DEARDEV_TASK_ID", "task-id")
	t.Setenv("DEARDEV_TASK_TOKEN", "task-token")
	stubMX(t, func(context.Context, *ipc.Client, ipc.MXRequest) (*ipc.MXResponse, error) {
		t.Fatal("managed ask used standalone IPC")
		return nil, nil
	})
	if _, _, err := runCLI("Pick **one**.", "mx", "ask", "--option", " one ", "-o", "two", "-"); err != nil {
		t.Fatal(err)
	}
	req, call := getCLIRequest[ipc.ToolMXMessageRequest](t, calls, "/tool/mx/ask")
	if req.Message != "Pick **one**." || !reflect.DeepEqual(req.Options, []string{"one", "two"}) ||
		call.task != "task-id" || call.token != "task-token" {
		t.Fatalf("unexpected managed poll request %+v via %s", req, call.path)
	}
}
