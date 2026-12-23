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

func clearMXTaskEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DEARDEV_TASK_ID", "")
	t.Setenv("DEARDEV_TASK_TOKEN", "")
	t.Setenv("DEARDEV_CONNECTION", "")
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
	if want := (ipc.MXRequest{Action: "connect"}); got[0] != want {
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
	t.Setenv("CODEX_THREAD_ID", "thread-42")
	out, stderr, err = runCLI("", "mx", "connect", "--codex")
	if err != nil {
		t.Fatal(err)
	}
	if out != "conn-1\n" || !strings.Contains(stderr, "mode: inbox") {
		t.Fatalf("codex fallback stdout %q stderr %q", out, stderr)
	}
	wantCodex := ipc.MXRequest{Action: "connect", Agent: "codex", SessionID: "thread-42", Directory: cwd}
	if got[2] != wantCodex {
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
	if want := (ipc.MXRequest{Action: "inbox", ConnectionID: "env-conn"}); got[0] != want {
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
	if want := (ipc.MXRequest{Action: "inbox", ConnectionID: "flag-conn"}); got[1] != want {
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
	if want := (ipc.MXRequest{Action: "disconnect", ConnectionID: "env-conn"}); got[3] != want {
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
	if want := (ipc.MXRequest{Action: "send", Message: "line 1\n"}); got[0] != want {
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
	if want := (ipc.MXRequest{Action: "ask", Message: "Ready?", Timeout: 30 * time.Minute}); got[1] != want {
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
	if want := (ipc.MXRequest{Action: "done", ConnectionID: "conn-9", Message: "all done"}); got[len(got)-1] != want {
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
	if _, _, err := runCLI("", "mx", "send", "--connection", "conn-1", "hi"); err == nil {
		t.Fatal("expected error when --connection is passed in managed mode")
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
