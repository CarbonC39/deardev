package ipc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

type mockHandler struct {
	statusResp   *StatusResponse
	detailResp   *TaskDetailResponse
	logsResp     *LogsResponse
	actionResp   *ActionResponse
	shutdownResp *ShutdownResponse
	err          error
	lastTaskID   string
	lastLines    int
	lastRunReq   RunTaskRequest
	lastNewReq   NewTaskRequest
	lastFreshReq FreshRequest
	lastContent  string
	lastShutdown ShutdownRequest
	toolCalls    chan toolCall
}

func (m *mockHandler) Status(ctx context.Context) (*StatusResponse, error) {
	return m.statusResp, m.err
}

func (m *mockHandler) TaskDetail(ctx context.Context, taskID string) (*TaskDetailResponse, error) {
	m.lastTaskID = taskID
	return m.detailResp, m.err
}

func (m *mockHandler) TaskLogs(ctx context.Context, taskID string, lines int) (*LogsResponse, error) {
	m.lastTaskID = taskID
	m.lastLines = lines
	return m.logsResp, m.err
}

func (m *mockHandler) RunTask(ctx context.Context, req RunTaskRequest) (*ActionResponse, error) {
	m.lastRunReq = req
	return m.actionResp, m.err
}

func (m *mockHandler) NewTask(ctx context.Context, req NewTaskRequest) (*ActionResponse, error) {
	m.lastNewReq = req
	return m.actionResp, m.err
}

func (m *mockHandler) FreshTask(ctx context.Context, taskID string, req FreshRequest) (*ActionResponse, error) {
	m.lastTaskID = taskID
	m.lastFreshReq = req
	return m.actionResp, m.err
}

func (m *mockHandler) AppendTask(ctx context.Context, taskID string, req SupplementRequest) (*ActionResponse, error) {
	m.lastTaskID = taskID
	m.lastContent = req.Content
	return m.actionResp, m.err
}

func (m *mockHandler) SteerTask(ctx context.Context, taskID string, content string) (*ActionResponse, error) {
	m.lastTaskID = taskID
	m.lastContent = content
	return m.actionResp, m.err
}

func (m *mockHandler) StopTask(ctx context.Context, taskID string) (*ActionResponse, error) {
	m.lastTaskID = taskID
	return m.actionResp, m.err
}

func (m *mockHandler) CleanupTask(ctx context.Context, taskID string) (*ActionResponse, error) {
	m.lastTaskID = taskID
	return m.actionResp, m.err
}

func (m *mockHandler) Shutdown(ctx context.Context, req ShutdownRequest) (*ShutdownResponse, error) {
	m.lastShutdown = req
	return m.shutdownResp, m.err
}

func TestServerClientRoundTrip(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "run", "deardev.sock")
	now := time.Now().UTC().Truncate(time.Second)

	h := &mockHandler{
		statusResp: &StatusResponse{
			ActiveTasks: []*store.Task{
				{ID: "CarbonC-deardev-1", Repo: "CarbonC/deardev", IssueNumber: 1, Status: store.StatusRunning, CreatedAt: now, UpdatedAt: now},
			},
			WaitingTasks: []*store.Task{
				{ID: "waiting", Status: store.StatusWaiting},
			},
			RecentTasks: []*store.Task{
				{ID: "CarbonC-deardev-2", Repo: "CarbonC/deardev", IssueNumber: 2, Status: store.StatusIdle, CreatedAt: now, UpdatedAt: now},
			},
			ShutdownWhenIdle:     true,
			ShutdownPending:      true,
			ShutdownRemainingSec: 45,
			ActivitySummary:      "1 running",
		},
		detailResp: &TaskDetailResponse{
			Task:      &store.Task{ID: "CarbonC-deardev-1", Repo: "CarbonC/deardev", IssueNumber: 1, Status: store.StatusRunning, CreatedAt: now, UpdatedAt: now},
			LatestRun: &store.Run{ID: 7, TaskID: "CarbonC-deardev-1", Kind: "initial", Agent: "agy", Status: store.StatusRunning, StartedAt: now},
		},
		logsResp: &LogsResponse{
			TaskID:  "CarbonC-deardev-1",
			LogPath: "/tmp/run.log",
			Lines:   []string{"line1", "line2"},
		},
		actionResp: &ActionResponse{
			OK:      true,
			TaskID:  "CarbonC-deardev-1",
			Message: "done",
		},
		shutdownResp: &ShutdownResponse{
			Accepted:      true,
			ArmedWhenIdle: true,
			Busy:          true,
			Reasons:       []string{"task running"},
			Message:       "armed",
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewServer(sock, h)
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		if err := srv.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	fi, err := os.Stat(sock)
	if err != nil {
		t.Fatalf("Stat socket: %v", err)
	}
	if perm := fi.Mode().Perm(); perm != 0o600 {
		t.Fatalf("socket perms = %o, want 0600", perm)
	}

	cli := NewClient(sock)

	// Status
	st, err := cli.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if len(st.ActiveTasks) != 1 || len(st.WaitingTasks) != 1 || st.WaitingTasks[0].Status != store.StatusWaiting || st.ShutdownRemainingSec != 45 || !st.ShutdownWhenIdle {
		t.Fatalf("unexpected StatusResponse: %+v", st)
	}

	// TaskDetail
	det, err := cli.TaskDetail(ctx, "CarbonC-deardev-1")
	if err != nil {
		t.Fatalf("TaskDetail: %v", err)
	}
	if h.lastTaskID != "CarbonC-deardev-1" || det.LatestRun == nil || det.LatestRun.ID != 7 {
		t.Fatalf("unexpected TaskDetailResponse: %+v", det)
	}

	// TaskLogs
	logs, err := cli.TaskLogs(ctx, "CarbonC-deardev-1", 50)
	if err != nil {
		t.Fatalf("TaskLogs: %v", err)
	}
	if h.lastLines != 50 || !reflect.DeepEqual(logs.Lines, []string{"line1", "line2"}) {
		t.Fatalf("unexpected LogsResponse: %+v", logs)
	}

	// RunTask
	runReq := RunTaskRequest{Repo: "CarbonC/deardev", IssueNumber: 42, Note: "Keep changes small\n    Keep indentation", Agent: "codex", Model: "o3", AutoShutdown: true}
	act, err := cli.RunTask(ctx, runReq)
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if !act.OK || h.lastRunReq != runReq {
		t.Fatalf("unexpected RunTask result: act=%+v req=%+v", act, h.lastRunReq)
	}

	newReq := NewTaskRequest{Repo: "CarbonC/deardev", Goal: "Document setup", Agent: "codex", Model: "o3", AutoShutdown: true}
	if resp, err := cli.NewTask(ctx, newReq); err != nil || !resp.OK || h.lastNewReq != newReq {
		t.Fatalf("NewTask: resp=%+v req=%+v err=%v", resp, h.lastNewReq, err)
	}

	// FreshTask
	rwReq := FreshRequest{Agent: "agy", Model: "sonnet", Note: "fix tests"}
	if _, err := cli.FreshTask(ctx, "CarbonC-deardev-1", rwReq); err != nil {
		t.Fatalf("FreshTask: %v", err)
	}
	if h.lastFreshReq != rwReq || h.lastTaskID != "CarbonC-deardev-1" {
		t.Fatalf("unexpected FreshRequest: %+v", h.lastFreshReq)
	}

	// AppendTask
	if _, err := cli.AppendTask(ctx, "CarbonC-deardev-1", SupplementRequest{Content: "also update docs"}); err != nil {
		t.Fatalf("AppendTask: %v", err)
	}
	if h.lastContent != "also update docs" {
		t.Fatalf("unexpected AppendTask content: %q", h.lastContent)
	}

	// SteerTask
	if _, err := cli.SteerTask(ctx, "CarbonC-deardev-1", "focus on unit tests"); err != nil {
		t.Fatalf("SteerTask: %v", err)
	}
	if h.lastContent != "focus on unit tests" {
		t.Fatalf("unexpected SteerTask content: %q", h.lastContent)
	}

	// StopTask
	if _, err := cli.StopTask(ctx, "CarbonC-deardev-1"); err != nil {
		t.Fatalf("StopTask: %v", err)
	}

	if response, err := cli.GC(ctx, true); err != nil || !response.DryRun {
		t.Fatalf("GC dry run = %+v, %v", response, err)
	}

	// CleanupTask
	if _, err := cli.CleanupTask(ctx, "CarbonC-deardev-1"); err != nil {
		t.Fatalf("CleanupTask: %v", err)
	}

	// Shutdown
	sdReq := ShutdownRequest{WhenIdle: true, DryRun: true, FromTask: "CarbonC-deardev-1", TaskToken: "task-token", CallerPID: 1234, Source: "agent"}
	sdResp, err := cli.Shutdown(ctx, sdReq)
	if err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if !sdResp.Accepted || h.lastShutdown != sdReq {
		t.Fatalf("unexpected Shutdown: resp=%+v req=%+v", sdResp, h.lastShutdown)
	}

	// Close removes socket.
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(sock); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected socket to be removed after Close, got err=%v", err)
	}
}

func TestServerErrorMapping(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "deardev.sock")
	h := &mockHandler{err: sql.ErrNoRows}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewServer(sock, h)
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close()

	cli := NewClient(sock)
	if _, err := cli.TaskDetail(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	h.err = ErrBadRequest
	if _, err := cli.RunTask(ctx, RunTaskRequest{}); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest, got %v", err)
	}
}

func TestStaleAndActiveSocketHandling(t *testing.T) {
	dir := t.TempDir()
	sock := filepath.Join(dir, "deardev.sock")

	// Create a stale socket by listening and closing with SetUnlinkOnClose(false).
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv1 := NewServer(sock, &mockHandler{statusResp: &StatusResponse{ActivitySummary: "ok"}})
	if err := srv1.Start(ctx); err != nil {
		t.Fatalf("Start over stale socket failed: %v", err)
	}
	defer srv1.Close()

	// Starting a second server on the active socket must fail without disrupting srv1.
	srv2 := NewServer(sock, &mockHandler{})
	if err := srv2.Start(ctx); err == nil {
		_ = srv2.Close()
		t.Fatal("expected error starting second server on active socket")
	}

	cli := NewClient(sock)
	st, err := cli.Status(ctx)
	if err != nil || st.ActivitySummary != "ok" {
		t.Fatalf("srv1 broken after rejected srv2: (%+v, %v)", st, err)
	}

	// Refuse to overwrite a non-socket regular file.
	regFile := filepath.Join(dir, "not-a-socket")
	if err := os.WriteFile(regFile, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	srv3 := NewServer(regFile, &mockHandler{})
	if err := srv3.Start(ctx); err == nil {
		_ = srv3.Close()
		t.Fatal("expected error when socketPath is a regular file")
	}
}

func (m *mockHandler) GC(ctx context.Context, dryRun bool) (*GCResponse, error) {
	return &GCResponse{DryRun: dryRun}, nil
}

type toolCall struct {
	path    string
	auth    ToolAuth
	request any
}

func (m *mockHandler) recordTool(path string, auth ToolAuth, req any) error {
	m.toolCalls <- toolCall{path: path, auth: auth, request: req}
	if auth.TaskID != "task-42" || auth.TaskToken != "task-token" {
		return fmt.Errorf("invalid task credentials: %w", ErrUnauthorized)
	}
	return nil
}

func (m *mockHandler) ToolMXSend(_ context.Context, auth ToolAuth, req ToolMXMessageRequest) (*ActionResponse, error) {
	return &ActionResponse{OK: true, Message: "sent"}, m.recordTool("mx/send", auth, req)
}

func (m *mockHandler) ToolMXAsk(_ context.Context, auth ToolAuth, req ToolMXMessageRequest) (*ActionResponse, error) {
	return &ActionResponse{OK: true, Message: "asked"}, m.recordTool("mx/ask", auth, req)
}

func (m *mockHandler) ToolMXDone(_ context.Context, auth ToolAuth, req ToolMXMessageRequest) (*ActionResponse, error) {
	return &ActionResponse{OK: true, Message: "done"}, m.recordTool("mx/done", auth, req)
}

func (m *mockHandler) ToolFJExec(_ context.Context, auth ToolAuth, req ToolFJExecRequest) (*ToolFJExecResponse, error) {
	return &ToolFJExecResponse{Stdout: "data", Stderr: "diagnostic", ExitCode: 7}, m.recordTool("fj/exec", auth, req)
}

func (m *mockHandler) ToolFJAPI(_ context.Context, auth ToolAuth, req ToolFJAPIRequest) (*ToolFJAPIResponse, error) {
	return &ToolFJAPIResponse{StatusCode: 422, Body: `{"message":"invalid"}`}, m.recordTool("fj/api", auth, req)
}

func (m *mockHandler) ToolFJDownload(_ context.Context, auth ToolAuth, req ToolFJDownloadRequest) (*ToolFJDownloadResponse, error) {
	return &ToolFJDownloadResponse{Path: "notes.txt", SizeBytes: 2048}, m.recordTool("fj/download", auth, req)
}

func (m *mockHandler) ToolDocPull(_ context.Context, auth ToolAuth, req ToolDocPullRequest) (*ToolDocPullResponse, error) {
	return &ToolDocPullResponse{Path: "docs/notes.md"}, m.recordTool("doc/pull", auth, req)
}

func TestToolGatewayRoundTrip(t *testing.T) {
	h := &mockHandler{toolCalls: make(chan toolCall, 1)}
	sock := filepath.Join(t.TempDir(), "deardev.sock")
	srv := NewServer(sock, h)
	ctx := context.Background()
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	c := NewClient(sock)
	auth := ToolAuth{TaskID: "task-42", TaskToken: "task-token"}
	assertToolRoundTrip(t, ctx, h, "mx/send", auth, c.ToolMXSend,
		ToolMXMessageRequest{Message: "**sent**"}, &ActionResponse{OK: true, Message: "sent"})
	assertToolRoundTrip(t, ctx, h, "mx/ask", auth, c.ToolMXAsk,
		ToolMXMessageRequest{Question: "Which branch?", Options: []string{"main", "release"}}, &ActionResponse{OK: true, Message: "asked"})
	assertToolRoundTrip(t, ctx, h, "mx/done", auth, c.ToolMXDone,
		ToolMXMessageRequest{Summary: "Fixed tests"}, &ActionResponse{OK: true, Message: "done"})
	assertToolRoundTrip(t, ctx, h, "fj/exec", auth, c.ToolFJExec,
		ToolFJExecRequest{Args: []string{"-H", "forge.example", "pr", "view", "42"}}, &ToolFJExecResponse{Stdout: "data", Stderr: "diagnostic", ExitCode: 7})
	assertToolRoundTrip(t, ctx, h, "fj/api", auth, c.ToolFJAPI,
		ToolFJAPIRequest{Method: "POST", Path: "/api/v1/repos/o/r/issues", Body: `{"title":"a"}`}, &ToolFJAPIResponse{StatusCode: 422, Body: `{"message":"invalid"}`})
	assertToolRoundTrip(t, ctx, h, "fj/download", auth, c.ToolFJDownload,
		ToolFJDownloadRequest{URL: "https://forge.example/attachments/abc", OutputPath: "notes.txt"}, &ToolFJDownloadResponse{Path: "notes.txt", SizeBytes: 2048})
	assertToolRoundTrip(t, ctx, h, "doc/pull", auth, c.ToolDocPull,
		ToolDocPullRequest{Ref: "gdrive:notes", OutputPath: "docs/notes.md"}, &ToolDocPullResponse{Path: "docs/notes.md"})
}

func assertToolRoundTrip[Request, Response any](t *testing.T, ctx context.Context, h *mockHandler, path string, auth ToolAuth,
	call func(context.Context, ToolAuth, Request) (*Response, error), req Request, want *Response,
) {
	t.Helper()
	t.Run(path, func(t *testing.T) {
		for _, credentials := range []ToolAuth{auth, {TaskID: auth.TaskID, TaskToken: "invalid"}, {}} {
			got, err := call(ctx, credentials, req)
			if credentials == auth {
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("tool response = %+v, %v, want %+v", got, err, want)
				}
			} else if !errors.Is(err, ErrUnauthorized) {
				t.Fatalf("tool error = %v, want ErrUnauthorized", err)
			}
			select {
			case received := <-h.toolCalls:
				if received.path != path || received.auth != credentials || !reflect.DeepEqual(received.request, req) {
					t.Fatalf("handler call = %+v, want %s %+v %+v", received, path, credentials, req)
				}
			default:
				t.Fatal("handler did not receive tool request")
			}
		}
	})
}

func TestToolGatewayHTTPContract(t *testing.T) {
	h := &mockHandler{toolCalls: make(chan toolCall, 1)}
	routes := NewServer("", h).routes()
	req := httptest.NewRequest(http.MethodPost, "/tool/mx/ask", strings.NewReader(`{"question":"Which branch?","options":["main","release"]}`))
	req.Header.Set("X-Deardev-Task-Id", "task-42")
	req.Header.Set("X-Deardev-Task-Token", "task-token")
	w := httptest.NewRecorder()
	routes.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("ask status = %d, body = %s", w.Code, w.Body)
	}
	got := <-h.toolCalls
	if !reflect.DeepEqual(got.request, ToolMXMessageRequest{Question: "Which branch?", Options: []string{"main", "release"}}) {
		t.Fatalf("ask request = %+v", got.request)
	}

	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{http.MethodPost, "/tool/mx/ask", `{`, http.StatusBadRequest},
		{http.MethodGet, "/tool/mx/ask", "", http.StatusMethodNotAllowed},
		{http.MethodPost, "/tasks/id/rework", `{}`, http.StatusNotFound},
	} {
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if w.Code != tc.status {
			t.Errorf("%s %s = %d, want %d", tc.method, tc.path, w.Code, tc.status)
		}
	}
}
