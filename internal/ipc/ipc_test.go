package ipc

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

type mockHandler struct {
	ConfigHandler
	statusResp    *StatusResponse
	detailResp    *TaskDetailResponse
	logsResp      *LogsResponse
	actionResp    *ActionResponse
	shutdownResp  *ShutdownResponse
	err           error
	lastTaskID    string
	lastLines     int
	lastRunReq    RunTaskRequest
	lastReworkReq ReworkRequest
	lastContent   string
	lastShutdown  ShutdownRequest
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

func (m *mockHandler) ReworkTask(ctx context.Context, taskID string, req ReworkRequest) (*ActionResponse, error) {
	m.lastTaskID = taskID
	m.lastReworkReq = req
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
			RecentTasks: []*store.Task{
				{ID: "CarbonC-deardev-2", Repo: "CarbonC/deardev", IssueNumber: 2, Status: store.StatusReview, CreatedAt: now, UpdatedAt: now},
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
	if len(st.ActiveTasks) != 1 || st.ShutdownRemainingSec != 45 || !st.ShutdownWhenIdle {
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
	runReq := RunTaskRequest{Repo: "CarbonC/deardev", IssueNumber: 42, CommentID: 99, Note: "Keep changes small\n    Keep indentation", Agent: "codex", Model: "o3", AllComments: true, AutoShutdown: true}
	act, err := cli.RunTask(ctx, runReq)
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if !act.OK || h.lastRunReq != runReq {
		t.Fatalf("unexpected RunTask result: act=%+v req=%+v", act, h.lastRunReq)
	}

	// ReworkTask
	rwReq := ReworkRequest{Fresh: true, Agent: "agy", Model: "sonnet", Note: "fix tests"}
	if _, err := cli.ReworkTask(ctx, "CarbonC-deardev-1", rwReq); err != nil {
		t.Fatalf("ReworkTask: %v", err)
	}
	if h.lastReworkReq != rwReq {
		t.Fatalf("unexpected ReworkRequest: %+v", h.lastReworkReq)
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
	sdReq := ShutdownRequest{WhenIdle: true, DryRun: true, FromTask: "CarbonC-deardev-1", CallerPID: 1234, Source: "agent"}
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
