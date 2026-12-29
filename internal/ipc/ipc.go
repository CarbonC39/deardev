package ipc

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

// ErrNotFound is returned when a requested task or run does not exist.
var ErrNotFound = errors.New("not found")

// ErrBadRequest is returned when an IPC request is invalid.
var ErrBadRequest = errors.New("bad request")

// ErrUnauthorized is returned when task credentials are missing or invalid.
var ErrUnauthorized = errors.New("unauthorized")

// StatusResponse summarizes daemon state, tasks, and power status.
type StatusResponse struct {
	Connections          []*MXConnectionSummary `json:"connections"`
	ActiveTasks          []*store.Task          `json:"active_tasks"`
	WaitingTasks         []*store.Task          `json:"waiting_tasks"`
	RecentTasks          []*store.Task          `json:"recent_tasks"`
	ShutdownWhenIdle     bool                   `json:"shutdown_when_idle"`
	ShutdownPending      bool                   `json:"shutdown_pending"`
	ShutdownRemainingSec int                    `json:"shutdown_remaining_sec"`
	ActivitySummary      string                 `json:"activity_summary"`
}

// TaskDetailResponse returns a task and its latest run.
type TaskDetailResponse struct {
	Task      *store.Task `json:"task"`
	LatestRun *store.Run  `json:"latest_run,omitempty"`
}

// LogsResponse returns recent log lines for a task.
type LogsResponse struct {
	TaskID  string   `json:"task_id"`
	LogPath string   `json:"log_path"`
	Lines   []string `json:"lines"`
}

// RunTaskRequest requests starting or queuing a task for an issue.
type RunTaskRequest struct {
	Note         string `json:"note,omitempty"`
	Repo         string `json:"repo"`
	IssueNumber  int    `json:"issue_number"`
	Agent        string `json:"agent,omitempty"`
	Model        string `json:"model,omitempty"`
	AutoShutdown bool   `json:"auto_shutdown,omitempty"`
}

// NewTaskRequest starts or queues a freeform task in a managed repository.
type NewTaskRequest struct {
	Repo         string `json:"repo"`
	Goal         string `json:"goal"`
	Agent        string `json:"agent,omitempty"`
	Model        string `json:"model,omitempty"`
	AutoShutdown bool   `json:"auto_shutdown,omitempty"`
}

// FreshRequest starts a fresh agent session in the existing task worktree.
type FreshRequest struct {
	Agent string `json:"agent,omitempty"`
	Model string `json:"model,omitempty"`
	Note  string `json:"note,omitempty"`
}

// SupplementRequest supplies append or steer instructions for a task.
type SupplementRequest struct {
	Content   string `json:"content"`
	AfterTurn bool   `json:"after_turn,omitempty"`
}

// ShutdownRequest requests immediate, delayed-idle, after-task, or cancelled shutdown.
type ShutdownRequest struct {
	WhenIdle        bool   `json:"when_idle,omitempty"`
	Cancel          bool   `json:"cancel,omitempty"`
	DryRun          bool   `json:"dry_run,omitempty"`
	Force           bool   `json:"force,omitempty"`
	FromTask        string `json:"from_task,omitempty"`
	FromConnection  string `json:"from_connection,omitempty"`
	TaskToken       string `json:"task_token,omitempty"`
	ConnectionToken string `json:"connection_token,omitempty"`
	AfterTask       string `json:"after_task,omitempty"`
	AfterConnection string `json:"after_connection,omitempty"`
	CallerPID       int    `json:"caller_pid,omitempty"`
	Source          string `json:"source,omitempty"`
}

// ShutdownResponse describes how the daemon handled a shutdown request.
type ShutdownResponse struct {
	Accepted      bool     `json:"accepted"`
	ArmedWhenIdle bool     `json:"armed_when_idle"`
	Busy          bool     `json:"busy"`
	Reasons       []string `json:"reasons,omitempty"`
	Message       string   `json:"message"`
}

// ActionResponse is the common response for mutating task operations.
type ActionResponse struct {
	OK       bool   `json:"ok"`
	TaskID   string `json:"task_id,omitempty"`
	Message  string `json:"message,omitempty"`
	Delivery string `json:"delivery,omitempty"`
}

// Handler defines the daemon control operations exposed over the IPC socket.
type Handler interface {
	GC(ctx context.Context, dryRun bool) (*GCResponse, error)
	Status(ctx context.Context) (*StatusResponse, error)
	TaskDetail(ctx context.Context, taskID string) (*TaskDetailResponse, error)
	TaskLogs(ctx context.Context, taskID string, lines int) (*LogsResponse, error)
	RunTask(ctx context.Context, req RunTaskRequest) (*ActionResponse, error)
	NewTask(ctx context.Context, req NewTaskRequest) (*ActionResponse, error)
	FreshTask(ctx context.Context, taskID string, req FreshRequest) (*ActionResponse, error)
	AppendTask(ctx context.Context, taskID string, req SupplementRequest) (*ActionResponse, error)
	SteerTask(ctx context.Context, taskID string, content string) (*ActionResponse, error)
	StopTask(ctx context.Context, taskID string) (*ActionResponse, error)
	CleanupTask(ctx context.Context, taskID string) (*ActionResponse, error)
	Shutdown(ctx context.Context, req ShutdownRequest) (*ShutdownResponse, error)
	ToolMXSend(ctx context.Context, auth ToolAuth, req ToolMXMessageRequest) (*ActionResponse, error)
	ToolMXAsk(ctx context.Context, auth ToolAuth, req ToolMXMessageRequest) (*ActionResponse, error)
	ToolMXDone(ctx context.Context, auth ToolAuth, req ToolMXMessageRequest) (*ActionResponse, error)
	ToolFJExec(ctx context.Context, auth ToolAuth, req ToolFJExecRequest) (*ToolFJExecResponse, error)
	ToolFJAPI(ctx context.Context, auth ToolAuth, req ToolFJAPIRequest) (*ToolFJAPIResponse, error)
	ToolFJDownload(ctx context.Context, auth ToolAuth, req ToolFJDownloadRequest) (*ToolFJDownloadResponse, error)
	ToolDocPull(ctx context.Context, auth ToolAuth, req ToolDocPullRequest) (*ToolDocPullResponse, error)
}

type errorResponse struct {
	Error string `json:"error"`
}

// Server serves the Handler API over a Unix domain socket using HTTP+JSON.
type Server struct {
	socketPath string
	handler    Handler

	mu         sync.Mutex
	ln         net.Listener
	httpServer *http.Server
	started    bool
	closed     bool
	stopCh     chan struct{}
	serveDone  chan struct{}
	closeDone  chan struct{}
}

// NewServer constructs a new IPC Server bound to socketPath.
func NewServer(socketPath string, h Handler) *Server {
	return &Server{
		socketPath: socketPath,
		handler:    h,
	}
}

// Start prepares the Unix domain socket (removing a stale socket if safe),
// enforces 0600 permissions, and starts serving requests asynchronously.
// Serving stops when ctx is cancelled or Close is called.
func (s *Server) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return errors.New("ipc server already started")
	}
	if s.handler == nil {
		s.mu.Unlock()
		return errors.New("ipc handler must not be nil")
	}
	if strings.TrimSpace(s.socketPath) == "" {
		s.mu.Unlock()
		return errors.New("ipc socket path must not be empty")
	}

	if err := prepareSocketPath(s.socketPath); err != nil {
		s.mu.Unlock()
		return err
	}

	ln, err := net.Listen("unix", s.socketPath)
	if err != nil {
		s.mu.Unlock()
		return fmt.Errorf("listen unix %s: %w", s.socketPath, err)
	}
	if err := os.Chmod(s.socketPath, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(s.socketPath)
		s.mu.Unlock()
		return fmt.Errorf("chmod unix socket %s: %w", s.socketPath, err)
	}

	s.ln = ln
	s.started = true
	s.closed = false
	s.stopCh = make(chan struct{})
	s.serveDone = make(chan struct{})
	s.closeDone = make(chan struct{})
	s.httpServer = &http.Server{
		Handler:           s.routes(),
		ReadHeaderTimeout: 10 * time.Second,
		ConnContext:       withPeerCredentials,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}

	srv := s.httpServer
	stopCh := s.stopCh
	serveDone := s.serveDone
	s.mu.Unlock()

	go func() {
		defer close(serveDone)
		err := srv.Serve(ln)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			// Run Close on a separate goroutine to avoid self-deadlocking on <-serveDone.
			go func() { _ = s.Close() }()
		}
	}()

	go func() {
		select {
		case <-ctx.Done():
			_ = s.Close()
		case <-stopCh:
		}
	}()

	return nil
}

// Close gracefully shuts down the IPC server and removes the Unix socket file.
func (s *Server) Close() error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	done := s.closeDone
	if s.closed {
		s.mu.Unlock()
		<-done
		return nil
	}
	defer close(done)
	s.closed = true
	close(s.stopCh)
	srv := s.httpServer
	ln := s.ln
	serveDone := s.serveDone
	sock := s.socketPath
	s.mu.Unlock()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := srv.Shutdown(shutdownCtx)
	if err != nil {
		_ = srv.Close()
	}
	if ln != nil {
		_ = ln.Close()
	}
	if serveDone != nil {
		<-serveDone
	}
	if removeErr := os.Remove(sock); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) && err == nil {
		err = fmt.Errorf("remove socket %s: %w", sock, removeErr)
	}
	return err
}

func prepareSocketPath(socketPath string) error {
	dir := filepath.Dir(socketPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create socket dir %s: %w", dir, err)
	}

	fi, err := os.Lstat(socketPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stat socket %s: %w", socketPath, err)
	}

	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("socket path %s already exists and is not a unix socket", socketPath)
	}

	conn, dialErr := net.DialTimeout("unix", socketPath, 200*time.Millisecond)
	if dialErr == nil {
		_ = conn.Close()
		return fmt.Errorf("socket %s is already in use", socketPath)
	}

	if err := os.Remove(socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale socket %s: %w", socketPath, err)
	}
	return nil
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", s.handleStatus)
	mux.HandleFunc("GET /tasks/{id}", s.handleTaskDetail)
	mux.HandleFunc("GET /tasks/{id}/logs", s.handleTaskLogs)
	mux.HandleFunc("POST /tasks/run", s.handleRunTask)
	mux.HandleFunc("POST /tasks/new", s.handleNewTask)
	mux.HandleFunc("POST /tasks/{id}/fresh", s.handleFreshTask)
	mux.HandleFunc("POST /tasks/{id}/append", s.handleAppendTask)
	mux.HandleFunc("POST /tasks/{id}/steer", s.handleSteerTask)
	mux.HandleFunc("POST /tasks/{id}/stop", s.handleStopTask)
	mux.HandleFunc("POST /tasks/{id}/cleanup", s.handleCleanupTask)
	mux.HandleFunc("POST /gc", s.handleGC)
	mux.HandleFunc("POST /shutdown", s.handleShutdown)
	mux.HandleFunc("POST /mx", s.handleMX)
	mux.HandleFunc("POST /mx/watch", s.handleMXWatch)
	s.toolRoutes(mux)
	return mux
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	resp, err := s.handler.Status(r.Context())
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleTaskDetail(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	resp, err := s.handler.TaskDetail(r.Context(), id)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleTaskLogs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	lines := 0
	if q := strings.TrimSpace(r.URL.Query().Get("lines")); q != "" {
		n, err := strconv.Atoi(q)
		if err != nil || n < 0 {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: fmt.Sprintf("invalid lines parameter %q", q)})
			return
		}
		lines = n
	}
	resp, err := s.handler.TaskLogs(r.Context(), id, lines)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleRunTask(w http.ResponseWriter, r *http.Request) {
	var req RunTaskRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	resp, err := s.handler.RunTask(r.Context(), req)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleNewTask(w http.ResponseWriter, r *http.Request) {
	var req NewTaskRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	resp, err := s.handler.NewTask(r.Context(), req)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleFreshTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req FreshRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	resp, err := s.handler.FreshTask(r.Context(), id, req)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleAppendTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req SupplementRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	resp, err := s.handler.AppendTask(r.Context(), id, req)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleSteerTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req SupplementRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	resp, err := s.handler.SteerTask(r.Context(), id, req.Content)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleStopTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	resp, err := s.handler.StopTask(r.Context(), id)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleCleanupTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	resp, err := s.handler.CleanupTask(r.Context(), id)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleShutdown(w http.ResponseWriter, r *http.Request) {
	var req ShutdownRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	if req.FromConnection != "" && hasForbiddenMXHeaders(r) {
		writeHandlerError(w, ErrUnauthorized)
		return
	}
	resp, err := s.handler.Shutdown(r.Context(), req)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func decodeJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(io.LimitReader(r.Body, 4<<20))
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid json body: %w", err)
	}
	return nil
}

func decodeOptionalJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("read request body: %w", err)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("invalid json body: %w", err)
	}
	return nil
}

func writeHandlerError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, ErrNotFound), errors.Is(err, sql.ErrNoRows):
		status = http.StatusNotFound
	case errors.Is(err, ErrBadRequest):
		status = http.StatusBadRequest
	case errors.Is(err, ErrUnauthorized):
		status = http.StatusUnauthorized
	}
	writeJSON(w, status, errorResponse{Error: err.Error()})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// Client implements Handler by calling a running deardev IPC Server over a Unix socket.
type Client struct {
	socketPath string
	httpClient *http.Client
}

var _ Handler = (*Client)(nil)

// NewClient creates an IPC Client targeting socketPath.
func NewClient(socketPath string) *Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socketPath)
		},
	}
	return &Client{
		socketPath: socketPath,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   5 * time.Minute,
		},
	}
}

// IsDaemonUnavailable reports whether an IPC error indicates that no daemon
// is listening on the Unix socket (as opposed to an HTTP error or timeout).
func IsDaemonUnavailable(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, os.ErrNotExist) ||
		errors.Is(err, syscall.ENOENT) ||
		errors.Is(err, syscall.ECONNREFUSED)
}

func (c *Client) Status(ctx context.Context) (*StatusResponse, error) {
	var out StatusResponse
	if err := c.doJSON(ctx, http.MethodGet, "/status", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) TaskDetail(ctx context.Context, taskID string) (*TaskDetailResponse, error) {
	var out TaskDetailResponse
	if err := c.doJSON(ctx, http.MethodGet, "/tasks/"+url.PathEscape(taskID), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) TaskLogs(ctx context.Context, taskID string, lines int) (*LogsResponse, error) {
	path := fmt.Sprintf("/tasks/%s/logs?lines=%d", url.PathEscape(taskID), lines)
	var out LogsResponse
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) RunTask(ctx context.Context, req RunTaskRequest) (*ActionResponse, error) {
	var out ActionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/tasks/run", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) NewTask(ctx context.Context, req NewTaskRequest) (*ActionResponse, error) {
	var out ActionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/tasks/new", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) FreshTask(ctx context.Context, taskID string, req FreshRequest) (*ActionResponse, error) {
	var out ActionResponse
	path := fmt.Sprintf("/tasks/%s/fresh", url.PathEscape(taskID))
	if err := c.doJSON(ctx, http.MethodPost, path, req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) AppendTask(ctx context.Context, taskID string, req SupplementRequest) (*ActionResponse, error) {
	var out ActionResponse
	path := fmt.Sprintf("/tasks/%s/append", url.PathEscape(taskID))
	if err := c.doJSON(ctx, http.MethodPost, path, req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) SteerTask(ctx context.Context, taskID string, content string) (*ActionResponse, error) {
	var out ActionResponse
	path := fmt.Sprintf("/tasks/%s/steer", url.PathEscape(taskID))
	if err := c.doJSON(ctx, http.MethodPost, path, SupplementRequest{Content: content}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) StopTask(ctx context.Context, taskID string) (*ActionResponse, error) {
	var out ActionResponse
	path := fmt.Sprintf("/tasks/%s/stop", url.PathEscape(taskID))
	if err := c.doJSON(ctx, http.MethodPost, path, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) CleanupTask(ctx context.Context, taskID string) (*ActionResponse, error) {
	var out ActionResponse
	path := fmt.Sprintf("/tasks/%s/cleanup", url.PathEscape(taskID))
	if err := c.doJSON(ctx, http.MethodPost, path, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) Shutdown(ctx context.Context, req ShutdownRequest) (*ShutdownResponse, error) {
	var out ShutdownResponse
	if err := c.doJSON(ctx, http.MethodPost, "/shutdown", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, reqBody, respBody any) error {
	return c.doJSONWithAuth(ctx, method, path, reqBody, respBody, nil)
}

func (c *Client) doJSONWithAuth(ctx context.Context, method, path string, reqBody, respBody any, auth *ToolAuth) error {
	var bodyReader io.Reader
	if reqBody != nil {
		data, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("marshal request: %w", err)
		}
		bodyReader = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, "http://deardev"+path, bodyReader)
	if err != nil {
		return fmt.Errorf("build request %s %s: %w", method, path, err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	if auth != nil {
		req.Header.Set(taskIDHeader, auth.TaskID)
		req.Header.Set(taskTokenHeader, auth.TaskToken)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("ipc %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	limit := int64(16 << 20)
	if auth != nil {
		// JSON escaping can expand 8 MiB of raw API text to 48 MiB.
		limit = 50 << 20
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return fmt.Errorf("read response %s %s: %w", method, path, err)
	}

	if int64(len(raw)) > limit {
		return fmt.Errorf("response for %s %s exceeds %d bytes", method, path, limit)
	}

	if resp.StatusCode >= 400 {
		var errResp errorResponse
		msg := strings.TrimSpace(string(raw))
		if json.Unmarshal(raw, &errResp) == nil && errResp.Error != "" {
			msg = errResp.Error
		}
		if msg == "" {
			msg = resp.Status
		}
		switch resp.StatusCode {
		case http.StatusNotFound:
			return fmt.Errorf("%w: %s", ErrNotFound, msg)
		case http.StatusBadRequest:
			return fmt.Errorf("%w: %s", ErrBadRequest, msg)
		case http.StatusUnauthorized:
			return fmt.Errorf("%w: %s", ErrUnauthorized, msg)
		case http.StatusGatewayTimeout:
			if path == "/mx" {
				return fmt.Errorf("%w: %s", context.DeadlineExceeded, msg)
			}
			fallthrough
		default:
			return fmt.Errorf("ipc %s %s failed (%d): %s", method, path, resp.StatusCode, msg)
		}
	}

	if respBody != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, respBody); err != nil {
			return fmt.Errorf("decode response %s %s: %w", method, path, err)
		}
	}
	return nil
}

type GCRequest struct {
	DryRun bool `json:"dry_run"`
}

type GCResponse struct {
	DryRun         bool     `json:"dry_run"`
	Removed        []string `json:"removed"`
	ReclaimedBytes int64    `json:"reclaimed_bytes"`
	Message        string   `json:"message"`
}

func (s *Server) handleGC(w http.ResponseWriter, r *http.Request) {
	var req GCRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	resp, err := s.handler.GC(r.Context(), req.DryRun)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (c *Client) GC(ctx context.Context, dryRun bool) (*GCResponse, error) {
	var out GCResponse
	if err := c.doJSON(ctx, http.MethodPost, "/gc", GCRequest{DryRun: dryRun}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
