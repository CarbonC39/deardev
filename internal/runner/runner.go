package runner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
)

// RunRequest describes a single CLI agent execution or resume request.
type RunRequest struct {
	TaskID          string
	WorktreePath    string
	Prompt          string
	SessionID       string
	Model           string
	Effort          string
	LogPath         string
	LastMessagePath string
	// ExtraEnv supplies task-scoped KEY=value entries to the child process.
	ExtraEnv []string
	// OnSessionID is invoked as soon as the runner emits its root session ID.
	OnSessionID func(sessionID string)
}

// LiveInjector is an optional interface implemented by runners that can queue a
// message directly into an active session without interrupting it.
type LiveInjector interface {
	Inject(ctx context.Context, sessionID, worktreePath, message string) error
}

// RunResult summarizes the outcome of a completed runner invocation.
type RunResult struct {
	SessionID   string
	LastMessage string
	ExitCode    int
	Duration    time.Duration
	Stopped     bool
}

// Runner abstracts an external AI coding CLI adapter.
type Runner interface {
	Name() string
	Start(ctx context.Context, req RunRequest) (*RunningProcess, error)
	Resume(ctx context.Context, sessionID string, req RunRequest) (*RunningProcess, error)
}

// Registry stores named Runner implementations.
type Registry struct {
	mu      sync.RWMutex
	runners map[string]Runner
}

// NewRegistry builds a Registry populated with the provided runners.
func NewRegistry(runners ...Runner) *Registry {
	reg := &Registry{
		runners: make(map[string]Runner, len(runners)),
	}
	for _, r := range runners {
		if r == nil {
			continue
		}
		key := normalizeRunnerName(r.Name())
		if key == "" {
			continue
		}
		reg.runners[key] = r
	}
	return reg
}

// Get returns the Runner registered under name.
func (r *Registry) Get(name string) (Runner, error) {
	if r == nil {
		return nil, fmt.Errorf("runner registry is nil")
	}
	key := normalizeRunnerName(name)
	r.mu.RLock()
	defer r.mu.RUnlock()
	runner, ok := r.runners[key]
	if !ok {
		return nil, fmt.Errorf("runner not found: %q", name)
	}
	return runner, nil
}

// Names returns all registered runner names sorted alphabetically.
func (r *Registry) Names() []string {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.runners))
	for _, runner := range r.runners {
		names = append(names, runner.Name())
	}
	sort.Strings(names)
	return names
}

func normalizeRunnerName(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}

// RunningProcess tracks an active subprocess and its process group.
type RunningProcess struct {
	pid     int
	cmd     *exec.Cmd
	doneCh  chan struct{}
	stopMu  sync.Mutex
	stopped atomic.Bool

	sessionMu sync.RWMutex
	sessionID string
	sessionCh chan struct{}
	sessOnce  sync.Once

	result  *RunResult
	waitErr error
}

// SessionID returns the currently known session ID for this running process.
func (p *RunningProcess) SessionID() string {
	if p == nil {
		return ""
	}
	p.sessionMu.RLock()
	defer p.sessionMu.RUnlock()
	return p.sessionID
}

// WaitSessionID waits up to timeout for a non-empty session ID to be captured (or process exit).
func (p *RunningProcess) WaitSessionID(timeout time.Duration) string {
	if p == nil {
		return ""
	}
	if sid := p.SessionID(); sid != "" {
		return sid
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-p.sessionCh:
		return p.SessionID()
	case <-p.doneCh:
		return p.SessionID()
	case <-timer.C:
		return p.SessionID()
	}
}

func (p *RunningProcess) setSessionID(sid string) {
	if p == nil || sid == "" {
		return
	}
	p.sessionMu.Lock()
	if p.sessionID == "" {
		p.sessionID = sid
	}
	p.sessionMu.Unlock()
	p.sessOnce.Do(func() {
		close(p.sessionCh)
	})
}

// PID returns the OS process ID (also the process group ID) of the running process.
func (p *RunningProcess) PID() int {
	if p == nil {
		return 0
	}
	return p.pid
}

// Stop gracefully stops the process group: SIGINT -> wait grace -> SIGTERM -> wait 5s -> SIGKILL.
// Calling Stop after the process has already exited is a no-op.
func (p *RunningProcess) Stop(grace time.Duration) error {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return nil
	}

	p.stopMu.Lock()
	defer p.stopMu.Unlock()

	select {
	case <-p.doneCh:
		return nil
	default:
	}

	p.stopped.Store(true)

	pgid := p.pid
	if actualPGID, err := syscall.Getpgid(p.pid); err == nil && actualPGID > 0 {
		pgid = actualPGID
	}

	var signalErrors error
	for _, step := range []struct {
		signal  syscall.Signal
		timeout time.Duration
	}{
		{syscall.SIGINT, grace}, {syscall.SIGTERM, 5 * time.Second}, {syscall.SIGKILL, 5 * time.Second},
	} {
		timeout := step.timeout
		if err := signalPGID(pgid, step.signal); err != nil {
			signalErrors = errors.Join(signalErrors, err)
			timeout = 250 * time.Millisecond
		}
		if waitDone(p.doneCh, timeout) {
			return nil
		}
	}
	return errors.Join(signalErrors, fmt.Errorf("process group %d did not stop", pgid))
}

// Wait blocks until the subprocess and its log/stream readers finish, then returns the RunResult.
func (p *RunningProcess) Wait() (*RunResult, error) {
	if p == nil {
		return nil, fmt.Errorf("running process is nil")
	}
	<-p.doneCh
	return p.result, p.waitErr
}

func signalPGID(pgid int, sig syscall.Signal) error {
	if pgid <= 0 {
		return nil
	}
	err := syscall.Kill(-pgid, sig)
	if err == nil || errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return fmt.Errorf("send %v to process group %d: %w", sig, pgid, err)
}

func waitDone(done <-chan struct{}, timeout time.Duration) bool {
	if timeout <= 0 {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

type resultFinalizer func(res *RunResult) error

func startProcess(
	ctx context.Context,
	bin string,
	args []string,
	req RunRequest,
	stdinData string,
	hasStdin bool,
	parser *jsonStreamParser,
	finalizer resultFinalizer,
) (*RunningProcess, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("context already canceled: %w", err)
	}
	if strings.TrimSpace(bin) == "" {
		return nil, fmt.Errorf("runner binary is required")
	}

	cmd := exec.Command(bin, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if req.WorktreePath != "" {
		cmd.Dir = req.WorktreePath
	}

	env := cmd.Environ()
	if req.TaskID != "" {
		env = append(env, "DEARDEV_TASK_ID="+req.TaskID)
	}
	if len(req.ExtraEnv) > 0 {
		env = append(env, req.ExtraEnv...)
	}
	cmd.Env = childProcessEnv(ctx, env)

	if hasStdin {
		cmd.Stdin = strings.NewReader(stdinData)
	}

	var logFile *os.File
	if req.LogPath != "" {
		if err := os.MkdirAll(filepath.Dir(req.LogPath), 0o700); err != nil {
			return nil, fmt.Errorf("create log directory for %q: %w", req.LogPath, err)
		}
		f, err := os.OpenFile(req.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return nil, fmt.Errorf("open log file %q: %w", req.LogPath, err)
		}
		logFile = f
	}

	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		if logFile != nil {
			_ = logFile.Close()
		}
		return nil, fmt.Errorf("create stdout pipe: %w", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		if logFile != nil {
			_ = logFile.Close()
		}
		return nil, fmt.Errorf("create stderr pipe: %w", err)
	}
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW

	startTime := time.Now()
	if err := cmd.Start(); err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		_ = stderrR.Close()
		_ = stderrW.Close()
		if logFile != nil {
			_ = logFile.Close()
		}
		return nil, fmt.Errorf("start %q: %w", bin, err)
	}
	// Close write ends in the parent so readers get EOF when all children exit.
	_ = stdoutW.Close()
	_ = stderrW.Close()

	rp := &RunningProcess{
		pid:       cmd.Process.Pid,
		cmd:       cmd,
		doneCh:    make(chan struct{}),
		sessionCh: make(chan struct{}),
	}
	if req.SessionID != "" {
		rp.setSessionID(req.SessionID)
	}
	if parser != nil {
		parser.onSessionID = func(sid string) {
			rp.setSessionID(sid)
			if req.OnSessionID != nil {
				req.OnSessionID(sid)
			}
		}
	}

	var (
		logMu     sync.Mutex
		readersWg sync.WaitGroup
		ioErrMu   sync.Mutex
		firstIO   error
	)
	recordIOErr := func(err error) {
		if err == nil {
			return
		}
		ioErrMu.Lock()
		if firstIO == nil {
			firstIO = err
		}
		ioErrMu.Unlock()
	}

	readStream := func(r *os.File, parse bool) {
		defer readersWg.Done()
		br := bufio.NewReader(r)
		for {
			line, readErr := br.ReadBytes('\n')
			if len(line) > 0 {
				if logFile != nil {
					logMu.Lock()
					_, werr := logFile.Write(line)
					logMu.Unlock()
					if werr != nil {
						recordIOErr(fmt.Errorf("write log %q: %w", req.LogPath, werr))
					}
				}
				if parse && parser != nil {
					trimmed := strings.TrimRight(string(line), "\r\n")
					parser.parseLine(trimmed)
				}
			}
			if readErr != nil {
				if !errors.Is(readErr, io.EOF) && !errors.Is(readErr, os.ErrClosed) {
					recordIOErr(fmt.Errorf("read process stream: %w", readErr))
				}
				return
			}
		}
	}

	readersWg.Add(2)
	go readStream(stdoutR, true)
	go readStream(stderrR, false)

	go func() {
		defer close(rp.doneCh)

		waitErr := cmd.Wait()
		duration := time.Since(startTime)

		// Drain readers cleanly; if a detached grandchild escaped PGID and kept pipes open,
		// close the read ends after a short grace period so we never deadlock.
		readersDone := make(chan struct{})
		go func() {
			readersWg.Wait()
			close(readersDone)
		}()
		select {
		case <-readersDone:
		case <-time.After(2 * time.Second):
			_ = stdoutR.Close()
			_ = stderrR.Close()
			<-readersDone
		}
		_ = stdoutR.Close()
		_ = stderrR.Close()

		if logFile != nil {
			if closeErr := logFile.Close(); closeErr != nil {
				recordIOErr(fmt.Errorf("close log %q: %w", req.LogPath, closeErr))
			}
		}

		exitCode := 0
		var finalWaitErr error
		if waitErr != nil {
			var exitErr *exec.ExitError
			if errors.As(waitErr, &exitErr) {
				exitCode = exitErr.ExitCode()
			} else {
				finalWaitErr = fmt.Errorf("wait %q: %w", bin, waitErr)
			}
		}
		if finalWaitErr == nil && firstIO != nil {
			finalWaitErr = firstIO
		}

		var sessID, lastMsg string
		if parser != nil {
			sessID, lastMsg = parser.result()
		}
		if sessID == "" {
			sessID = req.SessionID
		}

		res := &RunResult{
			SessionID:   sessID,
			LastMessage: lastMsg,
			ExitCode:    exitCode,
			Duration:    duration,
			Stopped:     rp.stopped.Load(),
		}

		if finalizer != nil {
			if err := finalizer(res); err != nil && finalWaitErr == nil {
				finalWaitErr = err
			}
		}

		rp.result = res
		rp.waitErr = finalWaitErr
	}()

	if ctx.Done() != nil {
		go func() {
			select {
			case <-ctx.Done():
				_ = rp.Stop(3 * time.Second)
			case <-rp.doneCh:
			}
		}()
	}

	return rp, nil
}

func childProcessEnv(ctx context.Context, env []string) []string {
	env = childenv.Filter(ctx, env)
	return append(env, "EDITOR=false", "VISUAL=false", "GIT_TERMINAL_PROMPT=0")
}

func writeLastMessageFile(path, content string) error {
	if path == "" || content == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create last message directory for %q: %w", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		return fmt.Errorf("write last message file %q: %w", path, err)
	}
	return nil
}

func ensureParentDir(path string) error {
	if path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create parent directory for %q: %w", path, err)
	}
	return nil
}

const maxArgvPromptBytes = 96 * 1024

func spillPrompt(req RunRequest, prefix string) (promptArg, spill string, err error) {
	if len(req.Prompt) <= maxArgvPromptBytes {
		return req.Prompt, "", nil
	}

	// Avoid Linux MAX_ARG_STRLEN (128 KiB). Use an absolute path because the
	// runner may start in a different working directory.
	dir := filepath.Dir(req.LogPath)
	if req.LogPath == "" {
		dir = os.TempDir()
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		return "", "", fmt.Errorf("resolve oversized prompt directory: %w", err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", "", fmt.Errorf("create oversized prompt directory: %w", err)
	}
	f, err := os.CreateTemp(dir, prefix+"-prompt-*.md")
	if err != nil {
		return "", "", fmt.Errorf("create oversized prompt file: %w", err)
	}
	_, writeErr := f.WriteString(req.Prompt)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		_ = os.Remove(f.Name())
		return "", "", fmt.Errorf("save oversized prompt file: %w", err)
	}
	return fmt.Sprintf("Read and follow the full task instructions in `%s`.", f.Name()), f.Name(), nil
}

type jsonStreamParser struct {
	mu           sync.Mutex
	sessionID    string
	onSessionID  func(string)
	finalText    string
	deltaBuf     strings.Builder
	lastWasDelta bool
	streamError  string
}

func newJSONStreamParser() *jsonStreamParser {
	return &jsonStreamParser{}
}

func (p *jsonStreamParser) parseLine(line string) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return
	}

	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return
	}

	p.mu.Lock()
	var notifySID string
	var notifyFn func(string)
	// Lock in the first root-level session ID so subagent/tool metadata cannot hijack it.
	if p.sessionID == "" {
		if sid := extractSessionID(obj); sid != "" {
			p.sessionID = sid
			notifySID = sid
			notifyFn = p.onSessionID
		}
	}

	if stringField(obj, "type") == "message_end" {
		msg, _ := obj["message"].(map[string]any)
		reason := stringField(msg, "stopReason")
		if stringField(msg, "role") == "assistant" && (reason == "error" || reason == "aborted") {
			p.streamError = firstNonEmpty(strings.TrimSpace(stringField(msg, "errorMessage")), reason)
		}
	}

	if isDelta, text := extractAssistantText(obj); text != "" {
		if isDelta {
			p.deltaBuf.WriteString(text)
			p.lastWasDelta = true
		} else {
			p.finalText = text
			p.deltaBuf.Reset()
			p.lastWasDelta = false
		}
	}
	p.mu.Unlock()

	if notifySID != "" && notifyFn != nil {
		notifyFn(notifySID)
	}
}

func (p *jsonStreamParser) result() (sessionID, lastMessage string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.lastWasDelta && p.deltaBuf.Len() > 0 {
		return p.sessionID, p.deltaBuf.String()
	}
	if p.finalText != "" {
		return p.sessionID, p.finalText
	}
	return p.sessionID, p.deltaBuf.String()
}

var sessionIDKeys = []string{
	"session_id",
	"sessionId",
	"sessionID",
	"conversation_id",
	"conversationId",
	"thread_id",
	"threadId",
}

var nestedSessionContainers = []string{
	"metadata",
	"data",
	"thread",
	"session",
	"part",
}

func extractSessionID(obj map[string]any) string {
	if stringField(obj, "type") == "session" {
		if id := strings.TrimSpace(stringField(obj, "id")); id != "" {
			return id
		}
	}
	for _, key := range sessionIDKeys {
		if s, ok := obj[key].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	for _, container := range nestedSessionContainers {
		if sub, ok := obj[container].(map[string]any); ok {
			for _, key := range sessionIDKeys {
				if s, ok := sub[key].(string); ok && strings.TrimSpace(s) != "" {
					return strings.TrimSpace(s)
				}
			}
		}
	}
	return ""
}

func extractAssistantText(obj map[string]any) (isDelta bool, text string) {
	typeStr := strings.ToLower(stringField(obj, "type"))
	roleStr := strings.ToLower(stringField(obj, "role"))

	if roleStr == "user" || roleStr == "tool" || roleStr == "system" {
		return false, ""
	}
	switch typeStr {
	case "message_update":
		event, _ := obj["assistantMessageEvent"].(map[string]any)
		if stringField(event, "type") == "text_delta" {
			return true, stringField(event, "delta")
		}
		return false, ""
	case "message_end":
		msg, _ := obj["message"].(map[string]any)
		if stringField(msg, "role") == "assistant" {
			return false, extractTextValue(msg["content"])
		}
		return false, ""
	case "user", "user_message", "error", "system", "tool", "tool_use", "tool_result",
		"reasoning", "thinking", "command_execution", "mcp_tool_call", "file_change",
		"turn.failed", "turn.started", "turn.completed", "thread.started", "step_start", "step_finish":
		return false, ""
	}
	if strings.Contains(typeStr, "reasoning") || strings.Contains(typeStr, "thinking") || strings.Contains(typeStr, "tool") {
		return false, ""
	}

	if strings.Contains(typeStr, "delta") {
		if d, ok := obj["delta"]; ok {
			if t := extractTextValue(d); t != "" {
				return true, t
			}
		}
		for _, k := range []string{"text", "content", "delta_text"} {
			if t := extractTextValue(obj[k]); t != "" {
				return true, t
			}
		}
		if sub, ok := obj["data"].(map[string]any); ok {
			if t := extractTextValue(sub); t != "" {
				return true, t
			}
		}
		return false, ""
	}

	if d, ok := obj["delta"]; ok && d != nil {
		if t := extractTextValue(d); t != "" {
			return true, t
		}
	}

	for _, k := range []string{"result", "response", "output"} {
		if t := extractTextValue(obj[k]); t != "" {
			return false, t
		}
	}

	if msg, ok := obj["message"]; ok {
		if msgMap, ok := msg.(map[string]any); ok {
			if strings.ToLower(stringField(msgMap, "role")) != "user" {
				if t := extractTextFromMap(msgMap); t != "" {
					return false, t
				}
			}
		} else if t := extractTextValue(msg); t != "" {
			return false, t
		}
	}

	if item, ok := obj["item"].(map[string]any); ok {
		itemType := strings.ToLower(stringField(item, "type"))
		if itemType == "" || itemType == "agent_message" || itemType == "assistant_message" || itemType == "message" || itemType == "text" {
			if t := extractTextFromMap(item); t != "" {
				return false, t
			}
		}
	}

	if part, ok := obj["part"].(map[string]any); ok {
		partType := strings.ToLower(stringField(part, "type"))
		if partType == "" || partType == "text" || partType == "assistant" {
			if t := extractTextFromMap(part); t != "" {
				return false, t
			}
		}
	}

	if data, ok := obj["data"].(map[string]any); ok {
		if subDelta, t := extractAssistantText(data); t != "" {
			return subDelta, t
		}
	}

	for _, k := range []string{"text", "content"} {
		if t := extractTextValue(obj[k]); t != "" {
			return false, t
		}
	}

	return false, ""
}

func extractTextFromMap(m map[string]any) string {
	for _, k := range []string{"result", "text", "content", "message"} {
		if t := extractTextValue(m[k]); t != "" {
			return t
		}
	}
	return ""
}

func extractTextValue(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case []any:
		var b strings.Builder
		for _, elem := range val {
			if m, ok := elem.(map[string]any); ok {
				elemType := strings.ToLower(stringField(m, "type"))
				if elemType == "" || elemType == "text" || elemType == "output_text" || elemType == "text_delta" {
					if t := extractTextValue(m["text"]); t != "" {
						b.WriteString(t)
						continue
					}
					if t := extractTextValue(m["content"]); t != "" {
						b.WriteString(t)
					}
				}
			} else if s, ok := elem.(string); ok {
				b.WriteString(s)
			}
		}
		return b.String()
	case map[string]any:
		return extractTextFromMap(val)
	default:
		return ""
	}
}

func stringField(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
