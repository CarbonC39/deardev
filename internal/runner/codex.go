package runner

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// CodexOptions configures the codex CLI adapter.
type CodexOptions struct {
	Bin             string
	Model           string
	Sandbox         string
	ReasoningEffort string
	ApproveForMe    bool
	ExtraArgs       []string
}

// DefaultCodexOptions returns safe default options for CodexRunner.
func DefaultCodexOptions() CodexOptions {
	return CodexOptions{
		Bin:          "codex",
		ApproveForMe: true,
		Sandbox:      "workspace-write",
	}
}

// CodexRunner executes coding tasks via the codex CLI.
type CodexRunner struct {
	opts CodexOptions
}

// NewCodexRunner constructs a CodexRunner with safe defaults applied.
// If neither ApproveForMe nor Sandbox is set, ApproveForMe defaults to true
// with Sandbox set to "workspace-write".
func NewCodexRunner(opts CodexOptions) *CodexRunner {
	if strings.TrimSpace(opts.Bin) == "" {
		opts.Bin = "codex"
	}
	if !opts.ApproveForMe && strings.TrimSpace(opts.Sandbox) == "" {
		opts.ApproveForMe = true
		opts.Sandbox = "workspace-write"
	} else if strings.TrimSpace(opts.Sandbox) == "" {
		opts.Sandbox = "workspace-write"
	}
	return &CodexRunner{opts: opts}
}

// Name returns the runner identifier ("codex").
func (r *CodexRunner) Name() string {
	return "codex"
}

// CheckAvailable verifies that the configured codex binary can be located.
func (r *CodexRunner) CheckAvailable() error {
	if _, err := exec.LookPath(r.opts.Bin); err != nil {
		return fmt.Errorf("codex binary %q not found: %w", r.opts.Bin, err)
	}
	return nil
}

// Start launches a new non-interactive codex exec session, passing Prompt via stdin.
func (r *CodexRunner) Start(ctx context.Context, req RunRequest) (*RunningProcess, error) {
	if strings.TrimSpace(req.Prompt) == "" {
		return nil, fmt.Errorf("codex start: prompt is required")
	}
	args := r.buildStartArgs(req)
	return r.exec(ctx, args, req)
}

// Resume continues an existing codex exec session by thread/session ID.
func (r *CodexRunner) Resume(ctx context.Context, sessionID string, req RunRequest) (*RunningProcess, error) {
	sid := strings.TrimSpace(firstNonEmpty(sessionID, req.SessionID))
	if sid == "" {
		return nil, fmt.Errorf("codex resume: sessionID is required")
	}
	if strings.HasPrefix(sid, "-") {
		return nil, fmt.Errorf("codex resume: invalid sessionID %q", sid)
	}
	if strings.TrimSpace(req.Prompt) == "" {
		return nil, fmt.Errorf("codex resume: prompt is required")
	}
	req.SessionID = sid
	args := r.buildResumeArgs(sid, req)
	return r.exec(ctx, args, req)
}

// Inject queues a message directly into an active Codex session via `codex queue`.
func (r *CodexRunner) Inject(ctx context.Context, sessionID, worktreePath, message string) error {
	return r.inject(ctx, sessionID, worktreePath, message, false)
}

// InjectResume queues a message into a Codex session with `--resume` to wake an idle thread.
func (r *CodexRunner) InjectResume(ctx context.Context, sessionID, worktreePath, message string) error {
	return r.inject(ctx, sessionID, worktreePath, message, true)
}

func (r *CodexRunner) inject(ctx context.Context, sessionID, worktreePath, message string, resume bool) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" || strings.HasPrefix(sid, "-") {
		return fmt.Errorf("codex inject: invalid sessionID %q", sid)
	}
	if strings.TrimSpace(message) == "" {
		return fmt.Errorf("codex inject: message is required")
	}
	args := []string{"queue", "--thread", sid, "--message", message}
	if resume {
		args = append(args, "--resume")
	}
	if worktreePath != "" {
		args = append(args, "-C", worktreePath)
	}
	cmd := exec.CommandContext(ctx, r.opts.Bin, args...)
	if worktreePath != "" {
		cmd.Dir = worktreePath
	}
	cmd.Env = childProcessEnv(ctx, cmd.Environ())
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if msg != "" {
			return fmt.Errorf("codex queue failed: %w: %s", err, msg)
		}
		return fmt.Errorf("codex queue failed: %w", err)
	}
	return nil
}

func (r *CodexRunner) buildStartArgs(req RunRequest) []string {
	args := []string{"exec", "--json"}
	if req.WorktreePath != "" {
		args = append(args, "-C", req.WorktreePath)
	}
	if req.LastMessagePath != "" {
		args = append(args, "-o", req.LastMessagePath)
	}
	if r.opts.ApproveForMe {
		args = append(args, "--approve-for-me")
	} else {
		args = append(args, "-s", r.opts.Sandbox)
	}
	args = appendCodexCommonFlags(args, r.opts, req)
	args = append(args, "-")
	return args
}

func (r *CodexRunner) buildResumeArgs(sessionID string, req RunRequest) []string {
	args := []string{"exec"}
	if req.WorktreePath != "" {
		args = append(args, "-C", req.WorktreePath)
	}
	if r.opts.ApproveForMe {
		args = append(args, "--approve-for-me")
	} else {
		args = append(args, "-s", r.opts.Sandbox)
	}
	args = append(args, "resume", sessionID, "--json")
	if req.LastMessagePath != "" {
		args = append(args, "-o", req.LastMessagePath)
	}
	args = appendCodexCommonFlags(args, r.opts, req)
	args = append(args, "-")
	return args
}

func appendCodexCommonFlags(args []string, opts CodexOptions, req RunRequest) []string {
	if model := firstNonEmpty(req.Model, opts.Model); model != "" {
		args = append(args, "-m", model)
	}
	if effort := firstNonEmpty(req.Effort, opts.ReasoningEffort); effort != "" {
		args = append(args, "-c", fmt.Sprintf("model_reasoning_effort=%q", effort))
	}
	if len(opts.ExtraArgs) > 0 {
		args = append(args, opts.ExtraArgs...)
	}
	return args
}

func (r *CodexRunner) exec(ctx context.Context, args []string, req RunRequest) (*RunningProcess, error) {
	if err := ensureParentDir(req.LastMessagePath); err != nil {
		return nil, err
	}
	if req.LastMessagePath != "" {
		// Clear any leftover file from a previous turn so it cannot be mistaken for this turn's output.
		_ = os.Remove(req.LastMessagePath)
	}
	parser := newJSONStreamParser()
	finalizer := func(res *RunResult) error {
		if req.LastMessagePath == "" {
			return nil
		}
		if data, err := os.ReadFile(req.LastMessagePath); err == nil {
			if msg := strings.TrimRight(string(data), "\r\n"); strings.TrimSpace(msg) != "" {
				res.LastMessage = msg
				return nil
			}
		}
		if res.LastMessage != "" {
			return writeLastMessageFile(req.LastMessagePath, res.LastMessage)
		}
		return nil
	}
	return startProcess(ctx, r.opts.Bin, args, req, req.Prompt, true, parser, finalizer)
}

func init() {
	RegisterDriver(DriverSpec{
		Name:       "codex",
		DefaultBin: DefaultCodexOptions().Bin,
		DefaultOptions: func() map[string]any {
			d := DefaultCodexOptions()
			return map[string]any{
				"model":            "",
				"approve_for_me":   d.ApproveForMe,
				"sandbox":          d.Sandbox,
				"reasoning_effort": "",
			}
		},
		Build: func(opts map[string]any) (Runner, error) {
			return NewCodexRunner(CodexOptions{
				Bin:             opts["bin"].(string),
				ExtraArgs:       opts["extra_args"].([]string),
				Model:           opts["model"].(string),
				ApproveForMe:    opts["approve_for_me"].(bool),
				Sandbox:         opts["sandbox"].(string),
				ReasoningEffort: opts["reasoning_effort"].(string),
			}), nil
		},
	})
}
