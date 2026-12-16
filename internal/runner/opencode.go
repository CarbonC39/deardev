package runner

import (
	"context"
	"fmt"
	"os"
	"strings"
)

// OpencodeOptions configures the opencode CLI adapter.
type OpencodeOptions struct {
	Bin        string
	Model      string
	Agent      string
	Auto       bool
	Standalone bool
	ExtraArgs  []string
}

// DefaultOpencodeOptions returns safe default options for OpencodeRunner.
// Standalone defaults to true so Stop/Steer terminates the process cleanly without
// leaving a background opencode service mutating the worktree.
func DefaultOpencodeOptions() OpencodeOptions {
	return OpencodeOptions{
		Bin:        "opencode",
		Auto:       true,
		Standalone: true,
	}
}

// OpencodeRunner executes coding tasks via the opencode CLI.
type OpencodeRunner struct {
	opts OpencodeOptions
}

// NewOpencodeRunner constructs an OpencodeRunner.
// When called with a zero OpencodeOptions struct, DefaultOpencodeOptions() is used.
func NewOpencodeRunner(opts OpencodeOptions) *OpencodeRunner {
	if strings.TrimSpace(opts.Bin) == "" &&
		strings.TrimSpace(opts.Model) == "" &&
		strings.TrimSpace(opts.Agent) == "" &&
		!opts.Auto &&
		!opts.Standalone &&
		len(opts.ExtraArgs) == 0 {
		opts = DefaultOpencodeOptions()
	} else if strings.TrimSpace(opts.Bin) == "" {
		opts.Bin = "opencode"
	}
	return &OpencodeRunner{opts: opts}
}

// Name returns the runner identifier ("opencode").
func (r *OpencodeRunner) Name() string {
	return "opencode"
}

// Start launches a new non-interactive opencode run session, passing Prompt via stdin.
func (r *OpencodeRunner) Start(ctx context.Context, req RunRequest) (*RunningProcess, error) {
	if strings.TrimSpace(req.Prompt) == "" {
		return nil, fmt.Errorf("opencode start: prompt is required")
	}
	args := r.buildArgs("", req)
	return r.exec(ctx, args, req)
}

// Resume continues an existing opencode session by session ID.
func (r *OpencodeRunner) Resume(ctx context.Context, sessionID string, req RunRequest) (*RunningProcess, error) {
	sid := strings.TrimSpace(firstNonEmpty(sessionID, req.SessionID))
	if sid == "" {
		return nil, fmt.Errorf("opencode resume: sessionID is required")
	}
	if strings.TrimSpace(req.Prompt) == "" {
		return nil, fmt.Errorf("opencode resume: prompt is required")
	}
	req.SessionID = sid
	args := r.buildArgs(sid, req)
	return r.exec(ctx, args, req)
}

func (r *OpencodeRunner) buildArgs(sessionID string, req RunRequest) []string {
	args := []string{"run", "--format", "json"}
	if r.opts.Auto {
		args = append(args, "--auto")
	}
	if r.opts.Standalone {
		args = append(args, "--standalone")
	}
	if model := firstNonEmpty(req.Model, r.opts.Model); model != "" {
		args = append(args, "-m", model)
	}
	if r.opts.Agent != "" {
		args = append(args, "--agent", r.opts.Agent)
	}
	if len(r.opts.ExtraArgs) > 0 {
		args = append(args, r.opts.ExtraArgs...)
	}
	if sessionID != "" {
		args = append(args, "-s", sessionID)
	}
	// Prompt is passed via stdin to avoid opencode's argv quote-wrapping and Linux MAX_ARG_STRLEN.
	return args
}

func (r *OpencodeRunner) exec(ctx context.Context, args []string, req RunRequest) (*RunningProcess, error) {
	if req.LastMessagePath != "" {
		_ = os.Remove(req.LastMessagePath)
	}
	parser := newJSONStreamParser()
	finalizer := func(res *RunResult) error {
		if req.LastMessagePath != "" && res.LastMessage != "" {
			return writeLastMessageFile(req.LastMessagePath, res.LastMessage)
		}
		return nil
	}
	return startProcess(ctx, r.opts.Bin, args, req, req.Prompt, true, parser, finalizer)
}

func init() {
	RegisterDriver(DriverSpec{
		Name:       "opencode",
		DefaultBin: DefaultOpencodeOptions().Bin,
		OverrideFields: []OverrideField{
			{"model", "string", "Opencode model"},
			{"agent", "string", "Opencode agent"},
		},
		DefaultOptions: func() map[string]any {
			d := DefaultOpencodeOptions()
			return map[string]any{
				"model":      "",
				"agent":      "",
				"auto":       d.Auto,
				"standalone": d.Standalone,
			}
		},
		Build: func(opts map[string]any) (Runner, error) {
			return NewOpencodeRunner(OpencodeOptions{
				Bin:        opts["bin"].(string),
				ExtraArgs:  opts["extra_args"].([]string),
				Model:      opts["model"].(string),
				Agent:      opts["agent"].(string),
				Auto:       opts["auto"].(bool),
				Standalone: opts["standalone"].(bool),
			}), nil
		},
	})
}
