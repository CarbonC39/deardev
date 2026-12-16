package runner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const maxArgvPromptBytes = 96 * 1024

// AgyOptions configures the agy CLI adapter.
type AgyOptions struct {
	Bin       string
	Mode      string
	Model     string
	Effort    string
	Agent     string
	ExtraArgs []string
}

// DefaultAgyOptions returns safe default options for AgyRunner.
func DefaultAgyOptions() AgyOptions {
	return AgyOptions{
		Bin:  "agy",
		Mode: "auto",
	}
}

// AgyRunner executes coding tasks via the agy CLI.
type AgyRunner struct {
	opts AgyOptions
}

// NewAgyRunner constructs an AgyRunner with safe defaults applied.
func NewAgyRunner(opts AgyOptions) *AgyRunner {
	if strings.TrimSpace(opts.Bin) == "" {
		opts.Bin = "agy"
	}
	if strings.TrimSpace(opts.Mode) == "" {
		opts.Mode = "auto"
	}
	return &AgyRunner{opts: opts}
}

// Name returns the runner identifier ("agy").
func (r *AgyRunner) Name() string {
	return "agy"
}

// Start launches a new non-interactive agy session.
func (r *AgyRunner) Start(ctx context.Context, req RunRequest) (*RunningProcess, error) {
	if strings.TrimSpace(req.Prompt) == "" {
		return nil, fmt.Errorf("agy start: prompt is required")
	}
	args, spill, err := r.buildArgs("", req)
	if err != nil {
		return nil, err
	}
	return r.exec(ctx, args, req, spill)
}

// Resume continues an existing agy conversation by session ID.
func (r *AgyRunner) Resume(ctx context.Context, sessionID string, req RunRequest) (*RunningProcess, error) {
	sid := strings.TrimSpace(firstNonEmpty(sessionID, req.SessionID))
	if sid == "" {
		return nil, fmt.Errorf("agy resume: sessionID is required")
	}
	if strings.TrimSpace(req.Prompt) == "" {
		return nil, fmt.Errorf("agy resume: prompt is required")
	}
	req.SessionID = sid
	args, spill, err := r.buildArgs(sid, req)
	if err != nil {
		return nil, err
	}
	return r.exec(ctx, args, req, spill)
}

func (r *AgyRunner) buildArgs(sessionID string, req RunRequest) ([]string, string, error) {
	args := []string{
		"--output-format", "stream-json",
		"--mode", r.opts.Mode,
	}

	if model := firstNonEmpty(req.Model, r.opts.Model); model != "" {
		args = append(args, "--model", model)
	}
	if effort := firstNonEmpty(req.Effort, r.opts.Effort); effort != "" {
		args = append(args, "--effort", effort)
	}
	if r.opts.Agent != "" {
		args = append(args, "--agent", r.opts.Agent)
	}
	if len(r.opts.ExtraArgs) > 0 {
		args = append(args, r.opts.ExtraArgs...)
	}
	if sessionID != "" {
		args = append(args, "-r", sessionID)
	}

	promptArg := req.Prompt
	var spill string
	if len(promptArg) > maxArgvPromptBytes {
		// Avoid Linux MAX_ARG_STRLEN (128 KiB) E2BIG by spilling oversized prompts to disk.
		spillDir := filepath.Dir(req.LogPath)
		if spillDir == "." || spillDir == "" {
			spillDir = os.TempDir()
		}
		if err := os.MkdirAll(spillDir, 0o700); err != nil {
			return nil, "", fmt.Errorf("create spill dir for oversized prompt: %w", err)
		}
		spillFile, err := os.CreateTemp(spillDir, "agy-prompt-*.md")
		if err != nil {
			return nil, "", fmt.Errorf("create oversized prompt file: %w", err)
		}
		if _, err := spillFile.WriteString(promptArg); err != nil {
			_ = spillFile.Close()
			_ = os.Remove(spillFile.Name())
			return nil, "", fmt.Errorf("write oversized prompt file: %w", err)
		}
		spill = spillFile.Name()
		if err := spillFile.Close(); err != nil {
			_ = os.Remove(spill)
			return nil, "", fmt.Errorf("close oversized prompt file: %w", err)
		}
		promptArg = fmt.Sprintf("Read and follow the full task instructions in `%s`.", spillFile.Name())
	}

	// -p is a string flag in agy (-p=<prompt>); attaching with '=' avoids
	// eating adjacent flags and handles prompts starting with '-'.
	args = append(args, "-p="+promptArg)
	return args, spill, nil
}

func (r *AgyRunner) exec(ctx context.Context, args []string, req RunRequest, spill string) (*RunningProcess, error) {
	if req.LastMessagePath != "" {
		_ = os.Remove(req.LastMessagePath)
	}
	parser := newJSONStreamParser()
	cleanup := func() {
		if spill != "" {
			_ = os.Remove(spill)
		}
	}
	finalizer := func(res *RunResult) error {
		defer cleanup()
		if req.LastMessagePath != "" && res.LastMessage != "" {
			return writeLastMessageFile(req.LastMessagePath, res.LastMessage)
		}
		return nil
	}
	proc, err := startProcess(ctx, r.opts.Bin, args, req, "", false, parser, finalizer)
	if err != nil {
		cleanup()
	}
	return proc, err
}

func init() {
	RegisterDriver(DriverSpec{
		Name:       "agy",
		DefaultBin: DefaultAgyOptions().Bin,
		OverrideFields: []OverrideField{
			{"model", "string", "Agy model"},
			{"effort", "string", "Agy effort"},
			{"agent", "string", "Agy agent"},
		},
		DefaultOptions: func() map[string]any {
			d := DefaultAgyOptions()
			return map[string]any{
				"mode":   d.Mode,
				"model":  "",
				"effort": "",
				"agent":  "",
			}
		},
		Build: func(opts map[string]any) (Runner, error) {
			return NewAgyRunner(AgyOptions{
				Bin:       opts["bin"].(string),
				ExtraArgs: opts["extra_args"].([]string),
				Mode:      opts["mode"].(string),
				Model:     opts["model"].(string),
				Effort:    opts["effort"].(string),
				Agent:     opts["agent"].(string),
			}), nil
		},
	})
}
