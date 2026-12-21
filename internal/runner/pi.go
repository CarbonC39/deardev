package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
)

// PiOptions configures the pi CLI adapter.
type PiOptions struct {
	Bin       string
	Provider  string
	Model     string
	Thinking  string
	ExtraArgs []string
}

func DefaultPiOptions() PiOptions {
	return PiOptions{Bin: "pi"}
}

type PiRunner struct {
	opts PiOptions
}

func NewPiRunner(opts PiOptions) *PiRunner {
	if strings.TrimSpace(opts.Bin) == "" {
		opts.Bin = DefaultPiOptions().Bin
	}
	return &PiRunner{opts: opts}
}

func (r *PiRunner) Name() string {
	return "pi"
}

func (r *PiRunner) Start(ctx context.Context, req RunRequest) (*RunningProcess, error) {
	return r.run(ctx, "", req)
}

func (r *PiRunner) Resume(ctx context.Context, sessionID string, req RunRequest) (*RunningProcess, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" || strings.HasPrefix(sessionID, "-") {
		return nil, fmt.Errorf("pi resume: sessionID must be non-empty and cannot start with '-'")
	}
	req.SessionID = sessionID
	return r.run(ctx, sessionID, req)
}

func (r *PiRunner) run(ctx context.Context, sessionID string, req RunRequest) (*RunningProcess, error) {
	if strings.TrimSpace(req.Prompt) == "" {
		return nil, fmt.Errorf("pi: prompt is required")
	}
	prompt, spill, err := spillPrompt(req, "pi")
	if err != nil {
		return nil, err
	}
	args := []string{"--mode", "json", "-p"}
	if sessionID != "" {
		args = append(args, "--session-id", sessionID)
	}
	if r.opts.Provider != "" {
		args = append(args, "--provider", r.opts.Provider)
	}
	if model := firstNonEmpty(req.Model, r.opts.Model); model != "" {
		args = append(args, "--model", model)
	}
	if thinking := firstNonEmpty(req.Effort, r.opts.Thinking); thinking != "" {
		args = append(args, "--thinking", thinking)
	}
	args = append(args, r.opts.ExtraArgs...)
	args = append(args, "--", prompt)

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
		err := writeLastMessageFile(req.LastMessagePath, res.LastMessage)
		// startProcess joins the stream readers before calling the finalizer.
		if res.ExitCode == 0 && !res.Stopped && parser.streamError != "" {
			res.ExitCode = 1
			err = errors.Join(err, fmt.Errorf("pi: %s", parser.streamError))
		}
		return err
	}
	proc, err := startProcess(ctx, r.opts.Bin, args, req, "", false, parser, finalizer)
	if err != nil {
		cleanup()
	}
	return proc, err
}

func init() {
	RegisterDriver(DriverSpec{
		Name:       "pi",
		DefaultBin: DefaultPiOptions().Bin,
		DefaultOptions: func() map[string]any {
			return map[string]any{"provider": "", "model": "", "thinking": ""}
		},
		Build: func(opts map[string]any) (Runner, error) {
			return NewPiRunner(PiOptions{
				Bin:       opts["bin"].(string),
				Provider:  opts["provider"].(string),
				Model:     opts["model"].(string),
				Thinking:  opts["thinking"].(string),
				ExtraArgs: opts["extra_args"].([]string),
			}), nil
		},
	})
}
