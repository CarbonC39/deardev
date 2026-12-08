package runner

import (
	"context"
	"fmt"
	"strings"
)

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
	args := r.buildArgs("", req)
	return r.exec(ctx, args, req)
}

// Resume continues an existing agy conversation by session ID.
func (r *AgyRunner) Resume(ctx context.Context, sessionID string, req RunRequest) (*RunningProcess, error) {
	sid := strings.TrimSpace(firstNonEmpty(sessionID, req.SessionID))
	if sid == "" {
		return nil, fmt.Errorf("agy resume: sessionID is required")
	}
	req.SessionID = sid
	args := r.buildArgs(sid, req)
	return r.exec(ctx, args, req)
}

func (r *AgyRunner) buildArgs(sessionID string, req RunRequest) []string {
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
	if req.Prompt != "" {
		// -p is a string flag in agy (-p=<prompt>); attaching with '=' avoids
		// eating adjacent flags and handles prompts starting with '-'.
		args = append(args, "-p="+req.Prompt)
	}
	return args
}

func (r *AgyRunner) exec(ctx context.Context, args []string, req RunRequest) (*RunningProcess, error) {
	parser := newJSONStreamParser()
	finalizer := func(res *RunResult) error {
		if req.LastMessagePath != "" && res.LastMessage != "" {
			return writeLastMessageFile(req.LastMessagePath, res.LastMessage)
		}
		return nil
	}
	return startProcess(ctx, r.opts.Bin, args, req, "", false, parser, finalizer)
}
