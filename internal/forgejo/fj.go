package forgejo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
)

const maxFJOutputBytes = 2 << 20

var ErrFJBlocked = errors.New("fj invocation blocked")

// FJExecOptions configures a task-scoped fj invocation. Bin defaults to fj and
// Timeout defaults to 60 seconds.
type FJExecOptions struct {
	Bin          string
	WorkDir      string
	Args         []string
	FallbackHost string
	DataDir      string
	AllowMerge   bool
	Timeout      time.Duration
}

// FJExecResult contains the first 2 MiB of each output stream and the process exit code.
type FJExecResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

// RunFJ validates agent arguments before invoking fj. A normal nonzero process
// exit is reported in the result. Validation, launch, and cancellation errors
// are returned as Go errors.
func RunFJ(ctx context.Context, opts FJExecOptions) (*FJExecResult, error) {
	if err := validateFJArgs(opts.Args, opts.AllowMerge); err != nil {
		return nil, err
	}
	if opts.Bin == "" {
		opts.Bin = "fj"
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 60 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, opts.Timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	cmd := exec.Command(opts.Bin, opts.Args...)
	cmd.Dir = opts.WorkDir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = 2 * time.Second

	env := childenv.Filter(ctx, cmd.Environ())
	env = append(env, "EDITOR=false", "VISUAL=false", "GIT_TERMINAL_PROMPT=0")
	if opts.FallbackHost != "" {
		env = append(env, "FJ_FALLBACK_HOST="+opts.FallbackHost)
	}
	if opts.DataDir != "" {
		env = append(env, "XDG_DATA_HOME="+opts.DataDir)
	}
	cmd.Env = env

	var stdout, stderr fjOutput
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start fj: %w", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	select {
	case err := <-done:
		var exit *exec.ExitError
		if errors.Is(err, exec.ErrWaitDelay) {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		if err != nil && !errors.As(err, &exit) {
			return nil, fmt.Errorf("wait for fj: %w", err)
		}
		return &FJExecResult{
			Stdout: stdout.buf.String(), Stderr: stderr.buf.String(), ExitCode: cmd.ProcessState.ExitCode(),
		}, nil
	case <-ctx.Done():
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		<-done
		return nil, fmt.Errorf("run fj: %w", ctx.Err())
	}
}

// validateFJArgs reads options and their values without changing the argument vector.
func validateFJArgs(args []string, allowMerge bool) error {
	command, subcommand := "", ""
	options := true
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if options && arg == "--" {
			options = false
			continue
		}
		if options && strings.HasPrefix(arg, "-") && arg != "-" {
			flag, _, inline := strings.Cut(arg, "=")
			valueFlag := ""
			if strings.HasPrefix(flag, "--") {
				if flag == "--cwd" {
					return fmt.Errorf("%w: working directory overrides are blocked", ErrFJBlocked)
				}
				if fjFlagTakesValue(flag) {
					valueFlag = flag
				}
			} else {
				for j := 1; j < len(flag); j++ {
					short := "-" + flag[j:j+1]
					if short == "-C" {
						return fmt.Errorf("%w: working directory overrides are blocked", ErrFJBlocked)
					}
					if fjFlagTakesValue(short) {
						valueFlag, inline = short, inline || j+1 < len(flag)
						break
					}
				}
			}
			if valueFlag != "" {
				if !inline {
					if i+1 == len(args) || args[i+1] == "--" {
						return fmt.Errorf("%w: fj flag %s requires a value", ErrFJBlocked, valueFlag)
					}
					i++
				}
			} else if arg != "--help" && arg != "-h" &&
				(command == "" || ((command == "repo" || command == "pr") && subcommand == "")) {
				return fmt.Errorf("%w: unsupported fj flag before command: %s", ErrFJBlocked, flag)
			}
			continue
		}
		if command == "" {
			command = arg
		} else if subcommand == "" {
			subcommand = arg
		}
	}
	switch {
	case command == "auth":
		return fmt.Errorf("%w: fj auth is blocked", ErrFJBlocked)
	case command == "repo" && subcommand == "delete":
		return fmt.Errorf("%w: fj repo delete is blocked", ErrFJBlocked)
	case command == "pr" && subcommand == "merge" && !allowMerge:
		return fmt.Errorf("%w: fj pr merge is disabled", ErrFJBlocked)
	}
	return nil
}

func fjFlagTakesValue(flag string) bool {
	switch flag {
	case "--body", "-b", "--body-file", "--title", "-t", "--base", "--head",
		"-r", "--repo", "--milestone", "-H", "--host", "-R", "--remote", "--style",
		"-o", "--output", "--labels", "--assignees", "--state", "--limit", "--page":
		return true
	}
	return false
}

type fjOutput struct {
	buf bytes.Buffer
}

func (o *fjOutput) Write(p []byte) (int, error) {
	// Continue draining the pipe after reaching the capture limit.
	_, _ = o.buf.Write(p[:min(len(p), maxFJOutputBytes-o.buf.Len())])
	return len(p), nil
}
