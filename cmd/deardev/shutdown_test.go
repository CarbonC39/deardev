package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
)

func TestShutdownFromConnectionCLI(t *testing.T) {
	clearMXTaskEnv(t)
	socket, calls := agentSocket(t)
	t.Setenv("DEARDEV_SOCKET", socket)
	id := strings.Repeat("ab", 24)
	token := strings.Repeat("cd", 24)
	t.Setenv("DEARDEV_CONNECTION_TOKEN", token)
	if _, _, err := runCLI("", "shutdown", "--from-connection", id); err != nil {
		t.Fatal(err)
	}
	req, call := getCLIRequest[ipc.ShutdownRequest](t, calls, "/shutdown")
	if req.FromConnection != id || req.ConnectionToken != token || req.FromTask != "" || req.TaskToken != "" || call.task != "" || call.token != "" {
		t.Fatalf("wrong shutdown authorization: %+v", req)
	}
	if _, _, err := runCLI("", "shutdown", "--from-connection", "c1"); err == nil ||
		!strings.Contains(err.Error(), "connection ID") {
		t.Fatalf("a connection short ID must be rejected: %v", err)
	}
	for _, flags := range [][]string{
		{"--from-task", "3"}, {"--force"}, {"--cancel"}, {"--dry-run"}, {"--after", "c1"}, {"--when-idle"},
	} {
		t.Run(flags[0], func(t *testing.T) {
			args := append([]string{"shutdown", "--from-connection", id}, flags...)
			if _, _, err := runCLI("", args...); err == nil {
				t.Fatalf("accepted conflicting flags %v", flags)
			}
		})
	}
	for _, env := range []string{"DEARDEV_TASK_ID", "DEARDEV_TASK_TOKEN"} {
		t.Run(env, func(t *testing.T) {
			t.Setenv(env, "managed")
			if _, _, err := runCLI("", "shutdown", "--from-connection", id); err == nil ||
				!strings.Contains(err.Error(), "standalone mode") {
				t.Fatalf("managed environment was not rejected: %v", err)
			}
		})
	}
	select {
	case call := <-calls:
		t.Fatalf("rejected invocation reached daemon: %s", call.path)
	default:
	}
}

func TestShutdownFromConnectionRequiresDaemon(t *testing.T) {
	clearMXTaskEnv(t)
	id := strings.Repeat("ab", 24)
	token := strings.Repeat("cd", 24)
	t.Setenv("DEARDEV_CONNECTION_TOKEN", token)
	configPath := filepath.Join(t.TempDir(), "missing.toml")
	_, _, err := runCLI("", "--config", configPath, "shutdown", "--from-connection", id)
	// A local fallback would try to load the deliberately missing config.
	if err == nil || !ipc.IsDaemonUnavailable(err) || !strings.Contains(err.Error(), "daemon shutdown request") {
		t.Fatalf("expected the daemon connection error, got %v", err)
	}
}

func TestMXConnectAutoShutdownCLI(t *testing.T) {
	clearMXTaskEnv(t)
	called := 0
	stubMX(t, func(_ context.Context, _ *ipc.Client, req ipc.MXRequest) (*ipc.MXResponse, error) {
		called++
		if req.Action != "connect" || !req.AutoShutdown || req.Agent != "pi" {
			t.Fatalf("unexpected connect request: %+v", req)
		}
		return nil, errors.New("agent-initiated shutdown is disabled")
	})
	_, _, err := runCLI("", "mx", "connect", "--agent", "pi", "--auto-shutdown")
	if err == nil || !strings.Contains(err.Error(), "agent-initiated shutdown is disabled") {
		t.Fatalf("daemon denial was not shown: %v", err)
	}
	for _, env := range []string{"DEARDEV_TASK_ID", "DEARDEV_TASK_TOKEN"} {
		t.Run(env, func(t *testing.T) {
			t.Setenv(env, "managed")
			if _, _, err := runCLI("", "mx", "connect", "--auto-shutdown"); err == nil ||
				!strings.Contains(err.Error(), "standalone mode") {
				t.Fatalf("managed environment was not rejected: %v", err)
			}
		})
	}
	if called != 1 {
		t.Fatalf("got %d daemon requests, want 1", called)
	}
}
