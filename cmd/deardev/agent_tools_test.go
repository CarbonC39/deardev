package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
)

type cliCall struct {
	path, task, token string
	body              []byte
}

func agentSocket(t *testing.T) (string, <-chan cliCall) {
	t.Helper()
	dir, err := os.MkdirTemp("", "deardev-cli-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "test.sock")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	calls := make(chan cliCall, 10)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		calls <- cliCall{r.URL.Path, r.Header.Get("X-Deardev-Task-Id"), r.Header.Get("X-Deardev-Task-Token"), body}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/tool/fj/exec":
			fmt.Fprint(w, `{"stdout":"fj output","stderr":"fj diagnostic","exit_code":7}`)
		case "/tool/fj/api":
			fmt.Fprint(w, `{"status_code":422,"body":"raw error body"}`)
		case "/tool/fj/download":
			fmt.Fprint(w, `{"path":"/worktree/report.txt","size_bytes":17}`)
		case "/tool/doc/pull":
			fmt.Fprint(w, `{"path":"/worktree/plan.md"}`)
		case "/shutdown":
			fmt.Fprint(w, `{"accepted":true,"message":"Shutdown armed"}`)
		default:
			fmt.Fprint(w, `{"ok":true}`)
		}
	})}
	t.Cleanup(func() { srv.Close() })
	go srv.Serve(ln)
	return socket, calls
}

func runCLI(input string, args ...string) (string, string, error) {
	cmd := newRootCmd()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetIn(strings.NewReader(input))
	cmd.SetArgs(args)
	err := cmd.Execute()
	return stdout.String(), stderr.String(), err
}

func getCLIRequest[T any](t *testing.T, calls <-chan cliCall, path string) (T, cliCall) {
	t.Helper()
	var result T
	select {
	case call := <-calls:
		if call.path != path {
			t.Fatalf("IPC path %q, want %q", call.path, path)
		}
		if err := json.Unmarshal(call.body, &result); err != nil {
			t.Fatal(err)
		}
		return result, call
	default:
		t.Fatalf("missing IPC call to %s", path)
		return result, cliCall{}
	}
}

func TestAgentCLIUsesSocketAndTaskCredentials(t *testing.T) {
	socket, calls := agentSocket(t)
	t.Setenv("DEARDEV_SOCKET", socket)
	t.Setenv("DEARDEV_TASK_ID", "agent-task")
	t.Setenv("DEARDEV_TASK_TOKEN", "agent-token")
	base := []string{"--config", filepath.Join(t.TempDir(), "missing-config.toml")}
	run := func(input string, args ...string) (string, string, error) {
		return runCLI(input, append(append([]string(nil), base...), args...)...)
	}
	checkAuth := func(call cliCall) {
		t.Helper()
		if call.task != "agent-task" || call.token != "agent-token" {
			t.Fatalf("credentials missing for %s", call.path)
		}
	}

	for _, verb := range []string{"send", "ask", "done"} {
		if _, _, err := run("**Markdown**\n", "mx", verb, "-"); err != nil {
			t.Fatal(err)
		}
		req, call := getCLIRequest[ipc.ToolMXMessageRequest](t, calls, "/tool/mx/"+verb)
		checkAuth(call)
		if req.Message != "**Markdown**\n" {
			t.Fatalf("mx %s payload %q", verb, req.Message)
		}
	}

	args := []string{"-H", "my-host", "pr", "create", "--base", "trunk", "--body", "body", "--help"}
	out, stderr, err := run("", append([]string{"fj"}, args...)...)
	var exit commandExit
	if !errors.As(err, &exit) || exit.code != 7 || out != "fj output" || stderr != "fj diagnostic" {
		t.Fatalf("fj output %q, stderr %q, exit %v", out, stderr, err)
	}
	fj, call := getCLIRequest[ipc.ToolFJExecRequest](t, calls, "/tool/fj/exec")
	checkAuth(call)
	if !reflect.DeepEqual(fj.Args, args) {
		t.Fatalf("fj args %q, want %q", fj.Args, args)
	}

	out, _, err = run("{\"label\":1}\n", "fj-api", "patch", "/api/v1/repos/x/y", "--body-file", "-")
	if !errors.As(err, &exit) || exit.code != 1 || !strings.Contains(err.Error(), "422") || out != "raw error body" {
		t.Fatalf("fj-api output %q, exit %v", out, err)
	}
	api, call := getCLIRequest[ipc.ToolFJAPIRequest](t, calls, "/tool/fj/api")
	checkAuth(call)
	if api.Method != "PATCH" || api.Path != "/api/v1/repos/x/y" || api.Body != "{\"label\":1}\n" {
		t.Fatalf("fj-api request %+v", api)
	}

	out, _, err = run("", "fj-download", "https://forgejo.test/attachments/report", "-o", "report.txt")
	if err != nil || out != "/worktree/report.txt\n" {
		t.Fatalf("fj-download output %q, err %v", out, err)
	}
	dl, call := getCLIRequest[ipc.ToolFJDownloadRequest](t, calls, "/tool/fj/download")
	checkAuth(call)
	if dl.OutputPath != "report.txt" || dl.URL != "https://forgejo.test/attachments/report" {
		t.Fatalf("download request %+v", dl)
	}

	out, _, err = run("", "doc", "pull", "gdrive:sample", "-o", "plan.md")
	if err != nil || out != "/worktree/plan.md\n" {
		t.Fatalf("agent doc pull output %q, err %v", out, err)
	}
	doc, call := getCLIRequest[ipc.ToolDocPullRequest](t, calls, "/tool/doc/pull")
	checkAuth(call)
	if doc.Ref != "gdrive:sample" || doc.OutputPath != "plan.md" {
		t.Fatalf("doc request %+v", doc)
	}

	out, _, err = run("", "shutdown")
	if err != nil || out != "Shutdown armed\n" {
		t.Fatalf("shutdown output %q, err %v", out, err)
	}
	req, _ := getCLIRequest[ipc.ShutdownRequest](t, calls, "/shutdown")
	if req.FromTask != "agent-task" || req.TaskToken != "agent-token" || req.Source != "agent:agent-task" {
		t.Fatalf("agent shutdown credentials missing")
	}
}

func TestStandaloneDocUsesConfiguredRclone(t *testing.T) {
	t.Setenv("DEARDEV_TASK_ID", "")
	t.Setenv("DEARDEV_TASK_TOKEN", "")
	t.Setenv("DEARDEV_SOCKET", filepath.Join(t.TempDir(), "unavailable.sock"))
	dir := t.TempDir()
	bin := filepath.Join(dir, "rclone")
	body := "#!/bin/sh\nset -eu\nfor last do :; done\nprintf '# Local doc' > \"${last}/plan.md\"\n"
	if err := os.WriteFile(bin, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(cfg, fmt.Appendf(nil, "[docs]\nrclone_bin = %q\n", bin), 0o600); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "out.md")
	out, _, err := runCLI("", "--config", cfg, "doc", "pull", "https://docs.google.com/document/d/testdoc/edit", "-o", target)
	if err != nil || !strings.Contains(out, target) {
		t.Fatalf("standalone output %q, err %v", out, err)
	}
	data, err := os.ReadFile(target)
	if err != nil || string(data) != "# Local doc" {
		t.Fatalf("document content %q, err %v", data, err)
	}
}

func TestAgentToolsFallBackToConfiguredSocket(t *testing.T) {
	socket, calls := agentSocket(t)
	t.Setenv("DEARDEV_SOCKET", "")
	t.Setenv("DEARDEV_TASK_ID", "test")
	t.Setenv("DEARDEV_TASK_TOKEN", "token")
	cfg := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(cfg, fmt.Appendf(nil, "socket_path = %q\n", socket), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err := runCLI("", "--config", cfg, "mx", "send", "hello", "world")
	if err != nil {
		t.Fatal(err)
	}
	req, _ := getCLIRequest[ipc.ToolMXMessageRequest](t, calls, "/tool/mx/send")
	if req.Message != "hello world" {
		t.Fatalf("message %q", req.Message)
	}
}

func TestSkillCommands(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	out, _, err := runCLI("", "skill", "show")
	if err != nil || !strings.Contains(out, "name: deardev") {
		t.Fatalf("skill show output %q, err %v", out, err)
	}
	out, _, err = runCLI("", "skill", "check")
	if err != nil || !strings.Contains(out, "Missing") {
		t.Fatalf("skill check output %q, err %v", out, err)
	}
	if _, _, err := runCLI("", "skill", "install"); err != nil {
		t.Fatal(err)
	}
	out, _, err = runCLI("", "skill", "check")
	if err != nil || !strings.Contains(out, "Installed") || strings.Contains(out, "Missing") {
		t.Fatalf("skill check after install output %q, err %v", out, err)
	}
}

func TestRunKeepsNoteAndCommentFocus(t *testing.T) {
	socket, calls := agentSocket(t)
	cfg := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(cfg, fmt.Appendf(nil, "socket_path = %q\n", socket), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err := runCLI("Keep this guidance", "--config", cfg, "run",
		"https://forgejo.test/owner/repo/issues/12#issuecomment-47", "--note-file", "-")
	if err != nil {
		t.Fatal(err)
	}
	req, _ := getCLIRequest[ipc.RunTaskRequest](t, calls, "/tasks/run")
	if req.Repo != "owner/repo" || req.IssueNumber != 12 || req.Note != "Keep this guidance\n\nFocus on comment #47" {
		t.Fatalf("dispatch request: %+v", req)
	}
}

func TestDoctorFailsForInvalidConfig(t *testing.T) {
	cfg := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(cfg, []byte("["), 0o600); err != nil {
		t.Fatal(err)
	}
	out, _, err := runCLI("", "--config", cfg, "doctor")
	if err == nil || !strings.Contains(err.Error(), "parse config") || !strings.Contains(out, "[WARN] on-disk config") {
		t.Fatalf("doctor output %q, error %v", out, err)
	}
}

func TestDoctorChecksFJAuthSeparately(t *testing.T) {
	for _, tc := range []struct {
		name    string
		command string
		want    string
	}{
		{"authenticated", "printf 'test-user\\n'", "test-user"},
		{"failed login", "exit 9", "exited with status 9"},
		{"timeout", "sleep 30", "context deadline exceeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			bin := filepath.Join(dir, "fj")
			fjDataDir := filepath.Join(dir, "data")
			body := fmt.Sprintf("#!/bin/sh\nset -eu\n[ \"$#\" = 1 ] && [ \"$1\" = whoami ] || exit 10\n"+
				"[ \"$FJ_FALLBACK_HOST\" = forgejo.test:8080 ] && [ \"$XDG_DATA_HOME\" = %q ] || exit 11\n%s\n", fjDataDir, tc.command)
			if err := os.WriteFile(bin, []byte(body), 0o700); err != nil {
				t.Fatal(err)
			}
			cfg := filepath.Join(dir, "config.toml")
			if err := os.WriteFile(cfg, fmt.Appendf(nil,
				"socket_path = %q\n[forgejo]\nurl = 'https://forgejo.test:8080'\nfj_bin = %q\nfj_data_dir = %q\n",
				filepath.Join(dir, "daemon.sock"), bin, fjDataDir), 0o600); err != nil {
				t.Fatal(err)
			}
			out, _, err := runCLI("", "--config", cfg, "doctor")
			badge := "[WARN]"
			if tc.name == "authenticated" {
				badge = "[OK  ]"
			}
			if err != nil || !strings.Contains(out, fmt.Sprintf("[OK  ] %-16s %s", "fj", bin)) ||
				!strings.Contains(out, fmt.Sprintf("%s %-16s", badge, "fj auth")) || !strings.Contains(out, tc.want) {
				t.Fatalf("doctor output %q, error %v", out, err)
			}
		})
	}
}
