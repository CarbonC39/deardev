package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
)

func writeFakeScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	content := "#!/usr/bin/env bash\nset -euo pipefail\n" + body
	if err := os.WriteFile(p, []byte(content), 0o755); err != nil {
		t.Fatalf("write fake script %s: %v", p, err)
	}
	return p
}

func assertNoDangerousFlags(t *testing.T, args []string) {
	t.Helper()
	for _, a := range args {
		if strings.HasPrefix(a, "--dangerously-") {
			t.Fatalf("unexpected dangerous flag %q in args: %v", a, args)
		}
	}
}

func TestRegistry(t *testing.T) {
	agy := NewAgyRunner(DefaultAgyOptions())
	codex := NewCodexRunner(DefaultCodexOptions())
	opencode := NewOpencodeRunner(DefaultOpencodeOptions())

	reg := NewRegistry(opencode, nil, agy, codex)
	names := reg.Names()
	wantNames := []string{"agy", "codex", "opencode"}
	if len(names) != len(wantNames) {
		t.Fatalf("Names() = %v, want %v", names, wantNames)
	}
	for i := range wantNames {
		if names[i] != wantNames[i] {
			t.Fatalf("Names()[%d] = %q, want %q", i, names[i], wantNames[i])
		}
	}

	got, err := reg.Get("Agy")
	if err != nil {
		t.Fatalf("Get(Agy) failed: %v", err)
	}
	if got.Name() != "agy" {
		t.Fatalf("Get(Agy).Name() = %q, want agy", got.Name())
	}

	if _, err := reg.Get("unknown"); err == nil {
		t.Fatal("expected error for unknown runner")
	}
}

func TestAgyRunnerStartAndResume(t *testing.T) {
	tmp := t.TempDir()
	worktree := filepath.Join(tmp, "wt")
	if err := os.MkdirAll(worktree, 0o755); err != nil {
		t.Fatal(err)
	}
	argsFile := filepath.Join(tmp, "args.txt")
	envFile := filepath.Join(tmp, "env.txt")

	fakeBin := writeFakeScript(t, tmp, "agy", fmt.Sprintf(`
printf '%%s\n' "$@" > %q
printf 'PWD=%%s\nTASK=%%s\nCUSTOM=%%s\n' "$PWD" "${DEARDEV_TASK_ID:-}" "${CUSTOM_VAR:-}" > %q
echo '{"type":"system","metadata":{"conversationId":"conv-abc-123"}}'
echo '{"type":"content_block_delta","delta":{"type":"text_delta","text":"partial "}}'
echo '{"type":"result","subtype":"success","result":"Final agy answer","session_id":"conv-abc-123"}'
echo "stderr diagnostic line" >&2
`, argsFile, envFile))

	r := NewAgyRunner(AgyOptions{
		Bin:       fakeBin,
		Model:     "default-model",
		Effort:    "medium",
		Agent:     "coder",
		ExtraArgs: []string{"--disable-slash-commands"},
	})

	logPath := filepath.Join(tmp, "logs", "agy.log")
	lastMsgPath := filepath.Join(tmp, "last", "agy.msg")

	proc, err := r.Start(context.Background(), RunRequest{
		TaskID:          "task-42",
		WorktreePath:    worktree,
		Prompt:          "Implement feature X",
		Model:           "override-model",
		Effort:          "high",
		LogPath:         logPath,
		LastMessagePath: lastMsgPath,
		ExtraEnv:        []string{"CUSTOM_VAR=hello"},
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if proc.PID() <= 0 {
		t.Fatalf("expected positive PID, got %d", proc.PID())
	}
	res, err := proc.Wait()
	if err != nil {
		t.Fatalf("Wait failed: %v", err)
	}
	if res.ExitCode != 0 || res.Stopped {
		t.Fatalf("unexpected result status: %+v", res)
	}
	if res.SessionID != "conv-abc-123" {
		t.Fatalf("SessionID = %q, want conv-abc-123", res.SessionID)
	}
	if res.LastMessage != "Final agy answer" {
		t.Fatalf("LastMessage = %q, want %q", res.LastMessage, "Final agy answer")
	}

	rawArgs, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatal(err)
	}
	gotArgs := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	assertNoDangerousFlags(t, gotArgs)
	wantArgs := []string{
		"--output-format", "stream-json", "--mode", "auto",
		"--model", "override-model", "--effort", "high", "--agent", "coder",
		"--disable-slash-commands", "-p=Implement feature X",
	}
	if strings.Join(gotArgs, "|") != strings.Join(wantArgs, "|") {
		t.Fatalf("args = %v, want %v", gotArgs, wantArgs)
	}

	rawEnv, err := os.ReadFile(envFile)
	if err != nil {
		t.Fatal(err)
	}
	envStr := string(rawEnv)
	if !strings.Contains(envStr, "PWD="+worktree) ||
		!strings.Contains(envStr, "TASK=task-42") ||
		!strings.Contains(envStr, "CUSTOM=hello") {
		t.Fatalf("unexpected env capture:\n%s", envStr)
	}

	logData, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(logData), "stderr diagnostic line") ||
		!strings.Contains(string(logData), `"Final agy answer"`) {
		t.Fatalf("log missing stdout or stderr:\n%s", string(logData))
	}

	lastMsgData, err := os.ReadFile(lastMsgPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(lastMsgData) != "Final agy answer" {
		t.Fatalf("last message file = %q, want %q", string(lastMsgData), "Final agy answer")
	}

	// Test Resume
	resumeProc, err := r.Resume(context.Background(), "conv-abc-123", RunRequest{
		WorktreePath: worktree,
		Prompt:       "Continue work",
	})
	if err != nil {
		t.Fatalf("Resume failed: %v", err)
	}
	resumeRes, err := resumeProc.Wait()
	if err != nil {
		t.Fatalf("Resume Wait failed: %v", err)
	}
	if resumeRes.SessionID != "conv-abc-123" {
		t.Fatalf("Resume SessionID = %q, want conv-abc-123", resumeRes.SessionID)
	}
	rawArgs, _ = os.ReadFile(argsFile)
	gotResumeArgs := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	if !strings.Contains(strings.Join(gotResumeArgs, " "), "-r conv-abc-123 -p=Continue work") {
		t.Fatalf("resume args missing -r sessionID and -p=<prompt>: %v", gotResumeArgs)
	}

	if _, err := r.Resume(context.Background(), "", RunRequest{}); err == nil {
		t.Fatal("expected error on empty sessionID in Resume")
	}
}

func TestCodexRunnerStartResumeAndFallback(t *testing.T) {
	tmp := t.TempDir()
	worktree := filepath.Join(tmp, "wt")
	if err := os.MkdirAll(worktree, 0o755); err != nil {
		t.Fatal(err)
	}
	argsFile := filepath.Join(tmp, "codex-args.txt")
	stdinFile := filepath.Join(tmp, "codex-stdin.txt")

	fakeBin := writeFakeScript(t, tmp, "codex", fmt.Sprintf(`
printf '%%s\n' "$@" > %q
cat > %q
out_path=""
prev=""
for a in "$@"; do
  if [[ "$prev" == "-o" ]]; then
    out_path="$a"
  fi
  prev="$a"
done
echo '{"type":"thread.started","thread_id":"th-999"}'
echo '{"type":"item.completed","item":{"id":"i1","type":"agent_message","text":"JSONL fallback message"}}'
if [[ -n "$out_path" && "${SKIP_OUT_FILE:-}" != "1" ]]; then
  printf 'Codex file final message\n' > "$out_path"
fi
`, argsFile, stdinFile))

	r := NewCodexRunner(CodexOptions{
		Bin:             fakeBin,
		ReasoningEffort: "high",
		ExtraArgs:       []string{"--ephemeral"},
	})

	lastMsgPath := filepath.Join(tmp, "codex-last.txt")
	logPath := filepath.Join(tmp, "codex.log")

	proc, err := r.Start(context.Background(), RunRequest{
		WorktreePath:    worktree,
		Prompt:          "Fix the bug\nWith multi-line prompt",
		Model:           "o3",
		LogPath:         logPath,
		LastMessagePath: lastMsgPath,
	})
	if err != nil {
		t.Fatalf("Codex Start failed: %v", err)
	}
	res, err := proc.Wait()
	if err != nil {
		t.Fatalf("Codex Wait failed: %v", err)
	}
	if res.SessionID != "th-999" {
		t.Fatalf("SessionID = %q, want th-999", res.SessionID)
	}
	if res.LastMessage != "Codex file final message" {
		t.Fatalf("LastMessage = %q, want %q", res.LastMessage, "Codex file final message")
	}

	rawArgs, _ := os.ReadFile(argsFile)
	gotArgs := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	assertNoDangerousFlags(t, gotArgs)
	wantArgs := []string{
		"exec", "--json", "-C", worktree, "-o", lastMsgPath,
		"--approve-for-me", "-m", "o3", "-c", `model_reasoning_effort="high"`,
		"--ephemeral", "-",
	}
	if strings.Join(gotArgs, "|") != strings.Join(wantArgs, "|") {
		t.Fatalf("codex args = %v, want %v", gotArgs, wantArgs)
	}

	stdinBytes, _ := os.ReadFile(stdinFile)
	if string(stdinBytes) != "Fix the bug\nWith multi-line prompt" {
		t.Fatalf("codex stdin = %q", string(stdinBytes))
	}

	// Test fallback to JSONL when -o file wasn't written, plus Resume args.
	lastMsgFallback := filepath.Join(tmp, "codex-fallback.txt")
	proc2, err := r.Resume(context.Background(), "th-999", RunRequest{
		WorktreePath:    worktree,
		Prompt:          "Follow up",
		LastMessagePath: lastMsgFallback,
		ExtraEnv:        []string{"SKIP_OUT_FILE=1"},
	})
	if err != nil {
		t.Fatalf("Codex Resume failed: %v", err)
	}
	res2, err := proc2.Wait()
	if err != nil {
		t.Fatalf("Codex Resume Wait failed: %v", err)
	}
	if res2.LastMessage != "JSONL fallback message" {
		t.Fatalf("fallback LastMessage = %q, want %q", res2.LastMessage, "JSONL fallback message")
	}
	rawFallbackFile, err := os.ReadFile(lastMsgFallback)
	if err != nil || string(rawFallbackFile) != "JSONL fallback message" {
		t.Fatalf("fallback file = %q, err=%v", string(rawFallbackFile), err)
	}
	rawArgs2, _ := os.ReadFile(argsFile)
	gotResumeArgs := strings.Split(strings.TrimSpace(string(rawArgs2)), "\n")
	joinedResume := strings.Join(gotResumeArgs, " ")
	if gotResumeArgs[0] != "exec" || !strings.Contains(joinedResume, "--approve-for-me resume th-999 --json") || !strings.Contains(joinedResume, "-C "+worktree) {
		t.Fatalf("unexpected codex resume args: %v", gotResumeArgs)
	}

	// Test explicit sandbox without ApproveForMe.
	sandboxRunner := NewCodexRunner(CodexOptions{
		Bin:     fakeBin,
		Sandbox: "read-only",
	})
	proc3, err := sandboxRunner.Start(context.Background(), RunRequest{
		WorktreePath: worktree,
		Prompt:       "Inspect only",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proc3.Wait(); err != nil {
		t.Fatal(err)
	}
	rawArgs3, _ := os.ReadFile(argsFile)
	gotSandboxArgs := strings.Split(strings.TrimSpace(string(rawArgs3)), "\n")
	assertNoDangerousFlags(t, gotSandboxArgs)
	if !strings.Contains(strings.Join(gotSandboxArgs, " "), "-s read-only") ||
		strings.Contains(strings.Join(gotSandboxArgs, " "), "--approve-for-me") {
		t.Fatalf("expected -s read-only without --approve-for-me, got %v", gotSandboxArgs)
	}
}

func TestOpencodeRunnerStartAndResume(t *testing.T) {
	tmp := t.TempDir()
	argsFile := filepath.Join(tmp, "opencode-args.txt")
	stdinFile := filepath.Join(tmp, "opencode-stdin.txt")

	fakeBin := writeFakeScript(t, tmp, "opencode", fmt.Sprintf(`
printf '%%s\n' "$@" > %q
cat > %q
echo '{"type":"step_start","sessionID":"ses_op_777"}'
echo '{"type":"text","sessionID":"ses_op_777","part":{"type":"text","text":"Opencode completed"}}'
`, argsFile, stdinFile))

	r := NewOpencodeRunner(OpencodeOptions{
		Bin:        fakeBin,
		Model:      "openai/gpt-5",
		Agent:      "build",
		Auto:       true,
		Standalone: true,
		ExtraArgs:  []string{"--thinking"},
	})

	lastMsgPath := filepath.Join(tmp, "opencode-last.txt")
	proc, err := r.Start(context.Background(), RunRequest{
		WorktreePath:    tmp,
		Prompt:          "Refactor module",
		LastMessagePath: lastMsgPath,
	})
	if err != nil {
		t.Fatalf("Opencode Start failed: %v", err)
	}
	res, err := proc.Wait()
	if err != nil {
		t.Fatalf("Opencode Wait failed: %v", err)
	}
	if res.SessionID != "ses_op_777" {
		t.Fatalf("SessionID = %q, want ses_op_777", res.SessionID)
	}
	if res.LastMessage != "Opencode completed" {
		t.Fatalf("LastMessage = %q, want Opencode completed", res.LastMessage)
	}

	rawArgs, _ := os.ReadFile(argsFile)
	gotArgs := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	assertNoDangerousFlags(t, gotArgs)
	wantArgs := []string{
		"run", "--format", "json", "--auto", "--standalone",
		"-m", "openai/gpt-5", "--agent", "build", "--thinking",
	}
	if strings.Join(gotArgs, "|") != strings.Join(wantArgs, "|") {
		t.Fatalf("opencode args = %v, want %v", gotArgs, wantArgs)
	}
	gotStdin, _ := os.ReadFile(stdinFile)
	if string(gotStdin) != "Refactor module" {
		t.Fatalf("opencode stdin = %q, want %q", string(gotStdin), "Refactor module")
	}

	// Resume
	proc2, err := r.Resume(context.Background(), "ses_op_777", RunRequest{
		WorktreePath: tmp,
		Prompt:       "Continue",
	})
	if err != nil {
		t.Fatalf("Opencode Resume failed: %v", err)
	}
	if _, err := proc2.Wait(); err != nil {
		t.Fatal(err)
	}
	rawArgs2, _ := os.ReadFile(argsFile)
	gotArgs2 := strings.Split(strings.TrimSpace(string(rawArgs2)), "\n")
	if !strings.Contains(strings.Join(gotArgs2, " "), "-s ses_op_777") {
		t.Fatalf("opencode resume args missing -s sessionID: %v", gotArgs2)
	}
	gotStdin2, _ := os.ReadFile(stdinFile)
	if string(gotStdin2) != "Continue" {
		t.Fatalf("opencode resume stdin = %q, want %q", string(gotStdin2), "Continue")
	}

	// Auto: false should omit --auto
	noAuto := NewOpencodeRunner(OpencodeOptions{Bin: fakeBin, Auto: false})
	proc3, err := noAuto.Start(context.Background(), RunRequest{WorktreePath: tmp, Prompt: "Hi"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proc3.Wait(); err != nil {
		t.Fatal(err)
	}
	rawArgs3, _ := os.ReadFile(argsFile)
	if strings.Contains(string(rawArgs3), "--auto") {
		t.Fatalf("did not expect --auto when Auto=false: %s", string(rawArgs3))
	}
}

func TestStopSignalEscalationAndProcessGroup(t *testing.T) {
	tmp := t.TempDir()
	readyFile := filepath.Join(tmp, "ready")
	childPIDFile := filepath.Join(tmp, "child.pid")
	sigLog := filepath.Join(tmp, "signals.log")

	// Script spawns a child process in the same PGID, traps SIGINT (ignoring it so Stop escalates to SIGTERM),
	// and logs received signals.
	fakeBin := writeFakeScript(t, tmp, "stubborn", fmt.Sprintf(`
set +e
trap 'echo SIGINT >> %q' INT
trap 'echo SIGTERM >> %q; exit 0' TERM
bash -c 'trap "" INT; sleep 60' &
echo $! > %q
touch %q
while true; do
  wait || true
done
`, sigLog, sigLog, childPIDFile, readyFile))

	r := NewAgyRunner(AgyOptions{Bin: fakeBin})
	proc, err := r.Start(context.Background(), RunRequest{
		WorktreePath: tmp,
		Prompt:       "wait",
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(readyFile); err != nil {
		t.Fatal("process did not become ready in time")
	}

	if err := proc.Stop(50 * time.Millisecond); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	res, err := proc.Wait()
	if err != nil {
		t.Fatalf("Wait failed: %v", err)
	}
	if !res.Stopped {
		t.Fatalf("expected Stopped=true, got %+v", res)
	}

	sigs, _ := os.ReadFile(sigLog)
	if !strings.Contains(string(sigs), "SIGINT") || !strings.Contains(string(sigs), "SIGTERM") {
		t.Fatalf("expected SIGINT then SIGTERM escalation, got:\n%s", string(sigs))
	}

	// Verify child process in PGID was also terminated.
	childPIDBytes, err := os.ReadFile(childPIDFile)
	if err == nil {
		var childPID int
		_, _ = fmt.Sscanf(strings.TrimSpace(string(childPIDBytes)), "%d", &childPID)
		if childPID > 0 {
			// Give OS a brief moment to reap the child process.
			for i := 0; i < 20; i++ {
				if err := syscall.Kill(childPID, 0); err != nil {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if err := syscall.Kill(childPID, 0); err == nil {
				_ = syscall.Kill(childPID, syscall.SIGKILL)
				t.Fatalf("child PID %d still alive after process-group Stop", childPID)
			}
		}
	}
}

func TestStopAfterExitAndNonZeroExitCode(t *testing.T) {
	tmp := t.TempDir()
	fakeBin := writeFakeScript(t, tmp, "failer", `
echo '{"type":"result","result":"Failed halfway","session_id":"s-fail"}'
exit 42
`)

	r := NewAgyRunner(AgyOptions{Bin: fakeBin})
	proc, err := r.Start(context.Background(), RunRequest{
		WorktreePath: tmp,
		Prompt:       "run",
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := proc.Wait()
	if err != nil {
		t.Fatalf("Wait returned unexpected error: %v", err)
	}
	if res.ExitCode != 42 {
		t.Fatalf("ExitCode = %d, want 42", res.ExitCode)
	}
	if res.Stopped {
		t.Fatal("expected Stopped=false on natural exit")
	}
	if res.LastMessage != "Failed halfway" {
		t.Fatalf("LastMessage = %q, want Failed halfway", res.LastMessage)
	}

	// Calling Stop after natural exit must be a no-op and keep Stopped=false.
	if err := proc.Stop(time.Second); err != nil {
		t.Fatalf("Stop after exit failed: %v", err)
	}
	if res.Stopped {
		t.Fatal("Stopped flipped to true after natural exit")
	}
}

func TestLargeJSONLLineAndContextCancel(t *testing.T) {
	tmp := t.TempDir()
	longText := strings.Repeat("x", 150*1024) // > 64KB bufio.Scanner default limit
	payload, err := json.Marshal(map[string]any{
		"type":       "result",
		"session_id": "s-large",
		"result":     longText,
	})
	if err != nil {
		t.Fatal(err)
	}
	jsonFile := filepath.Join(tmp, "large.jsonl")
	if err := os.WriteFile(jsonFile, append(payload, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}

	fakeBin := writeFakeScript(t, tmp, "large", fmt.Sprintf(`cat %q`, jsonFile))
	r := NewAgyRunner(AgyOptions{Bin: fakeBin})
	proc, err := r.Start(context.Background(), RunRequest{WorktreePath: tmp, Prompt: "big"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := proc.Wait()
	if err != nil {
		t.Fatalf("Wait failed on large line: %v", err)
	}
	if res.SessionID != "s-large" || len(res.LastMessage) != len(longText) {
		t.Fatalf("unexpected large line result: session=%q len=%d want=%d", res.SessionID, len(res.LastMessage), len(longText))
	}

	// Context cancellation stops process cleanly.
	ctx, cancel := context.WithCancel(context.Background())
	readyFile := filepath.Join(tmp, "ctx-ready")
	sleepBin := writeFakeScript(t, tmp, "sleeper", fmt.Sprintf(`
touch %q
sleep 30
`, readyFile))
	sr := NewAgyRunner(AgyOptions{Bin: sleepBin})
	sproc, err := sr.Start(ctx, RunRequest{WorktreePath: tmp, Prompt: "sleep"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	sres, err := sproc.Wait()
	if err != nil {
		t.Fatalf("Wait after cancel failed: %v", err)
	}
	if !sres.Stopped {
		t.Fatalf("expected Stopped=true after ctx cancel, got %+v", sres)
	}
}

func TestLiveCodexInjectAndSessionCallback(t *testing.T) {
	tmp := t.TempDir()
	// Test CodexRunner.Inject (`codex queue`).
	queueArgsFile := filepath.Join(tmp, "queue-args.txt")
	fakeCodex := writeFakeScript(t, tmp, "codex", fmt.Sprintf("printf '%%s\\n' \"$@\" > %q\n", queueArgsFile))
	cr := NewCodexRunner(CodexOptions{Bin: fakeCodex})
	if err := cr.Inject(context.Background(), "th-555", tmp, "stop touching db"); err != nil {
		t.Fatalf("Codex Inject failed: %v", err)
	}
	raw, _ := os.ReadFile(queueArgsFile)
	got := strings.Join(strings.Split(strings.TrimSpace(string(raw)), "\n"), " ")
	if got != fmt.Sprintf("queue --thread th-555 --message stop touching db -C %s", tmp) {
		t.Fatalf("unexpected codex queue args: %q", got)
	}

	// Test live OnSessionID callback fires while process is still running.
	liveBin := writeFakeScript(t, tmp, "agy-live", `
echo '{"conversation_id":"live-sid-99"}'
sleep 5
`)
	ar := NewAgyRunner(AgyOptions{Bin: liveBin})
	gotCh := make(chan string, 1)
	proc, err := ar.Start(context.Background(), RunRequest{
		WorktreePath: tmp,
		Prompt:       "hi",
		OnSessionID: func(sid string) {
			gotCh <- sid
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case sid := <-gotCh:
		if sid != "live-sid-99" {
			t.Fatalf("OnSessionID = %q, want live-sid-99", sid)
		}
	case <-time.After(3 * time.Second):
		_ = proc.Stop(time.Second)
		t.Fatal("timed out waiting for live OnSessionID")
	}
	if proc.SessionID() != "live-sid-99" {
		t.Fatalf("proc.SessionID() = %q, want live-sid-99", proc.SessionID())
	}
	_ = proc.Stop(time.Second)
	_, _ = proc.Wait()
}

func TestAgySpillFileCleanup(t *testing.T) {
	dir := t.TempDir()
	prompt := strings.Repeat("x", maxArgvPromptBytes+1)
	req := RunRequest{WorktreePath: dir, LogPath: filepath.Join(dir, "log"), Prompt: prompt}
	r := NewAgyRunner(AgyOptions{Bin: filepath.Join(dir, "missing")})
	if _, err := r.Start(context.Background(), req); err == nil {
		t.Fatal("missing binary succeeded")
	}
	check := func() {
		t.Helper()
		if files, err := filepath.Glob(filepath.Join(dir, "agy-prompt-*.md")); err != nil || len(files) != 0 {
			t.Fatalf("spill files = %v, %v", files, err)
		}
	}
	check()
	r = NewAgyRunner(AgyOptions{Bin: writeFakeScript(t, dir, "agy", "exit 0")})
	proc, err := r.Start(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proc.Wait(); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestRunnerAndCodexQueueEnvironment(t *testing.T) {
	t.Setenv("EDITOR", "vim")
	t.Setenv("VISUAL", "nano")
	t.Setenv("GIT_TERMINAL_PROMPT", "1")
	t.Setenv("FORGEJO_TOKEN", "secret")
	t.Setenv("MATRIX_ACCESS_TOKEN", "secret")
	t.Setenv("CUSTOM_FORGEJO_TOKEN", "secret")
	t.Setenv("OTHER", "keep")
	ctx := childenv.WithSecrets(context.Background(), " $CUSTOM_FORGEJO_TOKEN ")
	dir := t.TempDir()
	script := writeFakeScript(t, dir, "codex", `
test -z "${FORGEJO_TOKEN+x}${MATRIX_ACCESS_TOKEN+x}${CUSTOM_FORGEJO_TOKEN+x}"
test "$OTHER" = keep
test "$EDITOR" = false
test "$VISUAL" = false
test "$GIT_TERMINAL_PROMPT" = 0
if [ "${1:-}" != queue ]; then
	test "$DEARDEV_SOCKET" = /tmp/deardev.sock
	test "$DEARDEV_TASK_ID" = task-42
	test "$DEARDEV_TASK_TOKEN" = task-token
	test "$DEARDEV_REPO" = owner/repo
	test "$DEARDEV_ISSUE_URL" = https://forge.example/owner/repo/issues/42
fi
`)
	r := NewCodexRunner(CodexOptions{Bin: script})
	proc, err := r.Start(ctx, RunRequest{
		WorktreePath: dir,
		Prompt:       "test",
		ExtraEnv: []string{
			"FORGEJO_TOKEN=extra",
			"EDITOR=emacs",
			"DEARDEV_SOCKET=/tmp/deardev.sock",
			"DEARDEV_TASK_ID=task-42",
			"DEARDEV_TASK_TOKEN=task-token",
			"DEARDEV_REPO=owner/repo",
			"DEARDEV_ISSUE_URL=https://forge.example/owner/repo/issues/42",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proc.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := r.Inject(ctx, "thread", dir, "follow up"); err != nil {
		t.Fatal(err)
	}
}

func TestTriggerPrompts(t *testing.T) {
	issue := BuildIssueTriggerPrompt(IssueTriggerInput{
		Repo: "owner/repo", IssueNumber: 42, IssueURL: "https://forge.example/owner/repo/issues/42",
		Branch: "deardev/issue-42", BaseBranch: "main", WorktreePath: "/tmp/issue-42",
		Note: "  Keep the tests.\n    Preserve indentation.  ", AutoShutdownHint: "Shutdown is armed.",
	})
	freeform := BuildFreeformTriggerPrompt(FreeformTriggerInput{
		Repo: "owner/repo", Branch: "deardev/freeform", BaseBranch: "develop",
		WorktreePath: "/tmp/freeform", Goal: "Document setup.",
	})
	review := BuildReviewEventPrompt(10, "https://forge.example/owner/repo/pulls/10", "@alice")

	for _, tc := range []struct {
		name   string
		prompt string
		want   []string
	}{
		{"issue", issue, []string{
			"owner/repo", "Issue #42: https://forge.example/owner/repo/issues/42",
			"deardev/issue-42 (base main)", "/tmp/issue-42", "Keep the tests.\n    Preserve indentation.",
			"Shutdown is armed.", "deardev skill", "deardev fj", "deardev fj-api", "deardev fj-download",
			"deardev doc pull", "deardev mx send", "deardev mx ask", "deardev mx done", "deardev shutdown",
		}},
		{"freeform", freeform, []string{
			"owner/repo", "deardev/freeform (base develop)", "/tmp/freeform", "Document setup.",
			"deardev skill", "deardev fj", "deardev doc pull", "deardev mx ask", "deardev mx done", "deardev shutdown",
		}},
		{"review", review, []string{
			"PR #10", "https://forge.example/owner/repo/pulls/10", "REQUEST_CHANGES from @alice",
			"deardev skill", "deardev fj", "deardev fj-api", "deardev mx done", "deardev mx ask",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, want := range tc.want {
				if !strings.Contains(tc.prompt, want) {
					t.Errorf("prompt missing %q: %s", want, tc.prompt)
				}
			}
		})
	}
	if strings.Contains(BuildIssueTriggerPrompt(IssueTriggerInput{}), "Note:") || strings.Contains(review, "@@") {
		t.Fatal("unexpected optional note or doubled reviewer prefix")
	}
}

func TestPiStartAndResume(t *testing.T) {
	dir := t.TempDir()
	argsFile := filepath.Join(dir, "args")
	lastMessage := filepath.Join(dir, "last-message")
	bin := writeFakeScript(t, dir, "pi", fmt.Sprintf(`
printf '%%s\n' "$@" > %q
printf '%%s\n' '{"type":"session","id":"pi-session"}'
printf '%%s\n' '{"type":"message_update","assistantMessageEvent":{"type":"thinking_delta","delta":"hidden"}}'
printf '%%s\n' '{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"finished"}],"stopReason":"stop"}}'
`, argsFile))
	r := NewPiRunner(PiOptions{Bin: bin, Provider: "provider", Model: "model", Thinking: "low", ExtraArgs: []string{"--no-extensions"}})

	for _, prompt := range []string{"-leading-dash", "@leading-at"} {
		for _, resume := range []bool{false, true} {
			req := RunRequest{Prompt: prompt, LastMessagePath: lastMessage}
			var notified string
			req.OnSessionID = func(id string) { notified = id }
			var proc *RunningProcess
			var err error
			want := []string{"--mode", "json", "-p"}
			if resume {
				req.Model, req.Effort = "override", "high"
				proc, err = r.Resume(context.Background(), "pi-session", req)
				want = append(want, "--session-id", "pi-session", "--provider", "provider", "--model", "override", "--thinking", "high")
			} else {
				proc, err = r.Start(context.Background(), req)
				want = append(want, "--provider", "provider", "--model", "model", "--thinking", "low")
			}
			want = append(want, "--no-extensions", "--", prompt)
			if err != nil {
				t.Fatal(err)
			}
			if got := proc.WaitSessionID(time.Second); got != "pi-session" {
				t.Fatalf("live session ID = %q", got)
			}
			res, err := proc.Wait()
			if err != nil || res.ExitCode != 0 || res.SessionID != "pi-session" || notified != "pi-session" || res.LastMessage != "finished" {
				t.Fatalf("result = %+v, notified = %q, error = %v", res, notified, err)
			}
			for path, expected := range map[string]string{argsFile: strings.Join(want, "\n") + "\n", lastMessage: "finished"} {
				got, err := os.ReadFile(path)
				if err != nil || string(got) != expected {
					t.Fatalf("%s = %q, %v, want %q", path, got, err, expected)
				}
			}
		}
	}
	for _, sid := range []string{"", "  ", " --bad"} {
		if _, err := r.Resume(context.Background(), sid, RunRequest{Prompt: "test", SessionID: "fallback"}); err == nil {
			t.Errorf("accepted invalid session ID %q", sid)
		}
	}
	if _, err := r.Start(context.Background(), RunRequest{Prompt: "  "}); err == nil {
		t.Error("accepted empty start prompt")
	}
	if _, err := r.Resume(context.Background(), "pi-session", RunRequest{}); err == nil {
		t.Error("accepted empty resume prompt")
	}
}

func TestPiSpillsOversizedPrompt(t *testing.T) {
	dir := t.TempDir()
	logDir := filepath.Join(dir, "logs")
	bin := writeFakeScript(t, dir, "pi", fmt.Sprintf(`
test "$#" = 5
test "$4" = --
tick=$(printf "\140")
path=$(printf '%%s' "$5" | cut -d "$tick" -f 2)
test "$(dirname "$path")" = %q
test "$(wc -c < "$path")" -eq %d
test "$5" = "Read and follow the full task instructions in ${tick}$path${tick}."
`, logDir, maxArgvPromptBytes+1))
	req := RunRequest{Prompt: strings.Repeat("a", maxArgvPromptBytes+1), LogPath: filepath.Join(logDir, "agent.log")}
	proc, err := NewPiRunner(PiOptions{Bin: bin}).Start(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := proc.Wait(); err != nil || res.ExitCode != 0 {
		t.Fatalf("oversized run = %+v, %v", res, err)
	}
	if _, err := NewPiRunner(PiOptions{Bin: filepath.Join(dir, "missing")}).Start(context.Background(), req); err == nil {
		t.Fatal("expected launch error")
	}
	if files, err := filepath.Glob(filepath.Join(logDir, "pi-prompt-*")); err != nil || len(files) != 0 {
		t.Fatalf("prompt files left after run and launch failure: %v, %v", files, err)
	}
}

func TestPiJSONStream(t *testing.T) {
	p := newJSONStreamParser()
	p.parseLine(`{"type":"session","id":"pi-session"}`)
	p.parseLine(`{"type":"message_update","assistantMessageEvent":{"type":"thinking_delta","delta":"hidden"},"text":"also hidden"}`)
	p.parseLine(`{"type":"message_update","assistantMessageEvent":{"type":"toolcall_delta","delta":"hidden"}}`)
	p.parseLine(`{"type":"message_update","assistantMessageEvent":{"type":"toolcall_start","delta":"hidden"}}`)
	p.parseLine(`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"hello"}}`)
	p.parseLine(`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":" world"}}`)
	p.parseLine(`{"type":"message_end","message":{"role":"toolResult","content":[{"type":"text","text":"hidden"}],"stopReason":"error"}}`)
	if sid, msg := p.result(); sid != "pi-session" || msg != "hello world" || p.streamError != "" {
		t.Fatalf("stream result = %q, %q, error = %q", sid, msg, p.streamError)
	}
	p.parseLine(`{"type":"message_end","message":{"role":"assistant","content":[{"type":"thinking","thinking":"hidden"},{"type":"text","text":"final response"}],"stopReason":"error","errorMessage":"API rejected the request"}}`)
	if sid, msg := p.result(); sid != "pi-session" || msg != "final response" || p.streamError != "API rejected the request" {
		t.Fatalf("final stream result = %q, %q, error = %q", sid, msg, p.streamError)
	}
}

func TestPiStreamFailureDespiteZeroExitStatus(t *testing.T) {
	for _, tc := range []struct{ reason, message, want string }{
		{"error", "API rejected the request", "API rejected the request"},
		{"aborted", "", "aborted"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			bin := writeFakeScript(t, t.TempDir(), "pi", fmt.Sprintf(
				"printf '%%s\\n' '{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",\"stopReason\":%q,\"errorMessage\":%q}}'\n",
				tc.reason, tc.message,
			))
			proc, err := NewPiRunner(PiOptions{Bin: bin}).Start(context.Background(), RunRequest{Prompt: "test"})
			if err != nil {
				t.Fatal(err)
			}
			res, err := proc.Wait()
			if err == nil || !strings.Contains(err.Error(), tc.want) || res.ExitCode == 0 {
				t.Fatalf("result = %+v, error = %v, want failure containing %q", res, err, tc.want)
			}
		})
	}
}

func TestPiStoppedTurnIgnoresStreamAbort(t *testing.T) {
	bin := writeFakeScript(t, t.TempDir(), "pi", `
trap 'printf "%s\n" "{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",\"stopReason\":\"aborted\"}}"; exit 0' INT
printf '%s\n' '{"type":"session","id":"running"}'
# Keep the shell's wait for its child well below the one-second SIGINT grace period.
while true; do sleep 0.05; done
`)
	proc, err := NewPiRunner(PiOptions{Bin: bin}).Start(context.Background(), RunRequest{Prompt: "test"})
	if err != nil {
		t.Fatal(err)
	}
	sid := proc.WaitSessionID(time.Second)
	if err := proc.Stop(time.Second); err != nil {
		t.Fatal(err)
	}
	res, err := proc.Wait()
	if sid != "running" || err != nil || !res.Stopped || res.ExitCode != 0 {
		t.Fatalf("session = %q, result = %+v, error = %v", sid, res, err)
	}
}
