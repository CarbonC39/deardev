package runner

import (
	"context"
	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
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

func TestPromptBuildersEnglish(t *testing.T) {
	full := BuildInitialPrompt(InitialPromptInput{
		Repo:        "CarbonC/deardev",
		IssueNumber: 12,
		IssueTitle:  "Add runner package",
		IssueURL:    "https://github.com/CarbonC/deardev/issues/12",
		IssueBody:   "Please implement internal/runner cleanly.",
		Comments: []CommentContext{
			{ID: 101, Author: "alice", CreatedAt: "2026-12-01T00:00:00Z", Body: "Use Process Group SIGINT->SIGTERM->SIGKILL.", Role: "approved"},
			{ID: 100, Author: "bob", CreatedAt: "2026-11-30T23:00:00Z", Body: "Any constraints?"},
		},
		Branch:           "deardev/issue-12",
		BaseBranch:       "main",
		DocsManifestPath: ".deardev-docs/CONTEXT_MANIFEST.md",
		DocFiles:         []string{".deardev-docs/spec.md"},
		AutoShutdownHint: true,
	})

	for _, want := range []string{
		"CarbonC/deardev",
		"#12 Add runner package",
		"## Issue",
		"## Comments",
		"### @alice (approved)",
		"### @bob",
		"## Reference Docs",
		".deardev-docs/CONTEXT_MANIFEST.md",
		".deardev-docs/spec.md",
		"Do not commit `.deardev-docs`.",
		"## Instructions",
		"Closes #12",
		"`deardev/issue-12`",
		"`main`",
	} {
		if !strings.Contains(full, want) {
			t.Errorf("BuildInitialPrompt missing %q in:\n%s", want, full)
		}
	}
	if strings.Contains(full, "## Approved Plan") {
		t.Errorf("BuildInitialPrompt should not split ## Approved Plan:\n%s", full)
	}
	if strings.Contains(full, "deardev shutdown") {
		t.Errorf("BuildInitialPrompt should not nudge agent to run shutdown:\n%s", full)
	}

	minimal := BuildInitialPrompt(InitialPromptInput{
		Repo:       "CarbonC/deardev",
		Branch:     "feat/x",
		BaseBranch: "main",
	})
	for _, unwanted := range []string{
		"## Issue",
		"## Approved Plan",
		"## Comments",
		"## Reference Docs",
		"deardev shutdown",
	} {
		if strings.Contains(minimal, unwanted) {
			t.Errorf("minimal BuildInitialPrompt should omit %q:\n%s", unwanted, minimal)
		}
	}

	rework := BuildReworkPrompt(
		"deardev/issue-12",
		"main",
		[]ReviewCommentContext{
			{Author: "reviewer", Path: "internal/runner/runner.go", Line: 88, State: "CHANGES_REQUESTED", Body: "Handle ESRCH cleanly."},
		},
		"Please also add a test for resume.",
		[]string{".deardev-docs/review-notes.md"},
	)
	for _, want := range []string{
		"deardev/issue-12",
		"main",
		"## Review Feedback",
		"`internal/runner/runner.go:88` @reviewer: Handle ESRCH cleanly.",
		"## Additional Notes",
		"Please also add a test for resume.",
		"## New Reference Docs",
		".deardev-docs/review-notes.md",
	} {
		if !strings.Contains(rework, want) {
			t.Errorf("BuildReworkPrompt missing %q in:\n%s", want, rework)
		}
	}

	supWithDocs := BuildSupplementPrompt("steer", []string{"  Focus on unit tests first. ", "", "Avoid extra deps."}, []string{".deardev-docs/extra.txt"})
	wantWithDocs := "  Focus on unit tests first. \n\nAvoid extra deps.\n\n## New Reference Docs\n\n- `.deardev-docs/extra.txt`\n\nDo not commit `.deardev-docs`.\n"
	if supWithDocs != wantWithDocs {
		t.Errorf("BuildSupplementPrompt(steer, withDocs) =\n%q\nwant:\n%q", supWithDocs, wantWithDocs)
	}
	for _, kind := range []string{"append", "steer"} {
		supPlain := BuildSupplementPrompt(kind, []string{"  Keep changes minimal. ", "  ", "Add regression test.\n"}, nil)
		wantPlain := "  Keep changes minimal. \n\nAdd regression test.\n"
		if supPlain != wantPlain {
			t.Errorf("BuildSupplementPrompt(%s, noDocs) = %q, want %q", kind, supPlain, wantPlain)
		}
		for _, unwanted := range []string{"## Steering Update", "## Follow-up", "## Instructions", "## New Reference Docs"} {
			if strings.Contains(supPlain, unwanted) {
				t.Errorf("BuildSupplementPrompt(%s) should omit %q in:\n%s", kind, unwanted, supPlain)
			}
		}
	}
}

func TestBuildSupplementPromptVerbatim(t *testing.T) {
	codeBlock := "    func helper() int {\n        return 42\n    }\r\n\n"
	bulletList := "  - nested bullet\n    - deeper bullet\n"

	got := BuildSupplementPrompt("steer", []string{"", "   \t\r\n  ", codeBlock, " \n ", bulletList}, nil)
	want := "    func helper() int {\n        return 42\n    }\n\n  - nested bullet\n    - deeper bullet\n"
	if got != want {
		t.Fatalf("BuildSupplementPrompt verbatim =\n%q\nwant:\n%q", got, want)
	}

	if empty := BuildSupplementPrompt("append", []string{"", "   ", "\t\r\n"}, []string{"  "}); empty != "" {
		t.Fatalf("BuildSupplementPrompt(all whitespace) = %q, want empty", empty)
	}

	docsOnly := BuildSupplementPrompt("append", []string{"  \t\n"}, []string{".deardev-docs/spec.md"})
	wantDocsOnly := "## New Reference Docs\n\n- `.deardev-docs/spec.md`\n\nDo not commit `.deardev-docs`.\n"
	if docsOnly != wantDocsOnly {
		t.Fatalf("BuildSupplementPrompt(docsOnly) =\n%q\nwant:\n%q", docsOnly, wantDocsOnly)
	}

	fallback, err := RenderSupplementPromptSource(TemplateSpec{Body: "", Literal: true}, "steer", []string{codeBlock}, nil)
	if err != nil {
		t.Fatalf("RenderSupplementPromptSource(empty template): %v", err)
	}
	wantFallback := "    func helper() int {\n        return 42\n    }\n"
	if fallback != wantFallback {
		t.Fatalf("RenderSupplementPromptSource(empty template) =\n%q\nwant:\n%q", fallback, wantFallback)
	}

	custom, err := RenderSupplementPromptSource(TemplateSpec{Body: "Update ({{.Kind}}):\n{{.Content}}\nItem0:\n{{index .Contents 0}}", Literal: true}, "steer", []string{codeBlock, bulletList}, nil)
	if err != nil {
		t.Fatalf("RenderSupplementPromptSource(custom): %v", err)
	}
	wantCustom := "Update (steer):\n    func helper() int {\n        return 42\n    }\n\n  - nested bullet\n    - deeper bullet\nItem0:\n    func helper() int {\n        return 42\n    }\n"
	if custom != wantCustom {
		t.Fatalf("RenderSupplementPromptSource(custom) =\n%q\nwant:\n%q", custom, wantCustom)
	}
}

func TestUnifiedCommentsTemplatesAndFallback(t *testing.T) {
	in := InitialPromptInput{
		IssueTitle: "Unify comments",
		IssueBody:  "Handle all comment roles cleanly.",
		Comments: []CommentContext{
			{ID: 1, Author: "alice", Body: "Approved plan body", Role: "approved"},
			{ID: 2, Author: "bob", Body: "Regular discussion body"},
			{ID: 3, Author: "carol", Body: "Selected comment body", Role: "selected"},
			{ID: 4, Author: "", Body: "Anon selected body", Role: "selected"},
		},
	}

	out := BuildInitialPrompt(in)
	for _, want := range []string{
		"## Comments",
		"### @alice (approved)\nApproved plan body",
		"### @bob\nRegular discussion body",
		"### @carol (selected)\nSelected comment body",
		"### (selected)\nAnon selected body",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("BuildInitialPrompt missing %q in:\n%s", want, out)
		}
	}
	if strings.Contains(out, "## Approved Plan") {
		t.Errorf("unexpected ## Approved Plan in:\n%s", out)
	}

	renderedPlan, err := RenderInitialPromptSource(TemplateSpec{Body: "PLAN:\n{{.ApprovedPlan}}", Literal: true}, in)
	if err != nil {
		t.Fatalf("render ApprovedPlan: %v", err)
	}
	for _, want := range []string{"### @alice (approved)", "Approved plan body", "### @carol (selected)", "Selected comment body", "### (selected)", "Anon selected body"} {
		if !strings.Contains(renderedPlan, want) {
			t.Errorf("ApprovedPlan missing %q in:\n%s", want, renderedPlan)
		}
	}
	if strings.Contains(renderedPlan, "Regular discussion body") {
		t.Errorf("ApprovedPlan should exclude regular comments:\n%s", renderedPlan)
	}

	renderedGoal, err := RenderInitialPromptSource(TemplateSpec{Body: "{{.Goal}}", Literal: true}, in)
	if err != nil {
		t.Fatalf("render Goal: %v", err)
	}
	for _, body := range []string{"Approved plan body", "Regular discussion body", "Selected comment body", "Anon selected body"} {
		if count := strings.Count(renderedGoal, body); count != 1 {
			t.Errorf("Goal should contain %q once, got %d in:\n%s", body, count, renderedGoal)
		}
	}

	// Backwards-compatible fallback when Comments is empty: deduplicates by non-zero ID
	// and preserves approved role without duplicating in Goal or BuildInitialPrompt.
	legacy := InitialPromptInput{
		IssueTitle: "Legacy fallback",
		IssueBody:  "Body",
		SolutionComments: []CommentContext{
			{ID: 10, Author: "alice", Body: "Pinned solution"},
		},
		AllComments: []CommentContext{
			{ID: 10, Author: "alice", Body: "Pinned solution"},
			{ID: 11, Author: "bob", Body: "Extra note"},
			{ID: 0, Author: "anon", Body: "Zero ID one"},
			{ID: 0, Author: "anon", Body: "Zero ID two"},
		},
	}
	legacyPrompt := BuildInitialPrompt(legacy)
	if strings.Count(legacyPrompt, "Pinned solution") != 1 {
		t.Fatalf("expected Pinned solution once in legacy prompt:\n%s", legacyPrompt)
	}
	if !strings.Contains(legacyPrompt, "### @alice (approved)") || !strings.Contains(legacyPrompt, "### @bob\nExtra note") {
		t.Fatalf("unexpected legacy prompt comments:\n%s", legacyPrompt)
	}
	if !strings.Contains(legacyPrompt, "Zero ID one") || !strings.Contains(legacyPrompt, "Zero ID two") {
		t.Fatalf("zero-ID comments should not be deduplicated:\n%s", legacyPrompt)
	}
	legacyGoal, err := RenderInitialPromptSource(TemplateSpec{Body: "{{.Goal}}", Literal: true}, legacy)
	if err != nil {
		t.Fatalf("render legacy Goal: %v", err)
	}
	if strings.Count(legacyGoal, "Pinned solution") != 1 {
		t.Fatalf("expected Pinned solution once in legacy Goal:\n%s", legacyGoal)
	}

	// Custom supplement template still receives Kind.
	supTmpl, err := RenderSupplementPromptSource(TemplateSpec{Body: "{{.Kind}}: {{.Content}}", Literal: true}, "steer", []string{"Focus"}, nil)
	if err != nil || supTmpl != "steer: Focus\n" {
		t.Fatalf("RenderSupplementPromptSource = %q, %v", supTmpl, err)
	}
}

func TestCustomPromptTemplatesAndLiveCodexInject(t *testing.T) {
	tmp := t.TempDir()
	tmplFile := filepath.Join(tmp, "foreman.tmpl")
	if err := os.WriteFile(tmplFile, []byte("你是包工头，工作目录={{.WorktreePath}}，文档={{.Docs}}，目标={{.Goal}}"), 0o644); err != nil {
		t.Fatal(err)
	}

	rendered, err := RenderInitialPrompt(tmplFile, InitialPromptInput{
		Repo:         "cc/demo",
		IssueNumber:  9,
		IssueTitle:   "Refactor auth",
		IssueBody:    "Split token logic.",
		Branch:       "deardev/issue-9",
		BaseBranch:   "main",
		WorktreePath: "/tmp/wt-9",
		DocFiles:     []string{".deardev-docs/spec.md"},
	})
	if err != nil {
		t.Fatalf("RenderInitialPrompt(file): %v", err)
	}
	for _, want := range []string{"你是包工头", "工作目录=/tmp/wt-9", "文档=.deardev-docs/spec.md", "Refactor auth", "Split token logic."} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("rendered template missing %q:\n%s", want, rendered)
		}
	}

	if err := ValidateTemplate(tmplFile); err != nil {
		t.Fatalf("ValidateTemplate(valid): %v", err)
	}
	if err := ValidateTemplate("broken {{.Unclosed"); err == nil {
		t.Fatal("expected error for invalid template syntax")
	}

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

func TestTemplateSourceRejectsUnsafeFiles(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, "blocked.tmpl")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	oversized := filepath.Join(dir, "large.tmpl")
	if err := os.WriteFile(oversized, make([]byte, (1<<20)+1), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{dir, fifo, oversized} {
		if _, err := LoadTemplateSource(path); err == nil {
			t.Errorf("read invalid template %q", path)
		}
	}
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

func TestRunnerAndCodexQueueFilterDaemonCredentials(t *testing.T) {
	t.Setenv("FORGEJO_TOKEN", "secret")
	t.Setenv("MATRIX_ACCESS_TOKEN", "secret")
	t.Setenv("CUSTOM_FORGEJO_TOKEN", "secret")
	t.Setenv("OTHER", "keep")
	ctx := childenv.WithSecrets(context.Background(), " $CUSTOM_FORGEJO_TOKEN ")
	dir := t.TempDir()
	script := writeFakeScript(t, dir, "codex", `
test -z "${FORGEJO_TOKEN+x}${MATRIX_ACCESS_TOKEN+x}${CUSTOM_FORGEJO_TOKEN+x}"
test "$OTHER" = keep
`)
	r := NewCodexRunner(CodexOptions{Bin: script})
	proc, err := r.Start(ctx, RunRequest{WorktreePath: dir, Prompt: "test", ExtraEnv: []string{"FORGEJO_TOKEN=extra"}})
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

func TestDispatchNoteAndLiteralTemplates(t *testing.T) {
	in := InitialPromptInput{IssueTitle: "Fix tests", Note: "  Keep changes small\n    preserve indentation  "}
	note := "Keep changes small\n    preserve indentation"
	for _, tc := range []struct{ template, want string }{
		{"", "Issue: Fix tests\n\n" + note + "\n\n## Instructions"},
		{"README.md", "README.md\n\n" + note + "\n"},
		{"{{.Note}}\n{{.Goal}}", note + "\nFix tests\n"},
		{"{{.DefaultPrompt}}", "Issue: Fix tests\n\n" + note + "\n\n## Instructions"},
		{"{{if .Note}} {{end}}{{.Goal}}", "Fix tests\n\n" + note + "\n"},
	} {
		got, err := RenderInitialPromptSource(TemplateSpec{Body: tc.template, Literal: true}, in)
		if err != nil || !strings.HasPrefix(got, tc.want) || strings.Count(got, note) != 1 || strings.Contains(got, "## Dispatch Note") {
			t.Errorf("%q rendered %q, %v", tc.template, got, err)
		}
	}
}

func TestValidateTemplateForKind(t *testing.T) {
	for kind, body := range map[string]string{"initial": "README.md", "rework": "{{(index .ReviewItems 0).Body}}", "supplement": "{{index .Contents 0}}"} {
		if err := ValidateTemplateForKind(kind, body, true); err != nil {
			t.Errorf("%s: %v", kind, err)
		}
	}
	for _, tc := range []struct{ kind, body string }{
		{"invalid", "hello"},
		{"initial", "{{.Reviews}}"},
		{"rework", "{{if .Note}}{{.Unknown}}{{end}}"},
		{"supplement", "{{if not .Content}}text{{end}}"},
		{"initial", `{{printf "%1100000s" "x"}}`},
		{"initial", `{{define "r"}}{{template "r"}}{{end}}{{template "r"}}`},
		{"initial", `{{printf "%*s" 100 "x"}}`},
	} {
		if err := ValidateTemplateForKind(tc.kind, tc.body, true); err == nil {
			t.Errorf("accepted invalid %s template %q", tc.kind, tc.body)
		}
	}
}
