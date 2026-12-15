package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"forge.lomia.uk/CarbonC/deardev/internal/config"
	"forge.lomia.uk/CarbonC/deardev/internal/docs"
	"forge.lomia.uk/CarbonC/deardev/internal/forgejo"
	"forge.lomia.uk/CarbonC/deardev/internal/ipc"
	"forge.lomia.uk/CarbonC/deardev/internal/matrix"
	"forge.lomia.uk/CarbonC/deardev/internal/power"
	"forge.lomia.uk/CarbonC/deardev/internal/runner"
	"forge.lomia.uk/CarbonC/deardev/internal/store"
)

type mockRclone struct{}

func (mockRclone) Run(ctx context.Context, name string, args ...string) ([]byte, []byte, error) {
	// args: backend copyid --drive-export-formats <fmt> -- gdrive: <fileID> <tempSubDir>/
	if len(args) >= 8 && args[0] == "backend" && args[1] == "copyid" {
		destDir := args[7]
		if !strings.HasSuffix(destDir, "/") {
			return nil, []byte("missing trailing slash"), fmt.Errorf("missing trailing slash: %q", destDir)
		}
		if err := os.WriteFile(filepath.Join(destDir, "plan.md"), []byte("# Implementation Plan\nDo the thing cleanly.\n"), 0o644); err != nil {
			return nil, nil, err
		}
		return nil, nil, nil
	}
	return nil, []byte("unexpected rclone args"), fmt.Errorf("unexpected args: %v", args)
}

func initTestGitRepo(t *testing.T) (bareOrigin, localClone string) {
	t.Helper()
	base := t.TempDir()
	bareOrigin = filepath.Join(base, "origin.git")
	localClone = filepath.Join(base, "repo")

	runGit := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
		}
	}

	if err := os.MkdirAll(bareOrigin, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(bareOrigin, "init", "--bare", "--initial-branch=main")
	runGit(base, "clone", bareOrigin, localClone)
	if err := os.WriteFile(filepath.Join(localClone, "README.md"), []byte("# demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(localClone, "add", "README.md")
	runGit(localClone, "commit", "-m", "initial")
	runGit(localClone, "push", "-u", "origin", "main")
	return bareOrigin, localClone
}

func writeFakeAgyScript(t *testing.T, captureFile string) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "fake-agy.sh")
	body := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
printf "ARGS: %%s\n" "$*" >> %q
echo '{"conversation_id":"conv-123","text":"Implemented changes and verified."}'
# Make a real git commit in the worktree
echo "change $(date +%%s%%N)" >> work.txt
git config user.name "Agent"
git config user.email "agent@example.com"
git add work.txt
git commit -m "agent commit" >/dev/null
`, captureFile)
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func TestOrchestratorEndToEnd_RocketReaction_PRFallback_And_RequestChangesRework(t *testing.T) {
	_, localRepo := initTestGitRepo(t)
	tmpData := t.TempDir()
	captureFile := filepath.Join(tmpData, "agy-calls.txt")
	fakeAgy := writeFakeAgyScript(t, captureFile)

	var mu sync.Mutex
	prCreated := false
	prNumber := 0
	var prReviews []map[string]any
	var matrixMsgs []string

	fjSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues/42":
			// Blank issue body except a ## 备忘 memo section!
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":       42,
				"number":   42,
				"title":    "Fix auth race",
				"body":     "## 备忘\njust my private scratchpad note\n",
				"state":    "open",
				"html_url": "https://forge.test/cc/demo/issues/42",
				"user":     map[string]any{"username": "cc"},
			})
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues/43":
			// Completely empty issue with no comments (should be rejected by empty-context guard)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":       43,
				"number":   43,
				"title":    "Blank memo only",
				"body":     "## Memo\nnothing actionable here",
				"state":    "open",
				"html_url": "https://forge.test/cc/demo/issues/43",
				"user":     map[string]any{"username": "cc"},
			})
		case r.Method == "GET" && (r.URL.Path == "/api/v1/repos/cc/demo/issues/42/assets" || r.URL.Path == "/api/v1/repos/cc/demo/issues/43/assets"):
			_, _ = w.Write([]byte("[]"))
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues/43/comments":
			_, _ = w.Write([]byte("[]"))
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues/42/comments":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"id": 100, "body": "random memo comment", "user": map[string]any{"username": "cc"}, "created_at": time.Now().UTC()},
				{"id": 101, "body": "Approved plan: https://docs.google.com/document/d/1AbCdEfGhIjKlMn/edit", "user": map[string]any{"username": "other"}, "created_at": time.Now().UTC()},
			})
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues/comments/100/reactions":
			_, _ = w.Write([]byte("[]"))
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues/comments/101/reactions":
			// Allowed user `cc` reacted with rocket on collaborator's solution comment!
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"user": map[string]any{"username": "cc"}, "content": "rocket"},
			})
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues/comments/101/assets":
			_, _ = w.Write([]byte("[]"))
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/pulls":
			if !prCreated {
				_, _ = w.Write([]byte("[]"))
			} else {
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{"number": prNumber, "state": "open", "html_url": "https://forge.test/cc/demo/pulls/7", "head": map[string]any{"ref": "deardev/issue-42-fix-auth-race"}, "base": map[string]any{"ref": "main"}},
				})
			}
		case r.Method == "POST" && r.URL.Path == "/api/v1/repos/cc/demo/pulls":
			prCreated = true
			prNumber = 7
			_ = json.NewEncoder(w).Encode(map[string]any{
				"number":   prNumber,
				"html_url": "https://forge.test/cc/demo/pulls/7",
				"head":     map[string]any{"ref": "deardev/issue-42-fix-auth-race"},
			})
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/pulls/7":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"number":   7,
				"state":    "open",
				"merged":   false,
				"html_url": "https://forge.test/cc/demo/pulls/7",
				"head":     map[string]any{"ref": "deardev/issue-42-fix-auth-race"},
				"base":     map[string]any{"ref": "main"},
			})
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/pulls/7/reviews":
			_ = json.NewEncoder(w).Encode(prReviews)
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/pulls/7/reviews/501/comments":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"id": 9001, "user": map[string]any{"username": "cc"}, "path": "work.txt", "line": 1, "body": "Please add a unit test."},
			})
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues":
			_, _ = w.Write([]byte("[]"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer fjSrv.Close()

	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PUT" && strings.Contains(r.URL.Path, "/send/m.room.message/") {
			var payload map[string]any
			_ = json.NewDecoder(r.Body).Decode(&payload)
			mu.Lock()
			if body, ok := payload["body"].(string); ok {
				matrixMsgs = append(matrixMsgs, body)
			}
			mu.Unlock()
			_, _ = w.Write([]byte(`{"event_id":"$evt1"}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mxSrv.Close()

	boolTrue := true
	cfg := &config.Config{
		DataDir:            tmpData,
		SocketPath:         filepath.Join(tmpData, "deardev.sock"),
		MaxConcurrentTasks: 2,
		DefaultAgent:       "agy",
		Forgejo: config.ForgejoConfig{
			URL:                fjSrv.URL,
			AllowedAuthors:     []string{"cc"},
			TriggerLabel:       "ai",
			RemoveTriggerLabel: &boolTrue,
			SolutionReaction:   "rocket",
			IgnoreSections:     []string{"Memo", "备忘"},
		},
		Docs: config.DocsConfig{
			RcloneBin:    "rclone",
			GDriveRemote: "gdrive",
			ExportFormat: "md",
		},
		Matrix: config.MatrixConfig{
			Enabled:       true,
			HomeserverURL: mxSrv.URL,
			AccessToken:   "test-token",
			RoomID:        "!ops:test",
			AllowedUsers:  []string{"@cc:test"},
		},
		Repos: []config.RepoConfig{
			{
				Alias:        "demo",
				Name:         "cc/demo",
				LocalPath:    localRepo,
				DefaultBase:  "main",
				DefaultAgent: "agy",
				BranchPrefix: "deardev",
				AutoCreatePR: &boolTrue,
			},
		},
	}

	st, err := store.Open(filepath.Join(tmpData, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	fetcher := docs.NewFetcher("rclone", "gdrive", "md")
	fetcher.SetRunner(mockRclone{})

	reg := runner.NewRegistry(runner.NewAgyRunner(runner.AgyOptions{Bin: fakeAgy, Mode: "auto"}))
	pwr := power.NewGuard(power.Options{Enabled: true, GracePeriod: 50 * time.Millisecond}, nil, nil)

	orch, err := New(Options{
		Config:  cfg,
		Store:   st,
		Forgejo: forgejo.NewClient(fjSrv.URL, "tok"),
		Docs:    fetcher,
		Runners: reg,
		Matrix:  matrix.NewClient(mxSrv.URL, "mxtok", "!ops:test", []string{"@cc:test"}),
		Power:   pwr,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// 1. Empty-context safety guard rejects issue #43 (only has ## Memo, no rocket comment).
	if _, err := orch.RunTask(ctx, ipc.RunTaskRequest{Repo: "demo", IssueNumber: 43}); err == nil {
		t.Fatalf("expected empty-context error for issue #43, got nil")
	}

	// 2. Dispatch issue #42 (blank body except ## 备忘 + 🚀 reaction on comment #101 with Google Doc URL).
	resp, err := orch.RunTask(ctx, ipc.RunTaskRequest{Repo: "demo", IssueNumber: 42, Note: "Keep the patch small"})
	if err != nil {
		t.Fatalf("RunTask #42 failed: %v", err)
	}
	if !strings.Contains(resp.Message, "1 docs") {
		t.Fatalf("expected 1 doc attached in response, got %q", resp.Message)
	}

	// Wait for execution to reach review status.
	waitForStatus(t, st, resp.TaskID, store.StatusReview, 10*time.Second)

	task, err := st.GetTask(ctx, resp.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	if task.SessionID != "conv-123" {
		t.Fatalf("expected captured session_id conv-123, got %q", task.SessionID)
	}
	if task.PRNumber != 7 || task.PRURL == "" {
		t.Fatalf("expected fallback PR #7 created, got PRNumber=%d PRURL=%q", task.PRNumber, task.PRURL)
	}

	// Verify the prompt excluded ## 备忘 and random memo comment #100, and included comment #101 & docs manifest.
	prompts, _ := filepath.Glob(filepath.Join(cfg.TaskDir(resp.TaskID), "prompt-initial-*.md"))
	if len(prompts) == 0 {
		t.Fatalf("expected saved initial prompt file")
	}
	promptBytes, _ := os.ReadFile(prompts[0])
	promptStr := string(promptBytes)
	if task.DispatchNote != "Keep the patch small" || !strings.Contains(promptStr, "Keep the patch small\n\n## Instructions") {
		t.Fatalf("dispatch note not persisted and rendered: %q, %q", task.DispatchNote, promptStr)
	}
	if strings.Contains(promptStr, "private scratchpad note") || strings.Contains(promptStr, "random memo comment") {
		t.Fatalf("memo content leaked into prompt:\n%s", promptStr)
	}
	if !strings.Contains(promptStr, "## Approved Plan") || !strings.Contains(promptStr, ".deardev-docs/plan.md") {
		t.Fatalf("expected approved plan and plan.md in prompt:\n%s", promptStr)
	}

	// 3. Simulate Forgejo native PR REQUEST_CHANGES review -> PollForgejoOnce triggers automatic rework resuming conv-123!
	mu.Lock()
	prReviews = []map[string]any{
		{"id": 501, "user": map[string]any{"username": "cc"}, "state": "REQUEST_CHANGES", "body": "Needs tests"},
	}
	mu.Unlock()

	orch.PollForgejoOnce(ctx)
	// Wait for rework run to finish (wait until agy-calls.txt has 2 invocations).
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		raw, _ := os.ReadFile(captureFile)
		if strings.Count(string(raw), "ARGS:") >= 2 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	waitForStatus(t, st, resp.TaskID, store.StatusReview, 10*time.Second)

	callsRaw, _ := os.ReadFile(captureFile)
	if !strings.Contains(string(callsRaw), "-r conv-123") {
		t.Fatalf("expected rework to resume session conv-123, got calls:\n%s", string(callsRaw))
	}

	// 4. Verify Matrix notifications were delivered.
	mu.Lock()
	gotMsgs := append([]string(nil), matrixMsgs...)
	mu.Unlock()
	if len(gotMsgs) < 2 {
		t.Fatalf("expected Matrix start and completion notifications, got %v", gotMsgs)
	}

	// 5. Cleanup worktree cleanly.
	if _, err := orch.CleanupTask(ctx, resp.TaskID); err != nil {
		t.Fatalf("CleanupTask failed: %v", err)
	}
	if _, err := os.Stat(task.WorktreePath); !os.IsNotExist(err) {
		t.Fatalf("expected worktree %s to be removed", task.WorktreePath)
	}
}

func waitForStatus(t *testing.T, st *store.Store, taskID, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		task, err := st.GetTask(context.Background(), taskID)
		if err == nil && task.Status == want {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	task, _ := st.GetTask(context.Background(), taskID)
	t.Fatalf("timed out waiting for task %s status=%s (last=%+v)", taskID, want, task)
}

func TestPollTriggerLabelColdStartAndFailurePreservesLabel(t *testing.T) {
	_, localRepo := initTestGitRepo(t)
	tmpData := t.TempDir()

	// Fake agy script: fails with exit code 2 for issue #11, succeeds for #12.
	fakeAgy := filepath.Join(tmpData, "fake-agy-cond.sh")
	script := `#!/usr/bin/env bash
set -euo pipefail
if [[ "${DEARDEV_TASK_ID:-}" == *"-11" ]]; then
  echo "simulated runner error" >&2
  exit 2
fi
echo '{"conversation_id":"conv-ok","text":"Done."}'
echo "ok" >> work.txt
git config user.name "Agent"
git config user.email "agent@example.com"
git add work.txt
git commit -m "ok" >/dev/null
`
	if err := os.WriteFile(fakeAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	labeledIssues := []int{10} // #10 pre-exists before daemon cold start!
	removedLabels := map[int]int{}

	fjSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues":
			var list []map[string]any
			for _, num := range labeledIssues {
				list = append(list, map[string]any{
					"id":       num,
					"number":   num,
					"title":    fmt.Sprintf("Issue %d", num),
					"body":     fmt.Sprintf("Implement issue %d", num),
					"state":    "open",
					"html_url": fmt.Sprintf("https://forge.test/cc/demo/issues/%d", num),
					"user":     map[string]any{"username": "cc"},
					"labels":   []map[string]any{{"id": 9, "name": "ai"}},
				})
			}
			_ = json.NewEncoder(w).Encode(list)
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/api/v1/repos/cc/demo/issues/") &&
			!strings.Contains(r.URL.Path, "/assets") && !strings.Contains(r.URL.Path, "/comments"):
			var num int
			_, _ = fmt.Sscanf(r.URL.Path, "/api/v1/repos/cc/demo/issues/%d", &num)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":       num,
				"number":   num,
				"title":    fmt.Sprintf("Issue %d", num),
				"body":     fmt.Sprintf("Implement issue %d", num),
				"state":    "open",
				"html_url": fmt.Sprintf("https://forge.test/cc/demo/issues/%d", num),
				"user":     map[string]any{"username": "cc"},
				"labels":   []map[string]any{{"id": 9, "name": "ai"}},
			})
		case r.Method == "DELETE" && strings.Contains(r.URL.Path, "/labels/"):
			var num int
			_, _ = fmt.Sscanf(r.URL.Path, "/api/v1/repos/cc/demo/issues/%d/labels/", &num)
			removedLabels[num]++
			w.WriteHeader(http.StatusNoContent)
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/pulls/99":
			_ = json.NewEncoder(w).Encode(map[string]any{"number": 99, "state": "open", "merged": false, "html_url": "https://forge.test/cc/demo/pulls/99"})
		case r.Method == "GET" && (strings.HasSuffix(r.URL.Path, "/assets") || strings.HasSuffix(r.URL.Path, "/comments") || strings.HasSuffix(r.URL.Path, "/pulls") || strings.HasSuffix(r.URL.Path, "/reviews")):
			_, _ = w.Write([]byte("[]"))
		case r.Method == "POST" && r.URL.Path == "/api/v1/repos/cc/demo/pulls":
			_ = json.NewEncoder(w).Encode(map[string]any{"number": 99, "html_url": "https://forge.test/cc/demo/pulls/99"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer fjSrv.Close()

	boolTrue := true
	cfg := &config.Config{
		DataDir:            tmpData,
		SocketPath:         filepath.Join(tmpData, "deardev.sock"),
		MaxConcurrentTasks: 2,
		DefaultAgent:       "agy",
		Forgejo: config.ForgejoConfig{
			URL:                fjSrv.URL,
			AllowedAuthors:     []string{"cc"},
			TriggerLabel:       "ai",
			RemoveTriggerLabel: &boolTrue,
			SolutionReaction:   "rocket",
		},
		Repos: []config.RepoConfig{
			{
				Alias:        "demo",
				Name:         "cc/demo",
				LocalPath:    localRepo,
				DefaultBase:  "main",
				DefaultAgent: "agy",
				BranchPrefix: "deardev",
				AutoCreatePR: &boolTrue,
			},
		},
	}

	st, err := store.Open(filepath.Join(tmpData, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	reg := runner.NewRegistry(runner.NewAgyRunner(runner.AgyOptions{Bin: fakeAgy, Mode: "auto"}))
	orch, err := New(Options{
		Config:  cfg,
		Store:   st,
		Forgejo: forgejo.NewClient(fjSrv.URL, "tok"),
		Runners: reg,
		Power:   power.NewGuard(power.Options{Enabled: false}, nil, nil),
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// 1. Cold start: pre-existing labeled issue #10 MUST NOT be dispatched and label MUST NOT be removed.
	orch.PollForgejoOnce(ctx)
	if _, err := st.GetTask(ctx, store.MakeTaskID("cc/demo", 10)); err == nil {
		t.Fatalf("cold start should NOT dispatch pre-existing labeled issue #10")
	}
	mu.Lock()
	if removedLabels[10] != 0 {
		t.Fatalf("cold start should NOT remove label from #10")
	}
	// 2. Newly add label to #11 (which exits with code 2).
	labeledIssues = []int{10, 11}
	mu.Unlock()

	orch.PollForgejoOnce(ctx)
	id11 := store.MakeTaskID("cc/demo", 11)
	waitForStatus(t, st, id11, store.StatusFailed, 10*time.Second)

	mu.Lock()
	if removedLabels[11] != 0 {
		t.Fatalf("failed task #11 MUST NOT have its trigger label removed, got %d removals", removedLabels[11])
	}
	mu.Unlock()

	// 3. Subsequent poll while #11 still carries label MUST NOT re-trigger it.
	orch.PollForgejoOnce(ctx)
	time.Sleep(150 * time.Millisecond)
	t11, _ := st.GetTask(ctx, id11)
	if t11.Status != store.StatusFailed {
		t.Fatalf("expected #11 to stay failed without loop re-trigger, got %s", t11.Status)
	}

	// 4. Newly add label to #12 (which succeeds) -> label SHOULD be removed after success.
	mu.Lock()
	labeledIssues = []int{10, 11, 12}
	mu.Unlock()

	orch.PollForgejoOnce(ctx)
	id12 := store.MakeTaskID("cc/demo", 12)
	waitForStatus(t, st, id12, store.StatusReview, 10*time.Second)

	mu.Lock()
	defer mu.Unlock()
	if removedLabels[12] != 1 {
		t.Fatalf("expected trigger label removed once after #12 succeeded, got %d", removedLabels[12])
	}
}

func TestLabelTemplates_ImmediateAppend_And_ShutdownAfterTask(t *testing.T) {
	_, localRepo := initTestGitRepo(t)
	tmpData := t.TempDir()
	tmplPath := filepath.Join(tmpData, "foreman.tmpl")
	if err := os.WriteFile(tmplPath, []byte("FOREMAN_CUSTOM|{{.IssueTitle}}|{{.Goal}}"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Fake agy: turn 1 sleeps after emitting conversation_id (so AppendTask can interrupt it immediately);
	// turn 2 (-r conv-fast) commits and exits cleanly.
	callsFile := filepath.Join(tmpData, "calls.txt")
	fakeAgy := filepath.Join(tmpData, "fake-agy-append.sh")
	script := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
printf "CALL: %%s\n" "$*" >> %q
if [[ "$*" != *"-r conv-fast"* ]]; then
  echo '{"conversation_id":"conv-fast"}'
  trap 'exit 0' INT
  sleep 30 &
  wait $! || true
  exit 0
fi
echo '{"conversation_id":"conv-fast","text":"Applied supplement and finished."}'
echo "done" >> work.txt
git config user.name "Agent"
git config user.email "agent@example.com"
git add work.txt
git commit -m "done" >/dev/null
`, callsFile)
	if err := os.WriteFile(fakeAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	hasForemanLabel := false
	removedForeman := 0

	fjSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues":
			lbl := r.URL.Query().Get("labels")
			if lbl == "ai:foreman" && hasForemanLabel {
				_ = json.NewEncoder(w).Encode([]map[string]any{{
					"id": 50, "number": 50, "title": "Build widget", "body": "Ship widget cleanly.",
					"state": "open", "html_url": "https://forge.test/cc/demo/issues/50",
					"user":   map[string]any{"username": "cc"},
					"labels": []map[string]any{{"id": 77, "name": "ai:foreman"}},
				}})
				return
			}
			_, _ = w.Write([]byte("[]"))
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues/50":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 50, "number": 50, "title": "Build widget", "body": "Ship widget cleanly.",
				"state": "open", "html_url": "https://forge.test/cc/demo/issues/50",
				"user":   map[string]any{"username": "cc"},
				"labels": []map[string]any{{"id": 77, "name": "ai:foreman"}},
			})
		case r.Method == "DELETE" && r.URL.Path == "/api/v1/repos/cc/demo/issues/50/labels/77":
			removedForeman++
			hasForemanLabel = false
			w.WriteHeader(http.StatusNoContent)
		case r.Method == "POST" && r.URL.Path == "/api/v1/repos/cc/demo/pulls":
			_ = json.NewEncoder(w).Encode(map[string]any{"number": 51, "html_url": "https://forge.test/cc/demo/pulls/51"})
		case r.Method == "GET" && (strings.HasSuffix(r.URL.Path, "/assets") || strings.HasSuffix(r.URL.Path, "/comments") || strings.HasSuffix(r.URL.Path, "/pulls") || strings.HasSuffix(r.URL.Path, "/reviews")):
			_, _ = w.Write([]byte("[]"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer fjSrv.Close()

	boolTrue := true
	cfg := &config.Config{
		DataDir:            tmpData,
		SocketPath:         filepath.Join(tmpData, "deardev.sock"),
		MaxConcurrentTasks: 2,
		DefaultAgent:       "agy",
		Forgejo: config.ForgejoConfig{
			URL:                fjSrv.URL,
			AllowedAuthors:     []string{"cc"},
			TriggerLabel:       "ai",
			LabelTemplates:     map[string]string{"ai:foreman": "foreman"},
			RemoveTriggerLabel: &boolTrue,
			SolutionReaction:   "rocket",
		},
		Prompts: config.PromptsConfig{
			Presets: map[string]string{"foreman": tmplPath},
		},
		Repos: []config.RepoConfig{{
			Alias:        "demo",
			Name:         "cc/demo",
			LocalPath:    localRepo,
			DefaultBase:  "main",
			DefaultAgent: "agy",
			BranchPrefix: "deardev",
			AutoCreatePR: &boolTrue,
		}},
	}

	st, err := store.Open(filepath.Join(tmpData, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	pwr := power.NewGuard(power.Options{Enabled: true, GracePeriod: 5 * time.Second}, nil, nil)
	defer pwr.Close()

	orch, err := New(Options{
		Config:  cfg,
		Store:   st,
		Forgejo: forgejo.NewClient(fjSrv.URL, "tok"),
		Runners: runner.NewRegistry(runner.NewAgyRunner(runner.AgyOptions{Bin: fakeAgy, Mode: "auto"})),
		Power:   pwr,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	// Cold-start baseline (empty).
	orch.PollForgejoOnce(ctx)

	// Apply `ai:foreman` label on Forgejo and poll.
	mu.Lock()
	hasForemanLabel = true
	mu.Unlock()
	orch.PollForgejoOnce(ctx)

	taskID := store.MakeTaskID("cc/demo", 50)
	// Wait until session ID is captured live while turn 1 is still sleeping.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if tk, err := st.GetTask(ctx, taskID); err == nil && tk.SessionID == "conv-fast" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Arm shutdown after this auto-pulled task while it is running.
	sdResp, err := orch.Shutdown(ctx, ipc.ShutdownRequest{AfterTask: taskID, Source: "matrix:@cc:test"})
	if err != nil || !sdResp.Accepted {
		t.Fatalf("Shutdown(AfterTask) failed: resp=%+v err=%v", sdResp, err)
	}
	if !pwr.State().WhenIdleArmed {
		t.Fatal("expected PowerGuard WhenIdleArmed=true after Shutdown(AfterTask)")
	}

	// Immediate AppendTask interrupts turn 1 and resumes right away (well before the 30s sleep!).
	startAppend := time.Now()
	appResp, err := orch.AppendTask(ctx, taskID, ipc.SupplementRequest{Content: "Also add docs"})
	if err != nil || !appResp.OK {
		t.Fatalf("AppendTask failed: resp=%+v err=%v", appResp, err)
	}

	waitForStatus(t, st, taskID, store.StatusReview, 10*time.Second)
	if time.Since(startAppend) > 8*time.Second {
		t.Fatalf("expected immediate append to interrupt 30s sleep quickly, took %v", time.Since(startAppend))
	}

	tk, _ := st.GetTask(ctx, taskID)
	if !tk.AutoShutdown {
		t.Fatal("expected task.AutoShutdown=true after Shutdown(AfterTask)")
	}

	prompts, _ := filepath.Glob(filepath.Join(cfg.TaskDir(taskID), "prompt-initial-*.md"))
	if len(prompts) == 0 {
		t.Fatal("expected initial prompt file")
	}
	pRaw, _ := os.ReadFile(prompts[0])
	if !strings.Contains(string(pRaw), "FOREMAN_CUSTOM|Build widget|") {
		t.Fatalf("expected custom foreman template from ai:foreman label, got:\n%s", string(pRaw))
	}

	callsRaw, _ := os.ReadFile(callsFile)
	if !strings.Contains(string(callsRaw), "-r conv-fast") || !strings.Contains(string(callsRaw), "Also add docs") {
		t.Fatalf("expected immediate resume with supplement, got calls:\n%s", string(callsRaw))
	}

	mu.Lock()
	if removedForeman != 1 {
		t.Fatalf("expected ai:foreman label removed once after success, got %d", removedForeman)
	}
	mu.Unlock()
}

func TestShortIDResolution_FreshSessionUpdate_And_LateDocsLink(t *testing.T) {
	_, localRepo := initTestGitRepo(t)
	tmpData := t.TempDir()

	// Fake agy script: emits session ID "conv-old" on run 1, "conv-fresh" on run 2 (--fresh),
	// and commits a file on each run so finalizeSuccess passes.
	counterFile := filepath.Join(tmpData, "run-count")
	fakeAgy := filepath.Join(tmpData, "fake-agy.sh")
	script := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
n=0
if [ -f %q ]; then n=$(cat %q); fi
n=$((n + 1))
echo "$n" > %q
if [ "$n" -eq 1 ]; then
  echo '{"type":"system","conversation_id":"conv-old"}'
  echo "v1" > work.txt
elif [ "$n" -eq 2 ]; then
  echo '{"type":"system","conversation_id":"conv-fresh"}'
  sleep 0.4
  echo "v2" > work.txt
else
  echo '{"type":"system","conversation_id":"conv-fresh"}'
  if [ ! -L ".deardev-docs" ]; then
    echo "missing .deardev-docs symlink on late doc append" >&2
    exit 9
  fi
  echo "v3" > work.txt
fi
git add work.txt
git commit -m "step $n" >/dev/null
echo '{"type":"assistant","message":{"content":[{"type":"text","text":"step done"}]}}'
`, counterFile, counterFile, counterFile)
	if err := os.WriteFile(fakeAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	fjSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/repos/cc/demo/issues/77":
			_ = json.NewEncoder(w).Encode(forgejo.Issue{
				Number:  77,
				Title:   "Short ID & Fresh Rework",
				Body:    "Initial task with no docs attached.",
				State:   "open",
				HTMLURL: "https://forge.test/cc/demo/issues/77",
			})
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/assets"):
			_ = json.NewEncoder(w).Encode([]forgejo.Attachment{})
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/comments"):
			_ = json.NewEncoder(w).Encode([]forgejo.Comment{})
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("[]"))
		}
	}))
	defer fjSrv.Close()

	boolFalse := false
	cfg := &config.Config{
		DataDir:            tmpData,
		SocketPath:         filepath.Join(tmpData, "deardev.sock"),
		MaxConcurrentTasks: 2,
		DefaultAgent:       "agy",
		Forgejo: config.ForgejoConfig{
			URL:              fjSrv.URL,
			AllowedAuthors:   []string{"cc"},
			SolutionReaction: "rocket",
		},
		Docs: config.DocsConfig{
			GDriveRemote: "gdrive",
			ExportFormat: "md,xlsx,pptx,svg",
		},
		Repos: []config.RepoConfig{{
			Alias:        "demo",
			Name:         "cc/demo",
			LocalPath:    localRepo,
			DefaultBase:  "main",
			DefaultAgent: "agy",
			BranchPrefix: "deardev",
			AutoCreatePR: &boolFalse,
		}},
	}

	st, err := store.Open(filepath.Join(tmpData, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	fetcher := docs.NewFetcher("rclone", "gdrive", "md,xlsx,pptx,svg")
	fetcher.SetRunner(mockRclone{})

	orch, err := New(Options{
		Config:  cfg,
		Store:   st,
		Forgejo: forgejo.NewClient(fjSrv.URL, "tok"),
		Docs:    fetcher,
		Runners: runner.NewRegistry(runner.NewAgyRunner(runner.AgyOptions{Bin: fakeAgy, Mode: "auto"})),
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	runResp, err := orch.RunTask(ctx, ipc.RunTaskRequest{Repo: "demo", IssueNumber: 77})
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if !strings.Contains(runResp.Message, "#1 ") {
		t.Fatalf("expected #1 short ID in RunTask message, got %q", runResp.Message)
	}
	taskID := runResp.TaskID
	waitForStatus(t, st, taskID, store.StatusReview, 10*time.Second)

	// Verify resolving by both "1" and "#1", and status/detail formatting includes #1.
	det1, err := orch.TaskDetail(ctx, "1")
	if err != nil || det1.Task.ID != taskID || det1.Task.ShortID != 1 {
		t.Fatalf("TaskDetail(\"1\") = (%+v, %v)", det1, err)
	}
	detHash, err := orch.TaskDetail(ctx, "#1")
	if err != nil || detHash.Task.ID != taskID {
		t.Fatalf("TaskDetail(\"#1\") = (%+v, %v)", detHash, err)
	}
	stResp, err := orch.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	plainStatus, htmlStatus := formatStatusMessage(stResp)
	if !strings.Contains(plainStatus, "#1 "+taskID) || !strings.Contains(htmlStatus, "<strong>#1</strong>") {
		t.Fatalf("status message missing #1 tag:\nplain=%s\nhtml=%s", plainStatus, htmlStatus)
	}

	// Verify --fresh rework using short ID "1" clears conv-old and live-captures conv-fresh via OnSessionID.
	if _, err := orch.ReworkTask(ctx, "1", ipc.ReworkRequest{Fresh: true, Note: "Fresh pass"}); err != nil {
		t.Fatalf("ReworkTask(1, --fresh): %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	capturedFreshLive := false
	for time.Now().Before(deadline) {
		if tk, err := st.GetTask(ctx, taskID); err == nil && tk.SessionID == "conv-fresh" {
			capturedFreshLive = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !capturedFreshLive {
		t.Fatal("expected OnSessionID to update task SessionID to conv-fresh during --fresh rework")
	}
	waitForStatus(t, st, taskID, store.StatusReview, 10*time.Second)

	// Verify AppendTask using "#1" with a Google Doc URL on a task that initially had 0 docs links .deardev-docs!
	if _, err := orch.AppendTask(ctx, "#1", ipc.SupplementRequest{
		Content: "Follow https://docs.google.com/document/d/1AbCdEfGhIjKlMnOpQrStUvWxYz/edit",
	}); err != nil {
		t.Fatalf("AppendTask(#1, doc): %v", err)
	}
	waitForStatus(t, st, taskID, store.StatusReview, 10*time.Second)

	// Verify CleanupTask works with short ID "1".
	cleanResp, err := orch.CleanupTask(ctx, "1")
	if err != nil || !cleanResp.OK {
		t.Fatalf("CleanupTask(1) failed: resp=%+v err=%v", cleanResp, err)
	}
	if !strings.Contains(cleanResp.Message, "#1 ") {
		t.Fatalf("expected #1 in cleanup message, got %q", cleanResp.Message)
	}
}

func TestCleanupRefusesBrokenWorktree(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	wt := filepath.Join(dir, "worktree")
	if err := os.Mkdir(wt, 0o700); err != nil {
		t.Fatal(err)
	}
	for path, data := range map[string]string{".git": "gitdir: /missing/metadata", "uncommitted": "preserve"} {
		if err := os.WriteFile(filepath.Join(wt, path), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	st, err := store.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	o, err := New(Options{Config: &config.Config{DataDir: dir, Repos: []config.RepoConfig{{Name: "owner/repo", LocalPath: dir}}}, Store: st})
	if err != nil {
		t.Fatal(err)
	}
	task := &store.Task{Repo: "owner/repo", IssueNumber: 1, WorktreePath: wt, Status: store.StatusFailed}
	if err := st.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if _, err := o.CleanupTask(ctx, task.ID); err == nil || !strings.Contains(err.Error(), "check git status") {
		t.Fatalf("cleanup with broken metadata = %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(wt, "uncommitted")); err != nil || string(got) != "preserve" {
		t.Fatalf("uncommitted file = %q, %v", got, err)
	}
}

func TestDaemonLockPrecedesRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	o, err := New(Options{Config: &config.Config{DataDir: dir}, Store: st})
	if err != nil {
		t.Fatal(err)
	}
	task := &store.Task{Repo: "owner/repo", IssueNumber: 1, Status: store.StatusRunning}
	if err := st.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	err = WithDaemonLock(ctx, dir, func(context.Context) error { return o.Run(ctx) })
	if err == nil || !strings.Contains(err.Error(), "another deardev daemon is already running") {
		t.Fatalf("second daemon = %v", err)
	}
	if got, err := st.GetTask(ctx, task.ID); err != nil || got.Status != store.StatusRunning {
		t.Fatalf("second daemon modified task: %+v, %v", got, err)
	}
	if err := WithDaemonLock(ctx, dir, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("failed to reacquire daemon lock: %v", err)
	}
}

func TestReadLastLinesBounds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	if err := os.WriteFile(path, []byte("discard\n\n"+strings.Repeat("a", 1<<20)+"\nlast"), 0o600); err != nil {
		t.Fatal(err)
	}
	lines, err := readLastLines(path, 3)
	if err != nil || len(lines) != 3 || lines[0] != "" || len(lines[1]) != 8<<10 || lines[2] != "last" {
		t.Fatalf("unexpected tail: %d lines, %v", len(lines), err)
	}
}

func TestSupplementsArrivingWhileFinishing(t *testing.T) {
	_, repo := initTestGitRepo(t)
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	finishing, proceed := make(chan struct{}), make(chan struct{})
	var once sync.Once
	forge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() {
			close(finishing)
			select {
			case <-proceed:
			case <-ctx.Done():
			}
		})
		_, _ = w.Write([]byte(`{"number":1,"state":"open"}`))
	}))
	defer forge.Close()
	st, err := store.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	bin := filepath.Join(dir, "agy")
	if err := os.WriteFile(bin, []byte("#!/usr/bin/env sh\nprintf '%s\\n' \"$@\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	no := false
	cfg := &config.Config{DataDir: dir, MaxConcurrentTasks: 1, Forgejo: config.ForgejoConfig{URL: forge.URL},
		Repos:   []config.RepoConfig{{Name: "owner/repo", LocalPath: repo, AutoCreatePR: &no}},
		Runners: config.RunnersConfig{Agy: config.AgyConfig{Bin: bin, Model: "original"}},
	}
	o, err := New(Options{Config: cfg, Store: st, Forgejo: forgejo.NewClient(forge.URL, "")})
	if err != nil {
		t.Fatal(err)
	}
	defer o.wg.Wait()
	state := o.runtime(ctx)
	repoCfg, _ := state.Config.ResolveRepo("owner/repo")
	task := &store.Task{ID: store.MakeTaskID(repoCfg.Name, 1), Repo: repoCfg.Name, IssueNumber: 1, Agent: "agy",
		Branch: "issue-1", BaseBranch: "main", WorktreePath: state.Config.WorktreeDir(repoCfg.Name, 1), Status: store.StatusQueued}
	if !o.reserveInFlight(ctx, task.ID) {
		t.Fatal("reserve task")
	}
	if err := st.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if err := o.sem.Acquire(ctx); err != nil {
		t.Fatal(err)
	}
	o.launchExecution(state, repoCfg, task, "initial", "original instructions", false, 0)
	_, err = o.ConfigSet(ctx, ipc.ConfigSetRequest{Key: "runners.agy.model", Value: "changed"})
	o.sem.Release()
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-finishing:
	}
	if _, err := o.AppendTask(ctx, task.ID, ipc.SupplementRequest{Content: "added during finalization", AfterTurn: true}); err != nil {
		t.Fatal(err)
	}
	close(proceed)
	waitForStatus(t, st, task.ID, store.StatusReview, 5*time.Second)
	run, err := st.LatestRun(ctx, task.ID)
	if err != nil || run.Kind != "append" {
		t.Fatalf("late supplement run = %+v, %v", run, err)
	}
	if raw, err := os.ReadFile(run.LogPath); err != nil || !strings.Contains(string(raw), "--model\noriginal\n") {
		t.Fatalf("queued task lost its runner config snapshot: %q, %v", raw, err)
	}
	if raw, err := os.ReadFile(run.PromptPath); err != nil || !strings.Contains(string(raw), "added during finalization") {
		t.Fatalf("supplement prompt = %q, %v", raw, err)
	}
}

func TestFailedSupplementLaunchReleasesClaim(t *testing.T) {
	_, repo := initTestGitRepo(t)
	dir := t.TempDir()
	ctx := context.Background()
	st, err := store.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cfg := &config.Config{DataDir: dir,
		Repos:   []config.RepoConfig{{Name: "owner/repo", LocalPath: repo}},
		Runners: config.RunnersConfig{Agy: config.AgyConfig{Bin: filepath.Join(dir, "missing-runner")}},
	}
	o, err := New(Options{Config: cfg, Store: st})
	if err != nil {
		t.Fatal(err)
	}
	task := &store.Task{Repo: "owner/repo", IssueNumber: 1, Agent: "agy", Branch: "issue-1",
		BaseBranch: "main", WorktreePath: cfg.WorktreeDir("owner/repo", 1), Status: store.StatusReview}
	if err := st.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if _, err := o.SteerTask(ctx, task.ID, "try again"); err != nil {
		t.Fatal(err)
	}
	o.wg.Wait()
	got, err := st.GetTask(ctx, task.ID)
	if err != nil || got.Status != store.StatusFailed || !strings.Contains(got.LastError, "launch agy") {
		t.Fatalf("task after launch failure = %+v, %v", got, err)
	}
	pending, err := st.PopPendingSupplements(ctx, task.ID)
	if err != nil || len(pending) != 1 || pending[0].Content != "try again" {
		t.Fatalf("supplement not available for retry: %v, %v", pending, err)
	}
}

func TestPRClosedCacheExpires(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var calls atomic.Int32
	forge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/pulls/42") {
			calls.Add(1)
			_, _ = w.Write([]byte(`{"number":42,"state":"open"}`))
			return
		}
		_, _ = w.Write([]byte("[]"))
	}))
	defer forge.Close()
	cfg := &config.Config{DataDir: dir, Repos: []config.RepoConfig{{Name: "owner/repo"}}}
	o, err := New(Options{Config: cfg, Store: st, Forgejo: forgejo.NewClient(forge.URL, "")})
	if err != nil {
		t.Fatal(err)
	}
	task := &store.Task{Repo: "owner/repo", IssueNumber: 1, PRNumber: 42, Status: store.StatusReview}
	if err := st.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	for _, age := range []time.Duration{time.Minute, 11 * time.Minute} {
		stamp := time.Now().Add(-age).UTC().Format(time.RFC3339)
		if err := st.SetKV(ctx, kvPRClosedPref+task.ID, "42:"+stamp); err != nil {
			t.Fatal(err)
		}
		o.pollPRReviewsForRepo(ctx, cfg.Repos[0], "owner", "repo")
		want := int32(0)
		if age > 10*time.Minute {
			want = 1
		}
		if calls.Load() != want {
			t.Fatalf("PR fetch count for age %s = %d, want %d", age, calls.Load(), want)
		}
	}
}
