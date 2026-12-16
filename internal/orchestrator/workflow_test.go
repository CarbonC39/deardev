package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func workflowOrchestrator(t *testing.T, cfg *config.Config, fj *forgejo.Client, mx *matrix.Client) *Orchestrator {
	t.Helper()
	cfg.DataDir = t.TempDir()
	st, err := store.Open(filepath.Join(cfg.DataDir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	o, err := New(Options{Config: cfg, Store: st, Forgejo: fj, Matrix: mx})
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func TestMatrixIssueIdempotencyAndReplyReferences(t *testing.T) {
	ctx := context.Background()
	var creates atomic.Int32
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/repos/owner/repo/issues" {
			http.NotFound(w, r)
			return
		}
		creates.Add(1)
		var fields map[string]any
		if err := json.NewDecoder(r.Body).Decode(&fields); err != nil || fields["title"] != "Write tests" || fields["body"] != "    preserve indentation" {
			t.Errorf("issue request = %v, %v", fields, err)
		}
		fmt.Fprint(w, `{"number":42,"title":"Write tests","html_url":"https://forge.example/owner/repo/issues/42"}`)
	}))
	defer fj.Close()
	var sends atomic.Int32
	mx := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := sends.Add(1)
		fmt.Fprintf(w, `{"event_id":"$out%d"}`, n)
	}))
	defer mx.Close()
	cfg := &config.Config{Repos: []config.RepoConfig{{Name: "owner/repo", Alias: "demo"}}}
	client := matrix.NewClient(mx.URL, "token", "!ops:example", nil)
	o := workflowOrchestrator(t, cfg, forgejo.NewClient(fj.URL, "token"), client)
	msg := matrix.IncomingMessage{EventID: "$input", Sender: "@operator:example", Body: "!issue demo Write tests\n    preserve indentation"}
	o.HandleMatrixMessage(ctx, msg)
	restarted, err := New(Options{Config: cfg, Store: o.store, Forgejo: o.forgejo, Matrix: client})
	if err != nil {
		t.Fatal(err)
	}
	restarted.HandleMatrixMessage(ctx, msg)
	if creates.Load() != 1 {
		t.Fatalf("created %d issues", creates.Load())
	}
	if status, _, err := o.store.GetKV(ctx, "matrix:issue_ev:$input"); err != nil || status != "created:owner/repo#42" {
		t.Fatalf("status = %q, %v", status, err)
	}
	ref, err := o.matrixReplyRef(ctx, "$out1")
	if err != nil || ref == nil || ref.Kind != "issue" || ref.Target != "owner/repo#42" {
		t.Fatalf("issue ref = %+v, %v", ref, err)
	}
	cmd, _ := matrix.ParseCommandWithReply("!run codex -- Keep changes small", true)
	if err := o.applyMatrixReply(ctx, &cmd, ref); err != nil || cmd.Target != ref.Target || cmd.Note != "Keep changes small" {
		t.Fatalf("reply = %+v, %v", cmd, err)
	}

	task := &store.Task{Repo: "owner/repo", IssueNumber: 42, Status: store.StatusReview}
	if err := o.store.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Body: "!task " + task.ID})
	taskRef, err := o.matrixReplyRef(ctx, "$out3")
	if err != nil || taskRef == nil || taskRef.Kind != "task" || taskRef.Target != task.ID {
		t.Fatalf("task ref = %+v, %v", taskRef, err)
	}
	logs, _ := matrix.ParseCommandWithReply("!logs 100", true)
	if err := o.applyMatrixReply(ctx, &logs, taskRef); err != nil || logs.Target != task.ID || logs.Lines != 100 {
		t.Fatalf("logs = %+v, %v", logs, err)
	}
	logs.Target = "#99"
	if err := o.applyMatrixReply(ctx, &logs, taskRef); err == nil || !strings.Contains(err.Error(), "conflicts") {
		t.Fatalf("conflict = %v", err)
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Body: "!status"})
	if ref, err := o.matrixReplyRef(ctx, "$out4"); err != nil || ref != nil {
		t.Fatalf("status ref = %+v, %v", ref, err)
	}
}

func TestMergedPRPollCleansOnceAndPreservesDirtyWorktrees(t *testing.T) {
	ctx := context.Background()
	for _, dirty := range []bool{false, true} {
		t.Run(fmt.Sprintf("dirty=%t", dirty), func(t *testing.T) {
			_, repo := initTestGitRepo(t)
			var polls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1/repos/owner/repo/pulls/8" {
					http.NotFound(w, r)
					return
				}
				polls.Add(1)
				fmt.Fprint(w, `{"number":8,"state":"closed","merged":true,"base":{"ref":"main"}}`)
			}))
			defer server.Close()
			cfg := &config.Config{Repos: []config.RepoConfig{{Name: "owner/repo", LocalPath: repo, DefaultBase: "main"}}}
			o := workflowOrchestrator(t, cfg, forgejo.NewClient(server.URL, "token"), nil)
			wt := filepath.Join(t.TempDir(), "task")
			if _, err := o.worktree.EnsureWorktree(ctx, repo, wt, "issue-7", "main", ""); err != nil {
				t.Fatal(err)
			}
			if dirty {
				if err := os.WriteFile(filepath.Join(wt, "user-changes"), []byte("keep"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			task := &store.Task{Repo: "owner/repo", IssueNumber: 7, PRNumber: 8, WorktreePath: wt, Status: store.StatusReview}
			if err := o.store.UpsertTask(ctx, task); err != nil {
				t.Fatal(err)
			}
			o.pollPRReviewsForRepo(ctx, cfg.Repos[0], "owner", "repo")
			restarted, err := New(Options{Config: cfg, Store: o.store, Forgejo: o.forgejo})
			if err != nil {
				t.Fatal(err)
			}
			restarted.pollPRReviewsForRepo(ctx, cfg.Repos[0], "owner", "repo")
			if polls.Load() != 1 {
				t.Fatalf("PR fetched %d times", polls.Load())
			}
			if v, _, err := o.store.GetKV(ctx, kvPRMergedPref+task.ID); err != nil || v != "8" {
				t.Fatalf("merged marker = %q, %v", v, err)
			}
			got, err := o.store.GetTask(ctx, task.ID)
			if err != nil {
				t.Fatal(err)
			}
			_, statErr := os.Stat(wt)
			if dirty {
				if got.Status != store.StatusReview || statErr != nil {
					t.Fatalf("dirty task: %s, %v", got.Status, statErr)
				}
			} else if got.Status != store.StatusCleaned || !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("clean task: %s, %v", got.Status, statErr)
			}
		})
	}
}

func TestRepoSnapshotVerificationAndUnlink(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	path := filepath.Join(root, "checkout")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", path}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %s: %v", args, out, err)
		}
	}
	git("init", "-b", "current")
	git("remote", "add", "origin", "https://user:secret@forge.example/owner/repo.git")
	git("symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/trunk")
	cfg := &config.Config{WorkspaceRoot: root}
	cfg.Forgejo.URL = "https://forge.example"
	o := workflowOrchestrator(t, cfg, nil, nil)
	candidate, err := o.findRepoCandidate(ctx, root, cfg, "owner/repo", "", nil)
	if err != nil || candidate.name != "owner/repo" || candidate.base != "trunk" || candidate.path != path {
		t.Fatalf("candidate = %+v, %v", candidate, err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(root, "escape")); err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{"escape", "checkout/../checkout"} {
		if _, err := workspaceRepoPath(root, target); !errors.Is(err, errOutsideWorkspace) {
			t.Fatalf("%s path validation: %v", target, err)
		}
	}
	o.scans = map[string]repoScan{
		"old":     {sender: "operator", expires: time.Now().Add(-time.Minute), entries: []repoCandidate{candidate}},
		"current": {sender: "operator", expires: time.Now().Add(time.Minute), entries: []repoCandidate{candidate}},
	}
	if err := o.addRepoScanEntries(ctx, root, cfg, "operator", "old", []string{"1"}); err == nil {
		t.Fatal("expired scan accepted")
	}
	if err := o.addRepoScanEntries(ctx, root, cfg, "other", "current", []string{"1"}); err == nil {
		t.Fatal("different sender accepted")
	}
	git("remote", "set-url", "origin", "ssh://git@forge.example/owner/changed.git")
	if err := o.addRepoScanEntries(ctx, root, cfg, "operator", "current", []string{"1"}); err != nil {
		t.Fatal(err)
	}
	if list, _ := o.RepoList(ctx); len(list.Repos) != 0 {
		t.Fatalf("changed origin was registered: %+v", list)
	}
	git("remote", "set-url", "origin", "git@forge.example:owner/repo.git")
	if err := o.addRepoScanEntries(ctx, root, cfg, "operator", "current", []string{"1"}); err != nil {
		t.Fatal(err)
	}
	if list, _ := o.RepoList(ctx); len(list.Repos) != 1 || list.Repos[0].DefaultBase != "trunk" {
		t.Fatalf("registered repos = %+v", list)
	}

	task := &store.Task{Repo: "owner/repo", IssueNumber: 3, Status: store.StatusQueued}
	if err := o.store.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if _, err := o.RepoRemove(ctx, ipc.RepoTargetRequest{Target: "owner/repo"}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("busy repo removal: %v", err)
	}
	task.Status = store.StatusStopped
	if err := o.store.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if _, err := o.RepoRemove(ctx, ipc.RepoTargetRequest{Target: "owner/repo"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(path, ".git")); err != nil {
		t.Fatalf("repo files were lost: %v", err)
	}
}

func TestMatrixTemplateOverridesPresetLiterally(t *testing.T) {
	ctx := context.Background()
	cfg := &config.Config{}
	cfg.Prompts.Presets = map[string]string{"style": "TOML {{.Goal}}"}
	o := workflowOrchestrator(t, cfg, nil, nil)
	cmd, _ := matrix.ParseCommand("!template save STYLE\n```text\nREADME.md\n```")
	if _, err := o.handleMatrixTemplate(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	spec, err := o.resolveInitialTemplate(ctx, "style", &config.RepoConfig{}, true)
	if err != nil {
		t.Fatal(err)
	}
	prompt, err := runner.RenderInitialPromptSource(spec, runner.InitialPromptInput{Note: "Extra guidance"})
	if err != nil || !spec.Literal || prompt != "README.md\n\nExtra guidance\n" {
		t.Fatalf("prompt = %q, %v", prompt, err)
	}
	if _, err := o.TemplateRemove(ctx, ipc.TemplateRemoveRequest{Name: "style"}); err != nil {
		t.Fatal(err)
	}
	spec, err = o.resolveInitialTemplate(ctx, "style", &config.RepoConfig{}, true)
	if err != nil || spec.Literal || spec.Body != "TOML {{.Goal}}" {
		t.Fatalf("fallback = %+v, %v", spec, err)
	}
}

func TestMatrixIssueRunDispatchesTitleOnly(t *testing.T) {
	ctx := context.Background()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v1/repos/owner/repo":
			_, _ = w.Write([]byte(testWritableRepo))
		case "POST /api/v1/repos/owner/repo/issues", "GET /api/v1/repos/owner/repo/issues/42":
			fmt.Fprint(w, `{"number":42,"title":"Write tests","state":"open"}`)
		case "GET /api/v1/repos/owner/repo/issues/42/assets", "GET /api/v1/repos/owner/repo/issues/42/comments":
			fmt.Fprint(w, `[]`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	cfg := &config.Config{Repos: []config.RepoConfig{{Name: "owner/repo", Alias: "demo"}}}
	o := workflowOrchestrator(t, cfg, forgejo.NewClient(server.URL, "token"), nil)
	msg := matrix.IncomingMessage{EventID: "$create-run", Body: "!issue demo --run Write tests"}
	cmd, _ := matrix.ParseCommand(msg.Body)
	if err := o.handleMatrixIssue(ctx, msg, cmd); err != nil {
		t.Fatal(err)
	}
	o.wg.Wait()
	if status, _, err := o.store.GetKV(ctx, "matrix:issue_ev:$create-run"); err != nil || status != "dispatched:owner/repo#42" {
		t.Fatalf("issue dispatch marker = %q, %v", status, err)
	}
	if task, err := o.store.GetTaskByRepoIssue(ctx, "owner/repo", 42); err != nil || task.IssueTitle != "Write tests" {
		t.Fatalf("dispatched task = %+v, %v", task, err)
	}
}

func TestReviewFixRegressions(t *testing.T) {
	ctx := context.Background()
	cfg := &config.Config{DataDir: t.TempDir()}
	o := workflowOrchestrator(t, cfg, nil, nil)

	// DB-only template can be set as prompts.rework and kind mismatch is rejected.
	if _, err := o.TemplateSave(ctx, ipc.TemplateSaveRequest{Name: "my-rework", Kind: "rework", Body: "{{.Reviews}}"}); err != nil {
		t.Fatalf("save rework template: %v", err)
	}
	if _, err := o.ConfigSet(ctx, ipc.ConfigSetRequest{Key: "prompts.rework", Value: "my-rework"}); err != nil {
		t.Fatalf("set prompts.rework to DB template: %v", err)
	}
	if _, err := o.ConfigSet(ctx, ipc.ConfigSetRequest{Key: "prompts.initial", Value: "my-rework"}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("expected kind mismatch error for prompts.initial, got %v", err)
	}

	// Append/steer rejected while task is reserved for cleaning.
	task := &store.Task{ID: "owner-repo-1", Repo: "owner/repo", IssueNumber: 1, Status: store.StatusReview}
	if err := o.store.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if !o.tracker.ReserveClean(task.ID) {
		t.Fatal("failed to reserve cleaning")
	}
	defer o.tracker.release(task.ID)
	if _, err := o.AppendTask(ctx, task.ID, ipc.SupplementRequest{Content: "late note"}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("expected append rejection while cleaning, got %v", err)
	}

	// AutoShutdown fallback arms WhenIdle on completion, and respects prior cancel.
	gen := o.power.CancelGen()
	ex := &activeExecution{autoShutdownGen: &gen}
	o.finalizeSuccess(ctx, task, 0, ex, false)
	if !o.power.State().WhenIdleArmed {
		t.Fatal("expected auto-shutdown fallback to arm WhenIdle")
	}
	o.power.Handle(ctx, power.Request{Cancel: true, Source: "test"})
	o.finalizeSuccess(ctx, task, 0, ex, false)
	if o.power.State().WhenIdleArmed {
		t.Fatal("expected cancelled auto-shutdown fallback to stay disarmed")
	}
}
