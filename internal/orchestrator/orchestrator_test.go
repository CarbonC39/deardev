package orchestrator

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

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
		Runners: config.RunnersConfig{"agy": {"bin": filepath.Join(dir, "missing-runner")}},
	}
	o, err := New(Options{Config: cfg, Store: st})
	if err != nil {
		t.Fatal(err)
	}
	task := &store.Task{Repo: "owner/repo", IssueNumber: 1, Agent: "agy", Branch: "issue-1",
		BaseBranch: "main", WorktreePath: cfg.WorktreeDir("owner/repo", 1), Status: store.StatusIdle}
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

func TestRecoverInterruptedTasks(t *testing.T) {
	ctx := context.Background()
	o := workflowOrchestrator(t, &config.Config{}, nil, nil)
	for i, status := range []string{store.StatusRunning, store.StatusQueued, store.StatusWaiting} {
		task := &store.Task{Repo: "owner/repo", IssueNumber: i + 1, Status: status, SessionID: "preserved"}
		must(t, o.store.UpsertTask(ctx, task))
	}
	must(t, o.recoverInterruptedTasks(ctx))
	for i := 1; i <= 3; i++ {
		task, err := o.store.GetTaskByRepoIssue(ctx, "owner/repo", i)
		must(t, err)
		if task.SessionID != "preserved" {
			t.Fatalf("recovery changed session for %s", task.ID)
		}
		if i == 3 {
			if task.Status != store.StatusWaiting || task.LastError != "" {
				t.Fatalf("recovery changed waiting task: %+v", task)
			}
			continue
		}
		if task.Status != store.StatusIdle || task.LastError != "interrupted by daemon restart" || task.FinishedAt == nil {
			t.Fatalf("interrupted task was not recovered: %+v", task)
		}
	}
}

func TestFreeformWorktreesDoNotCollide(t *testing.T) {
	ctx := context.Background()
	r := newControlledRunner(t)
	cfg := testConfig(t)
	o := workflowOrchestrator(t, cfg, nil, nil, r)
	req := ipc.NewTaskRequest{Repo: "owner/repo", Goal: strings.Repeat("same goal ", 30)}
	first, err := o.NewTask(ctx, req)
	must(t, err)
	second, err := o.NewTask(ctx, req)
	must(t, err)
	t1 := taskFromStore(t, o, first.TaskID)
	t2 := taskFromStore(t, o, second.TaskID)
	if t1.ID == t2.ID || t1.WorktreePath == t2.WorktreePath || t1.Branch == t2.Branch {
		t.Fatalf("duplicate freeform task paths or branches: %s/%s, %s/%s", t1.WorktreePath, t1.Branch, t2.WorktreePath, t2.Branch)
	}
	firstTurn, secondTurn := r.next(t), r.next(t)
	firstTurn.finish(t, "")
	secondTurn.finish(t, "")
	o.wg.Wait()
}
