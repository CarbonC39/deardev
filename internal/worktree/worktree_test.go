package worktree

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestSlugify(t *testing.T) {
	tests := []struct {
		title  string
		maxLen int
		want   string
	}{
		{"Fix auth race", 50, "fix-auth-race"},
		{"  Hello,   World!! (v2)  ", 50, "hello-world-v2"},
		{"Fix: 日本語 issue #123 — urgent!", 50, "fix-issue-123-urgent"},
		{"日本語のみ", 50, "task"},
		{"---", 50, "task"},
		{"", 50, "task"},
		{"alpha-beta-gamma-delta", 11, "alpha-beta"},
		{"alpha-beta-gamma-delta", 10, "alpha-beta"},
		{"abcdefghij", 5, "abcde"},
	}

	for _, tc := range tests {
		got := Slugify(tc.title, tc.maxLen)
		if got != tc.want {
			t.Errorf("Slugify(%q, %d) = %q, want %q", tc.title, tc.maxLen, got, tc.want)
		}
	}
}

func TestBranchName(t *testing.T) {
	if got := BranchName("", 42, "Fix Auth Race"); got != "deardev/issue-42-fix-auth-race" {
		t.Errorf("got %q", got)
	}
	if got := BranchName("bot/", 7, "Add OAuth2 support!"); got != "bot/issue-7-add-oauth2-support" {
		t.Errorf("got %q", got)
	}
	if got := BranchName("custom", 0, "Cleanup docs"); got != "custom/cleanup-docs" {
		t.Errorf("got %q", got)
	}
}

func runGitCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func configureGitUser(t *testing.T, repoDir string) {
	t.Helper()
	runGitCmd(t, repoDir, "config", "user.name", "Test User")
	runGitCmd(t, repoDir, "config", "user.email", "test@example.com")
}

func TestManager_WithBareOriginAndWorktreeLifecycle(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	bareOrigin := filepath.Join(tmp, "origin.git")
	seedClone := filepath.Join(tmp, "seed")
	workerClone := filepath.Join(tmp, "worker-repo")
	worktreePath := filepath.Join(tmp, "worktrees", "issue-42")
	docsDir := filepath.Join(tmp, "downloaded-docs")

	if err := os.MkdirAll(bareOrigin, 0o755); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, bareOrigin, "init", "--bare", "-b", "main")

	// Seed origin with an initial commit on main.
	if out, err := exec.Command("git", "clone", bareOrigin, seedClone).CombinedOutput(); err != nil {
		t.Fatalf("clone seed: %v\n%s", err, string(out))
	}
	configureGitUser(t, seedClone)
	runGitCmd(t, seedClone, "checkout", "-b", "main")
	if err := os.WriteFile(filepath.Join(seedClone, "README.md"), []byte("# demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, seedClone, "add", "README.md")
	runGitCmd(t, seedClone, "commit", "-m", "initial commit")
	runGitCmd(t, seedClone, "push", "-u", "origin", "main")

	// Clone worker repo before advancing origin so we verify EnsureWorktree fetches origin.
	if out, err := exec.Command("git", "clone", bareOrigin, workerClone).CombinedOutput(); err != nil {
		t.Fatalf("clone worker: %v\n%s", err, string(out))
	}
	configureGitUser(t, workerClone)

	// Advance origin/main from seedClone.
	if err := os.WriteFile(filepath.Join(seedClone, "upstream.txt"), []byte("from upstream\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, seedClone, "add", "upstream.txt")
	runGitCmd(t, seedClone, "commit", "-m", "upstream commit")
	runGitCmd(t, seedClone, "push", "origin", "main")

	mgr := NewManager()
	branch := BranchName("deardev", 42, "Fix auth race")

	// 1. EnsureWorktree creates new worktree and runs bootstrapCmd.
	created, err := mgr.EnsureWorktree(ctx, workerClone, worktreePath, branch, "main", "touch .bootstrapped")
	if err != nil {
		t.Fatalf("EnsureWorktree create failed: %v", err)
	}
	if !created {
		t.Fatal("expected created=true on first EnsureWorktree")
	}
	if _, err := os.Stat(filepath.Join(worktreePath, ".bootstrapped")); err != nil {
		t.Fatalf("expected bootstrap file in worktree: %v", err)
	}
	if _, err := os.Stat(filepath.Join(worktreePath, "upstream.txt")); err != nil {
		t.Fatalf("expected fetched upstream.txt in worktree: %v", err)
	}

	// Remove bootstrap artifact so worktree stays clean for git status tests.
	if err := os.Remove(filepath.Join(worktreePath, ".bootstrapped")); err != nil {
		t.Fatal(err)
	}

	// 2. Re-calling EnsureWorktree on existing worktree returns created=false.
	created, err = mgr.EnsureWorktree(ctx, workerClone, worktreePath, branch, "main", "exit 1")
	if err != nil {
		t.Fatalf("EnsureWorktree resume failed: %v", err)
	}
	if created {
		t.Fatal("expected created=false when resuming existing worktree")
	}

	// 3. LinkDocsDir creates symlink and updates info/exclude idempotently.
	if err := os.MkdirAll(docsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(docsDir, "CONTEXT_MANIFEST.md"), []byte("# manifest\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	linkPath, err := mgr.LinkDocsDir(ctx, worktreePath, docsDir)
	if err != nil {
		t.Fatalf("LinkDocsDir failed: %v", err)
	}
	if linkPath != filepath.Join(worktreePath, ".deardev-docs") {
		t.Fatalf("unexpected linkPath: %s", linkPath)
	}
	if _, err := os.Stat(filepath.Join(linkPath, "CONTEXT_MANIFEST.md")); err != nil {
		t.Fatalf("symlinked doc unreadable: %v", err)
	}
	// Call a second time to verify idempotency.
	if _, err := mgr.LinkDocsDir(ctx, worktreePath, docsDir); err != nil {
		t.Fatalf("second LinkDocsDir failed: %v", err)
	}

	excludeData, err := os.ReadFile(filepath.Join(workerClone, ".git", "info", "exclude"))
	if err != nil {
		t.Fatalf("read info/exclude: %v", err)
	}
	if count := strings.Count(string(excludeData), ".deardev-docs"); count != 1 {
		t.Fatalf("expected .deardev-docs once in info/exclude, got %d:\n%s", count, string(excludeData))
	}

	// .deardev-docs should be ignored by git status.
	dirty, err := mgr.HasUncommittedChanges(ctx, worktreePath)
	if err != nil {
		t.Fatalf("HasUncommittedChanges: %v", err)
	}
	if dirty {
		t.Fatal("expected clean worktree after LinkDocsDir")
	}

	// 4. Dirty check, commit, ahead count, diffstat, push.
	if err := os.WriteFile(filepath.Join(worktreePath, "feature.go"), []byte("package main\nfunc hi() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dirty, err = mgr.HasUncommittedChanges(ctx, worktreePath)
	if err != nil {
		t.Fatalf("HasUncommittedChanges dirty: %v", err)
	}
	if !dirty {
		t.Fatal("expected HasUncommittedChanges=true with untracked file")
	}

	runGitCmd(t, worktreePath, "add", "feature.go")
	runGitCmd(t, worktreePath, "commit", "-m", "add feature")

	dirty, err = mgr.HasUncommittedChanges(ctx, worktreePath)
	if err != nil || dirty {
		t.Fatalf("expected clean after commit, dirty=%v err=%v", dirty, err)
	}

	ahead, err := mgr.CommitCountAhead(ctx, worktreePath, "main")
	if err != nil {
		t.Fatalf("CommitCountAhead: %v", err)
	}
	if ahead != 1 {
		t.Fatalf("CommitCountAhead = %d, want 1", ahead)
	}

	stat, err := mgr.DiffStat(ctx, worktreePath, "main")
	if err != nil {
		t.Fatalf("DiffStat: %v", err)
	}
	if !strings.Contains(stat, "1 file changed") {
		t.Fatalf("unexpected DiffStat: %q", stat)
	}

	if err := mgr.PushBranch(ctx, worktreePath, branch); err != nil {
		t.Fatalf("PushBranch: %v", err)
	}
	remoteBranchRef := runGitCmd(t, bareOrigin, "show-ref", "refs/heads/"+branch)
	if remoteBranchRef == "" {
		t.Fatalf("expected branch %s to exist in bare origin", branch)
	}

	// 5. RemoveWorktree cleans up symlink and worktree.
	if err := mgr.RemoveWorktree(ctx, workerClone, worktreePath); err != nil {
		t.Fatalf("RemoveWorktree: %v", err)
	}
	if _, err := os.Stat(worktreePath); !os.IsNotExist(err) {
		t.Fatalf("expected worktreePath to be removed, stat err = %v", err)
	}
	// docsDir itself must still exist (removing symlink didn't delete target).
	if _, err := os.Stat(filepath.Join(docsDir, "CONTEXT_MANIFEST.md")); err != nil {
		t.Fatalf("expected docsDir target to remain intact: %v", err)
	}
}

func TestManager_LocalOnlyRepoAndExistingLocalBranch(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	localRepo := filepath.Join(tmp, "local-repo")
	if err := os.MkdirAll(localRepo, 0o755); err != nil {
		t.Fatal(err)
	}

	runGitCmd(t, localRepo, "init", "-b", "main")
	configureGitUser(t, localRepo)
	if err := os.WriteFile(filepath.Join(localRepo, "app.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, localRepo, "add", "app.txt")
	runGitCmd(t, localRepo, "commit", "-m", "init")

	// Create a local branch ahead of main before calling EnsureWorktree.
	existingBranch := "deardev/issue-9-existing"
	runGitCmd(t, localRepo, "checkout", "-b", existingBranch)
	if err := os.WriteFile(filepath.Join(localRepo, "existing.txt"), []byte("from local branch\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, localRepo, "add", "existing.txt")
	runGitCmd(t, localRepo, "commit", "-m", "existing work")
	runGitCmd(t, localRepo, "checkout", "main")

	mgr := NewManager()

	// Existing local branch should be checked out without failing due to missing origin.
	wt1 := filepath.Join(tmp, "wt-existing")
	created, err := mgr.EnsureWorktree(ctx, localRepo, wt1, existingBranch, "main", "")
	if err != nil {
		t.Fatalf("EnsureWorktree existing local branch: %v", err)
	}
	if !created {
		t.Fatal("expected created=true")
	}
	if _, err := os.Stat(filepath.Join(wt1, "existing.txt")); err != nil {
		t.Fatalf("expected existing.txt in worktree: %v", err)
	}
	ahead, err := mgr.CommitCountAhead(ctx, wt1, "main")
	if err != nil || ahead != 1 {
		t.Fatalf("CommitCountAhead = %d, err = %v, want 1", ahead, err)
	}

	// New branch in local-only repo should fall back to local main.
	wt2 := filepath.Join(tmp, "wt-new")
	created, err = mgr.EnsureWorktree(ctx, localRepo, wt2, "deardev/issue-10-fresh", "main", "")
	if err != nil {
		t.Fatalf("EnsureWorktree local-only new branch: %v", err)
	}
	if !created {
		t.Fatal("expected created=true")
	}
	ahead, err = mgr.CommitCountAhead(ctx, wt2, "main")
	if err != nil || ahead != 0 {
		t.Fatalf("CommitCountAhead = %d, err = %v, want 0", ahead, err)
	}
}

func TestRejectForeignAndOrphanedWorktrees(t *testing.T) {
	ctx := context.Background()
	a, b := t.TempDir(), t.TempDir()
	runGitCmd(t, a, "init", "-b", "main")
	runGitCmd(t, b, "init", "-b", "main")
	m := NewManager()
	if _, err := m.EnsureWorktree(ctx, a, b, "issue-1", "main", ""); err == nil || !strings.Contains(err.Error(), "different repository") {
		t.Fatalf("EnsureWorktree accepted a foreign repo: %v", err)
	}
	orphan := t.TempDir()
	file := filepath.Join(orphan, "user-file")
	if err := os.WriteFile(file, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := m.RemoveWorktree(ctx, a, orphan); err == nil {
		t.Fatal("removed an unregistered directory")
	}
	if got, err := os.ReadFile(file); err != nil || string(got) != "keep me" {
		t.Fatalf("orphaned worktree file = %q, %v", got, err)
	}
}

func TestSyncMergedBaseProtectsCheckoutAndLocalCommits(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	origin, seed, local := filepath.Join(dir, "origin.git"), filepath.Join(dir, "seed"), filepath.Join(dir, "local")
	runGitCmd(t, dir, "init", "--bare", "-b", "trunk", origin)
	runGitCmd(t, dir, "clone", origin, seed)
	configureGitUser(t, seed)
	runGitCmd(t, seed, "commit", "--allow-empty", "-m", "initial")
	runGitCmd(t, seed, "push", "origin", "trunk")
	runGitCmd(t, dir, "clone", origin, local)
	configureGitUser(t, local)
	manager := NewManager()
	check := func(want string) {
		t.Helper()
		got, err := manager.SyncMergedBase(ctx, local, "trunk")
		if err != nil || got != want {
			t.Fatalf("sync = %q, %v; want %q", got, err, want)
		}
	}
	advance := func() string {
		t.Helper()
		runGitCmd(t, seed, "commit", "--allow-empty", "-m", "merge")
		runGitCmd(t, seed, "push", "origin", "trunk")
		return runGitCmd(t, seed, "rev-parse", "HEAD")
	}
	want := advance()
	dirty := filepath.Join(local, "untracked")
	if err := os.WriteFile(dirty, []byte("user work"), 0600); err != nil {
		t.Fatal(err)
	}
	check("skipped (local repo has uncommitted changes)")
	if got := runGitCmd(t, local, "rev-parse", "HEAD"); got == want {
		t.Fatal("dirty checkout moved")
	}
	if err := os.Remove(dirty); err != nil {
		t.Fatal(err)
	}
	check("synced")
	if got := runGitCmd(t, local, "rev-parse", "HEAD"); got != want {
		t.Fatal("checked-out base did not advance")
	}
	runGitCmd(t, local, "switch", "--detach")
	detached := want
	want = advance()
	check("fast-forwarded local ref")
	if got := runGitCmd(t, local, "rev-parse", "trunk"); got != want {
		t.Fatalf("trunk = %s", got)
	}
	if got := runGitCmd(t, local, "rev-parse", "HEAD"); got != detached {
		t.Fatal("detached HEAD moved")
	}
	runGitCmd(t, local, "switch", "trunk")
	runGitCmd(t, local, "commit", "--allow-empty", "-m", "local")
	advance()
	check("skipped (cannot fast-forward)")
	runGitCmd(t, local, "switch", "--detach")
	check("skipped (cannot fast-forward)")
}

func TestCanonicalRepoLockKey(t *testing.T) {
	temp := t.TempDir()
	repo := filepath.Join(temp, "repo")
	runGitCmd(t, temp, "init", repo)
	configureGitUser(t, repo)
	runGitCmd(t, repo, "commit", "--allow-empty", "-m", "initial")
	linked := filepath.Join(temp, "worktree")
	runGitCmd(t, repo, "worktree", "add", "--detach", linked)
	alias := filepath.Join(temp, "alias")
	if err := os.Symlink(repo, alias); err != nil {
		t.Fatal(err)
	}
	common := filepath.Join(repo, ".git")
	want, err := filepath.EvalSymlinks(common)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{repo, alias, linked, common} {
		if got, err := canonicalRepoLockKey(context.Background(), path); err != nil || got != want {
			t.Errorf("canonicalRepoLockKey(%q) = %q, %v, want %q", path, got, err, want)
		}
	}
}

func TestCanonicalRepoLockKeyRejectsInvalidRepository(t *testing.T) {
	dir := t.TempDir()
	for _, path := range []string{dir, filepath.Join(dir, "missing")} {
		if _, err := canonicalRepoLockKey(context.Background(), path); err == nil {
			t.Errorf("canonicalRepoLockKey(%q) succeeded", path)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := canonicalRepoLockKey(ctx, dir); err != context.Canceled {
		t.Fatalf("canonicalRepoLockKey with cancelled context = %v", err)
	}
}
