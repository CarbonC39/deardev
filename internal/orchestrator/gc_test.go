package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func writeArtifact(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("artifact"), 0600); err != nil {
		t.Fatal(err)
	}
}

func requireArtifact(t *testing.T, path string, exists bool) {
	t.Helper()
	_, err := os.Lstat(path)
	if (exists && err != nil) || (!exists && !errors.Is(err, os.ErrNotExist)) {
		t.Fatalf("path %s, want exists=%t, got %v", path, exists, err)
	}
}

func TestGC(t *testing.T) {
	ctx := context.Background()
	cfg := &config.Config{Docs: config.DocsConfig{Retention: config.Duration(time.Hour)}}
	o := workflowOrchestrator(t, cfg, nil, nil)
	old, recent := time.Now().Add(-2*time.Hour), time.Now()
	worktree := t.TempDir()
	tasks := []store.Task{
		{Repo: "owner/repo", IssueNumber: 1, Status: store.StatusFailed, FinishedAt: &old},
		{Repo: "owner/repo", IssueNumber: 2, Status: store.StatusStopped, FinishedAt: &recent},
		{Repo: "owner/repo", IssueNumber: 3, Status: store.StatusRunning, FinishedAt: &old},
		{Repo: "owner/repo", IssueNumber: 4, Status: store.StatusReview, PRNumber: 9, WorktreePath: worktree, FinishedAt: &old},
		{Repo: "owner/repo", IssueNumber: 5, Status: store.StatusFailed, FinishedAt: &old},
	}
	for i := range tasks {
		task := &tasks[i]
		if err := o.store.UpsertTask(ctx, task); err != nil {
			t.Fatal(err)
		}
		for _, file := range []string{"docs/plan.md", "logs/agent.log", ".docs-stage-stale/file"} {
			writeArtifact(t, filepath.Join(cfg.TaskDir(task.ID), file))
		}
	}
	if !o.tracker.ReserveClean(tasks[4].ID) {
		t.Fatal("could not reserve busy task")
	}
	defer o.tracker.release(tasks[4].ID)
	if err := o.store.SetKV(ctx, kvPRMergedPref+tasks[3].ID, "9"); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(worktree, ".deardev-docs")
	if err := os.Symlink(filepath.Join(cfg.TaskDir(tasks[3].ID), "docs"), link); err != nil {
		t.Fatal(err)
	}
	dry, err := o.GC(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range tasks {
		requireArtifact(t, filepath.Join(cfg.TaskDir(task.ID), "docs", "plan.md"), true)
	}
	requireArtifact(t, link, true)
	actual, err := o.GC(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if dry.ReclaimedBytes != actual.ReclaimedBytes || actual.ReclaimedBytes != 48 || len(dry.Removed) != len(actual.Removed) {
		t.Fatalf("dry-run %+v differs from actual %+v", dry, actual)
	}
	requireArtifact(t, cfg.TaskDir(tasks[0].ID), false)
	requireArtifact(t, filepath.Join(cfg.TaskDir(tasks[1].ID), "docs"), true)
	requireArtifact(t, filepath.Join(cfg.TaskDir(tasks[1].ID), ".docs-stage-stale"), false)
	requireArtifact(t, filepath.Join(cfg.TaskDir(tasks[2].ID), ".docs-stage-stale"), true)
	requireArtifact(t, filepath.Join(cfg.TaskDir(tasks[3].ID), "logs"), true)
	requireArtifact(t, filepath.Join(cfg.TaskDir(tasks[3].ID), "docs"), false)
	requireArtifact(t, link, false)
	requireArtifact(t, worktree, true)
	requireArtifact(t, filepath.Join(cfg.TaskDir(tasks[4].ID), ".docs-stage-stale"), true)
}

func TestCleanupRemovesTaskArtifacts(t *testing.T) {
	ctx := context.Background()
	_, repo := initTestGitRepo(t)
	cfg := &config.Config{Repos: []config.RepoConfig{{Name: "owner/repo", LocalPath: repo}}}
	o := workflowOrchestrator(t, cfg, nil, nil)
	for _, merged := range []bool{false, true} {
		task := &store.Task{Repo: "owner/repo", IssueNumber: 1, Status: store.StatusReview, PRNumber: 8}
		if merged {
			task.IssueNumber = 2
		}
		task.WorktreePath = filepath.Join(t.TempDir(), "wt")
		if _, err := o.worktree.EnsureWorktree(ctx, repo, task.WorktreePath, fmt.Sprintf("cleanup-%d", task.IssueNumber), "main", ""); err != nil {
			t.Fatal(err)
		}
		if err := o.store.UpsertTask(ctx, task); err != nil {
			t.Fatal(err)
		}
		dir := cfg.TaskDir(task.ID)
		writeArtifact(t, filepath.Join(dir, "docs", "plan.md"))
		writeArtifact(t, filepath.Join(dir, "logs", "runner.log"))
		if merged {
			if _, err := o.worktree.LinkDocsDir(ctx, task.WorktreePath, filepath.Join(dir, "docs")); err != nil {
				t.Fatal(err)
			}
			if msg, done := o.cleanupMergedWorktree(ctx, task); !done || msg != "removed" {
				t.Fatalf("merged cleanup = %s, %t", msg, done)
			}
			requireArtifact(t, filepath.Join(dir, "logs"), true)
			requireArtifact(t, filepath.Join(dir, "docs"), false)
		} else {
			if _, err := o.CleanupTask(ctx, task.ID); err != nil {
				t.Fatal(err)
			}
			requireArtifact(t, dir, false)
		}
		requireArtifact(t, task.WorktreePath, false)
		saved, err := o.store.GetTask(ctx, task.ID)
		if err != nil || saved.Status != store.StatusCleaned {
			t.Fatalf("saved task = %+v, %v", saved, err)
		}
	}
}
