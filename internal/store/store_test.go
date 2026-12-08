package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "nested", "deardev.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(%s): %v", dbPath, err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return st
}

func TestOpenWALAndIdempotentMigrations(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sub", "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}

	var mode string
	if err := st.db.QueryRow(`PRAGMA journal_mode;`).Scan(&mode); err != nil {
		t.Fatalf("PRAGMA journal_mode: %v", err)
	}
	if mode != "wal" {
		t.Fatalf("journal_mode = %q, want wal", mode)
	}

	var timeout int
	if err := st.db.QueryRow(`PRAGMA busy_timeout;`).Scan(&timeout); err != nil {
		t.Fatalf("PRAGMA busy_timeout: %v", err)
	}
	if timeout != 5000 {
		t.Fatalf("busy_timeout = %d, want 5000", timeout)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Second Open should succeed idempotently.
	st2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	_ = st2.Close()
}

func TestMakeTaskID(t *testing.T) {
	if got := MakeTaskID("CarbonC/deardev", 42); got != "CarbonC-deardev-42" {
		t.Fatalf("MakeTaskID = %q, want CarbonC-deardev-42", got)
	}
	st := openTestStore(t)
	if got := st.MakeTaskID("Other/deardev", 7); got != "Other-deardev-7" {
		t.Fatalf("Store.MakeTaskID = %q, want Other-deardev-7", got)
	}
}

func TestTasksCRUDAndListing(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if _, err := st.GetTask(ctx, "missing"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("GetTask(missing) err = %v, want sql.ErrNoRows", err)
	}
	if _, err := st.GetTaskByRepoIssue(ctx, "CarbonC/deardev", 99); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("GetTaskByRepoIssue(missing) err = %v, want sql.ErrNoRows", err)
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	t1 := &Task{
		Repo:            "CarbonC/deardev",
		IssueNumber:     1,
		IssueTitle:      "First issue",
		IssueURL:        "https://forge.example/CarbonC/deardev/issues/1",
		Branch:          "deardev/issue-1",
		BaseBranch:      "main",
		WorktreePath:    "/tmp/wt1",
		Agent:           "agy",
		Status:          StatusQueued,
		AutoShutdown:    true,
		SourceCommentID: 123,
		AllComments:     true,
		StartedAt:       &now,
	}
	if err := st.UpsertTask(ctx, t1); err != nil {
		t.Fatalf("UpsertTask t1: %v", err)
	}
	if t1.ID != "CarbonC-deardev-1" {
		t.Fatalf("assigned ID = %q, want CarbonC-deardev-1", t1.ID)
	}

	got, err := st.GetTask(ctx, t1.ID)
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if got.IssueTitle != "First issue" || !got.AutoShutdown || !got.AllComments || got.SourceCommentID != 123 {
		t.Fatalf("unexpected task: %+v", got)
	}
	if got.StartedAt == nil || !got.StartedAt.Equal(now) || got.FinishedAt != nil {
		t.Fatalf("unexpected timestamps: started=%v finished=%v", got.StartedAt, got.FinishedAt)
	}

	// Update t1 to review, insert t2 (running) and t3 (failed).
	fin := now.Add(5 * time.Second)
	t1.Status = StatusReview
	t1.PRNumber = 10
	t1.PRURL = "https://forge.example/CarbonC/deardev/pulls/10"
	t1.LastSummary = "Implemented"
	t1.FinishedAt = &fin
	if err := st.UpsertTask(ctx, t1); err != nil {
		t.Fatalf("UpsertTask update t1: %v", err)
	}

	t2 := &Task{Repo: "CarbonC/deardev", IssueNumber: 2, IssueTitle: "Second", Status: StatusRunning}
	if err := st.UpsertTask(ctx, t2); err != nil {
		t.Fatalf("UpsertTask t2: %v", err)
	}
	t3 := &Task{Repo: "CarbonC/deardev", IssueNumber: 3, IssueTitle: "Third", Status: StatusFailed, LastError: "boom"}
	if err := st.UpsertTask(ctx, t3); err != nil {
		t.Fatalf("UpsertTask t3: %v", err)
	}
	t4 := &Task{Repo: "CarbonC/deardev", IssueNumber: 4, IssueTitle: "Fourth", Status: StatusQueued}
	if err := st.UpsertTask(ctx, t4); err != nil {
		t.Fatalf("UpsertTask t4: %v", err)
	}

	byIssue, err := st.GetTaskByRepoIssue(ctx, "CarbonC/deardev", 1)
	if err != nil {
		t.Fatalf("GetTaskByRepoIssue: %v", err)
	}
	if byIssue.PRNumber != 10 || byIssue.Status != StatusReview {
		t.Fatalf("unexpected byIssue: %+v", byIssue)
	}

	all, err := st.ListTasks(ctx, 0)
	if err != nil {
		t.Fatalf("ListTasks(0): %v", err)
	}
	if len(all) != 4 {
		t.Fatalf("len(all) = %d, want 4", len(all))
	}
	if all[0].ID != t4.ID {
		t.Errorf("most recently updated should be first: got %s, want %s", all[0].ID, t4.ID)
	}

	limited, err := st.ListTasks(ctx, 2)
	if err != nil {
		t.Fatalf("ListTasks(2): %v", err)
	}
	if len(limited) != 2 {
		t.Fatalf("len(limited) = %d, want 2", len(limited))
	}

	active, err := st.ListActiveTasks(ctx)
	if err != nil {
		t.Fatalf("ListActiveTasks: %v", err)
	}
	if len(active) != 2 {
		t.Fatalf("len(active) = %d, want 2", len(active))
	}
	if active[0].ID != t4.ID || active[1].ID != t2.ID {
		t.Errorf("unexpected active tasks: %s, %s", active[0].ID, active[1].ID)
	}
}

func TestRunsLifecycle(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if _, err := st.LatestRun(ctx, "no-such-task"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("LatestRun(missing) err = %v, want sql.ErrNoRows", err)
	}
	if err := st.FinishRun(ctx, 999, StatusFailed, 1, "nope"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("FinishRun(missing) err = %v, want sql.ErrNoRows", err)
	}

	r1 := &Run{
		TaskID:     "CarbonC-deardev-1",
		Kind:       "initial",
		Agent:      "agy",
		Model:      "gpt-5",
		PromptPath: "/tmp/p1.md",
		LogPath:    "/tmp/r1.log",
		Status:     StatusRunning,
	}
	id1, err := st.CreateRun(ctx, r1)
	if err != nil {
		t.Fatalf("CreateRun r1: %v", err)
	}
	if err := st.FinishRun(ctx, id1, StatusFailed, 2, "compile error"); err != nil {
		t.Fatalf("FinishRun r1: %v", err)
	}

	r2 := &Run{
		TaskID:     "CarbonC-deardev-1",
		Kind:       "rework",
		Agent:      "codex",
		PromptPath: "/tmp/p2.md",
		LogPath:    "/tmp/r2.log",
	}
	id2, err := st.CreateRun(ctx, r2)
	if err != nil {
		t.Fatalf("CreateRun r2: %v", err)
	}

	latest, err := st.LatestRun(ctx, "CarbonC-deardev-1")
	if err != nil {
		t.Fatalf("LatestRun: %v", err)
	}
	if latest.ID != id2 || latest.Kind != "rework" || latest.Status != StatusRunning || latest.FinishedAt != nil {
		t.Fatalf("unexpected latest run: %+v", latest)
	}

	if err := st.FinishRun(ctx, id2, StatusReview, 0, ""); err != nil {
		t.Fatalf("FinishRun r2: %v", err)
	}
	latest, err = st.LatestRun(ctx, "CarbonC-deardev-1")
	if err != nil {
		t.Fatalf("LatestRun after finish: %v", err)
	}
	if latest.Status != StatusReview || latest.ExitCode != 0 || latest.FinishedAt == nil {
		t.Fatalf("unexpected finished run: %+v", latest)
	}
}

func TestSupplementsQueue(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	id1, err := st.EnqueueSupplement(ctx, "task-1", "append", "first note")
	if err != nil {
		t.Fatalf("EnqueueSupplement 1: %v", err)
	}
	id2, err := st.EnqueueSupplement(ctx, "task-1", "steer", "second note")
	if err != nil {
		t.Fatalf("EnqueueSupplement 2: %v", err)
	}
	if _, err := st.EnqueueSupplement(ctx, "task-2", "append", "other task"); err != nil {
		t.Fatalf("EnqueueSupplement other: %v", err)
	}

	popped, err := st.PopPendingSupplements(ctx, "task-1")
	if err != nil {
		t.Fatalf("PopPendingSupplements: %v", err)
	}
	if len(popped) != 2 {
		t.Fatalf("len(popped) = %d, want 2", len(popped))
	}
	if popped[0].ID != id1 || popped[0].Kind != "append" || popped[0].Content != "first note" || !popped[0].Consumed {
		t.Errorf("unexpected popped[0]: %+v", popped[0])
	}
	if popped[1].ID != id2 || popped[1].Kind != "steer" || popped[1].Content != "second note" || !popped[1].Consumed {
		t.Errorf("unexpected popped[1]: %+v", popped[1])
	}

	// Second pop should be empty, while task-2 remains untouched.
	poppedAgain, err := st.PopPendingSupplements(ctx, "task-1")
	if err != nil {
		t.Fatalf("PopPendingSupplements again: %v", err)
	}
	if len(poppedAgain) != 0 {
		t.Fatalf("expected 0 remaining supplements, got %d", len(poppedAgain))
	}

	otherPopped, err := st.PopPendingSupplements(ctx, "task-2")
	if err != nil {
		t.Fatalf("PopPendingSupplements task-2: %v", err)
	}
	if len(otherPopped) != 1 || otherPopped[0].Content != "other task" {
		t.Fatalf("unexpected task-2 supplements: %+v", otherPopped)
	}
}

func TestKVStore(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if v, ok, err := st.GetKV(ctx, "missing"); err != nil || ok || v != "" {
		t.Fatalf("GetKV(missing) = (%q, %v, %v)", v, ok, err)
	}

	if err := st.SetKV(ctx, "matrix_since", "s123"); err != nil {
		t.Fatalf("SetKV: %v", err)
	}
	v, ok, err := st.GetKV(ctx, "matrix_since")
	if err != nil || !ok || v != "s123" {
		t.Fatalf("GetKV = (%q, %v, %v)", v, ok, err)
	}

	if err := st.SetKV(ctx, "matrix_since", "s456"); err != nil {
		t.Fatalf("SetKV update: %v", err)
	}
	v, ok, err = st.GetKV(ctx, "matrix_since")
	if err != nil || !ok || v != "s456" {
		t.Fatalf("GetKV after update = (%q, %v, %v)", v, ok, err)
	}
}

func TestShortIDAssignmentPreservationAndMigration(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	t1 := &Task{Repo: "CarbonC/deardev", IssueNumber: 10, IssueTitle: "Ten", Status: StatusQueued}
	if err := st.UpsertTask(ctx, t1); err != nil {
		t.Fatalf("UpsertTask t1: %v", err)
	}
	t2 := &Task{Repo: "CarbonC/deardev", IssueNumber: 20, IssueTitle: "Twenty", Status: StatusQueued}
	if err := st.UpsertTask(ctx, t2); err != nil {
		t.Fatalf("UpsertTask t2: %v", err)
	}
	if t1.ShortID != 1 || t2.ShortID != 2 {
		t.Fatalf("unexpected short IDs: t1=%d t2=%d, want 1, 2", t1.ShortID, t2.ShortID)
	}

	// Re-upserting an existing task (even with ShortID=0 on the caller struct) must preserve ShortID=1.
	t1Update := &Task{ID: t1.ID, Repo: t1.Repo, IssueNumber: t1.IssueNumber, IssueTitle: "Ten Updated", Status: StatusRunning}
	if err := st.UpsertTask(ctx, t1Update); err != nil {
		t.Fatalf("UpsertTask t1Update: %v", err)
	}
	if t1Update.ShortID != 1 {
		t.Fatalf("ShortID changed on update: got %d, want 1", t1Update.ShortID)
	}

	got, err := st.GetTaskByShortID(ctx, 2)
	if err != nil {
		t.Fatalf("GetTaskByShortID(2): %v", err)
	}
	if got.ID != t2.ID || got.ShortID != 2 {
		t.Fatalf("GetTaskByShortID(2) = %+v, want %s", got, t2.ID)
	}
	if _, err := st.GetTaskByShortID(ctx, 999); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("GetTaskByShortID(999) err = %v, want sql.ErrNoRows", err)
	}

	// Verify legacy database without short_id column migrates cleanly and backfills sequentially.
	legacyPath := filepath.Join(t.TempDir(), "legacy.db")
	rawDB, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		t.Fatalf("sql.Open legacy: %v", err)
	}
	_, err = rawDB.Exec(`
		CREATE TABLE tasks (
			id TEXT PRIMARY KEY,
			repo TEXT NOT NULL,
			issue_number INTEGER NOT NULL,
			issue_title TEXT NOT NULL DEFAULT '',
			issue_url TEXT NOT NULL DEFAULT '',
			branch TEXT NOT NULL DEFAULT '',
			base_branch TEXT NOT NULL DEFAULT 'main',
			worktree_path TEXT NOT NULL DEFAULT '',
			agent TEXT NOT NULL DEFAULT '',
			model TEXT NOT NULL DEFAULT '',
			session_id TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'queued',
			pr_number INTEGER NOT NULL DEFAULT 0,
			pr_url TEXT NOT NULL DEFAULT '',
			auto_shutdown INTEGER NOT NULL DEFAULT 0,
			source_comment_id INTEGER NOT NULL DEFAULT 0,
			all_comments INTEGER NOT NULL DEFAULT 0,
			diff_stat TEXT NOT NULL DEFAULT '',
			last_summary TEXT NOT NULL DEFAULT '',
			last_error TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL,
			started_at TEXT,
			finished_at TEXT
		);
		INSERT INTO tasks (id, repo, issue_number, created_at, updated_at) VALUES
			('owner-repo-2', 'owner/repo', 2, '2026-01-02T00:00:00Z', '2026-01-02T00:00:00Z'),
			('owner-repo-1', 'owner/repo', 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
	`)
	if err != nil {
		t.Fatalf("seed legacy table: %v", err)
	}
	_ = rawDB.Close()

	migrated, err := Open(legacyPath)
	if err != nil {
		t.Fatalf("Open(legacy): %v", err)
	}
	defer migrated.Close()

	first, err := migrated.GetTaskByShortID(ctx, 1)
	if err != nil || first.ID != "owner-repo-1" {
		t.Fatalf("backfilled #1 = (%+v, %v), want owner-repo-1", first, err)
	}
	second, err := migrated.GetTaskByShortID(ctx, 2)
	if err != nil || second.ID != "owner-repo-2" {
		t.Fatalf("backfilled #2 = (%+v, %v), want owner-repo-2", second, err)
	}
	t3 := &Task{Repo: "owner/repo", IssueNumber: 3, Status: StatusQueued}
	if err := migrated.UpsertTask(ctx, t3); err != nil {
		t.Fatalf("UpsertTask after migration: %v", err)
	}
	if t3.ShortID != 3 {
		t.Fatalf("new task after migration got ShortID=%d, want 3", t3.ShortID)
	}
}
