package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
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
	var retiredTables int
	if err := st.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'
		AND name IN ('config_overrides', 'repo_overrides', 'templates')`).Scan(&retiredTables); err != nil || retiredTables != 0 {
		t.Fatalf("retired tables in a fresh database: %d, %v", retiredTables, err)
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
	if got := MakeTaskID("CarbonC/deardev", 42); got != "carbonc-deardev-6146c1e41e78e07a-42" {
		t.Fatalf("MakeTaskID = %q, want carbonc-deardev-6146c1e41e78e07a-42", got)
	}
	st := openTestStore(t)
	if got := st.MakeTaskID("Other/deardev", 7); got != "other-deardev-0fbf4f72dc2f555e-7" {
		t.Fatalf("Store.MakeTaskID = %q, want other-deardev-0fbf4f72dc2f555e-7", got)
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
		Repo:         "CarbonC/deardev",
		IssueNumber:  1,
		IssueTitle:   "First issue",
		IssueURL:     "https://forge.example/CarbonC/deardev/issues/1",
		Branch:       "deardev/issue-1",
		BaseBranch:   "main",
		WorktreePath: "/tmp/wt1",
		Agent:        "agy",
		Status:       StatusQueued,
		AutoShutdown: true,
		Kind:         TaskKindIssue,
		StartedAt:    &now,
	}
	if err := st.UpsertTask(ctx, t1); err != nil {
		t.Fatalf("UpsertTask t1: %v", err)
	}
	if t1.ID != MakeTaskID(t1.Repo, t1.IssueNumber) {
		t.Fatalf("assigned ID = %q, want %q", t1.ID, MakeTaskID(t1.Repo, t1.IssueNumber))
	}

	got, err := st.GetTask(ctx, t1.ID)
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if got.IssueTitle != "First issue" || !got.AutoShutdown || got.Kind != TaskKindIssue {
		t.Fatalf("unexpected task: %+v", got)
	}
	if got.StartedAt == nil || !got.StartedAt.Equal(now) || got.FinishedAt != nil {
		t.Fatalf("unexpected timestamps: started=%v finished=%v", got.StartedAt, got.FinishedAt)
	}

	// Update t1 to review, insert t2 (running) and t3 (failed).
	fin := now.Add(5 * time.Second)
	t1.Status = StatusIdle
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
	if byIssue.PRNumber != 10 || byIssue.Status != StatusIdle {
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

	if err := st.FinishRun(ctx, id2, StatusIdle, 0, ""); err != nil {
		t.Fatalf("FinishRun r2: %v", err)
	}
	latest, err = st.LatestRun(ctx, "CarbonC-deardev-1")
	if err != nil {
		t.Fatalf("LatestRun after finish: %v", err)
	}
	if latest.Status != StatusIdle || latest.ExitCode != 0 || latest.FinishedAt == nil {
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
		INSERT INTO tasks (id, repo, issue_number, status, created_at, updated_at) VALUES
			('owner-repo-2', 'owner/repo', 2, 'stopped', '2026-01-02T00:00:00Z', '2026-01-02T00:00:00Z'),
			('owner-repo-1', 'owner/repo', 1, 'review', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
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
	if err != nil || first.ID != "owner-repo-1" || first.Kind != TaskKindIssue || first.Status != StatusIdle || first.MatrixThreadID != "" {
		t.Fatalf("backfilled #1 = (%+v, %v), want owner-repo-1", first, err)
	}
	second, err := migrated.GetTaskByShortID(ctx, 2)
	if err != nil || second.ID != "owner-repo-2" || second.Kind != TaskKindIssue || second.Status != StatusIdle {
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

func TestTaskIDCollisions(t *testing.T) {
	for _, pair := range [][2]string{{"a-b/c", "a/b-c"}, {"a_b/c", "a/b_c"}} {
		if MakeTaskID(pair[0], 1) == MakeTaskID(pair[1], 1) {
			t.Fatalf("task ID collision for %v", pair)
		}
	}
	if MakeTaskID("OWNER/Repo", 1) != MakeTaskID("owner/repo", 1) {
		t.Fatal("task ID changed with repo name casing")
	}
}

func TestSupplementClaimLifecycle(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	id, err := st.EnqueueSupplement(ctx, "task", "steer", "deliver me")
	if err != nil {
		t.Fatal(err)
	}
	claim := func(want int) {
		t.Helper()
		items, err := st.ClaimPendingSupplements(ctx, "task")
		if err != nil || len(items) != want || (want == 1 && items[0].ID != id) {
			t.Fatalf("claim = %v, %v, want %d items", items, err, want)
		}
	}
	claim(1)
	claim(0)
	if err := st.ReleaseSupplements(ctx, []int64{id}); err != nil {
		t.Fatal(err)
	}
	claim(1)
	if err := st.RecoverClaimedSupplements(ctx); err != nil {
		t.Fatal(err)
	}
	claim(1)
	if err := st.AckSupplements(ctx, []int64{id}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecoverClaimedSupplements(ctx); err != nil {
		t.Fatal(err)
	}
	claim(0)
}

func TestMigrateLabelKeysOnce(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	if err := st.SetKV(ctx, "legacy-init", "1"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetKV(ctx, "legacy-seen", "12,14"); err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{"original", "changed"} {
		if err := st.MigrateLabelKeys(ctx, "marker", "legacy-init", "legacy-seen", label+":init", label+":seen"); err != nil {
			t.Fatal(err)
		}
	}
	seen, ok, err := st.GetKV(ctx, "original:seen")
	if err != nil || !ok || seen != "12,14" {
		t.Fatalf("migrated history = %q, %t, %v", seen, ok, err)
	}
	if _, ok, err := st.GetKV(ctx, "changed:init"); err != nil || ok {
		t.Fatalf("new label inherited history: %t, %v", ok, err)
	}
}

func TestListPollableTasksByRepoIncludesOlderTasks(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	for i := range 120 {
		repo := "other/repo"
		if i == 0 || i == 119 {
			repo = "OWNER/Repo"
		}
		task := &Task{Repo: repo, IssueNumber: i + 1, Status: StatusIdle, PRNumber: i + 1}
		if err := st.UpsertTask(ctx, task); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.UpsertTask(ctx, &Task{Repo: "owner/repo", IssueNumber: 121, Status: StatusCleaned, PRNumber: 121}); err != nil {
		t.Fatal(err)
	}
	got, err := st.ListPollableTasksByRepo(ctx, "owner/repo")
	if err != nil || len(got) != 2 || got[0].IssueNumber != 120 || got[1].IssueNumber != 1 {
		t.Fatalf("pollable tasks = %v, %v", got, err)
	}
}

func TestWorkflowPersistence(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	task := &Task{Repo: "owner/repo", IssueNumber: 7, Status: StatusIdle, DispatchNote: "  dispatch\n    guidance"}
	if err := st.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if err := st.SetTaskMatrixThread(ctx, task.ID, "$root"); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveMatrixRef(ctx, "!room", "$note", "task", task.ID); err != nil {
		t.Fatal(err)
	}
	if claimed, err := st.ClaimKV(ctx, "matrix:issue_ev:$event", "pending"); err != nil || !claimed {
		t.Fatalf("claim = %t, %v", claimed, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if got, err := st.GetTaskByMatrixThread(ctx, "$root"); err != nil || got.ID != task.ID || got.DispatchNote != task.DispatchNote {
		t.Fatalf("task = %+v, %v", got, err)
	}
	if ref, err := st.GetMatrixRef(ctx, "!room", "$note"); err != nil || ref.Target != task.ID || ref.Kind != "task" {
		t.Fatalf("ref = %+v, %v", ref, err)
	}
	if _, err := st.GetMatrixRef(ctx, "!other", "$note"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("cross-room lookup: %v", err)
	}
	if claimed, err := st.ClaimKV(ctx, "matrix:issue_ev:$event", "pending"); err != nil || claimed {
		t.Fatalf("duplicate claim = %t, %v", claimed, err)
	}
}

func TestUpdateKVTx(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	if err := st.SetKV(ctx, "history", "previous"); err != nil {
		t.Fatal(err)
	}
	mutate := func(tx *sql.Tx, value string) error {
		var previous string
		if err := tx.QueryRowContext(ctx, "SELECT value FROM kv WHERE key = 'history'").Scan(&previous); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "UPDATE kv SET value = ? WHERE key = 'history'", previous+value)
		return err
	}
	rejected := errors.New("reject mutation")
	if err := st.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		if err := mutate(tx, " rejected"); err != nil {
			return err
		}
		return rejected
	}); !errors.Is(err, rejected) {
		t.Fatalf("rollback = %v", err)
	}
	if err := st.UpdateKVTx(ctx, func(tx *sql.Tx) error { return mutate(tx, " accepted") }); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := st.GetKV(ctx, "history"); err != nil || !ok || got != "previous accepted" {
		t.Fatalf("history = %q, %t, %v", got, ok, err)
	}
}

func TestFreeformTaskID(t *testing.T) {
	id := MakeFreeformTaskID("Owner/Repo", "AbC123")
	if id != MakeFreeformTaskID("owner/repo", "abc123") || id == MakeTaskID("owner/repo", 123) {
		t.Fatalf("unexpected freeform task ID %q", id)
	}
	if id == MakeFreeformTaskID("other/repo", "abc123") {
		t.Fatal("freeform task ID collision across repos")
	}
	dirty := MakeFreeformTaskID("../bad/repo", strings.Repeat("../:漢", 100))
	if strings.ContainsAny(dirty, "/\\:") || strings.Contains(dirty, "..") || len(dirty) > 255 {
		t.Fatalf("unsafe freeform task ID %q", dirty)
	}
	if MakeFreeformTaskID("o/r", "") == MakeFreeformTaskID("o/r", "") {
		t.Fatal("expected unique generated suffixes")
	}
}

func TestTaskMatrixThread(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	task := &Task{Repo: "owner/repo", Kind: TaskKindFreeform, Status: StatusWaiting}
	if err := st.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if err := st.SetTaskMatrixThread(ctx, task.ID, "$thread"); err != nil {
		t.Fatal(err)
	}
	// Updating the task from a snapshot taken before the binding preserves the thread.
	task.Status = StatusRunning
	if err := st.UpsertTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	got, err := st.GetTaskByMatrixThread(ctx, "$thread")
	if err != nil || got.ID != task.ID || got.Kind != TaskKindFreeform || got.Status != StatusRunning {
		t.Fatalf("thread task = %+v, %v", got, err)
	}
	other := &Task{Repo: task.Repo, IssueNumber: 2, Status: StatusQueued, MatrixThreadID: "$thread"}
	if err := st.UpsertTask(ctx, other); err == nil {
		t.Fatal("assigned the same thread to two tasks")
	}
	if err := st.SetTaskMatrixThread(ctx, task.ID, ""); err != nil {
		t.Fatal(err)
	}
	for _, thread := range []string{"$thread", ""} {
		if _, err := st.GetTaskByMatrixThread(ctx, thread); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("lookup %q = %v, want sql.ErrNoRows", thread, err)
		}
	}
	if err := st.SetTaskMatrixThread(ctx, "missing", "$thread"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("bind missing task = %v, want sql.ErrNoRows", err)
	}
}

func TestListOpenAndPollableTasks(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	cases := []struct {
		status string
		branch string
		pr     int
		open   bool
		poll   bool
	}{
		{StatusQueued, "", 0, true, false},
		{StatusRunning, "running", 0, true, true},
		{StatusWaiting, "", 12, true, true},
		{StatusIdle, "idle", 0, false, true},
		{StatusFailed, "", 34, false, true},
		{StatusCleaned, "cleaned", 56, false, false},
	}
	wantOpen, wantPoll := map[string]bool{}, map[string]bool{}
	for i, tc := range cases {
		task := &Task{Repo: "owner/repo", IssueNumber: i + 1, Status: tc.status, Branch: tc.branch, PRNumber: tc.pr}
		if err := st.UpsertTask(ctx, task); err != nil {
			t.Fatal(err)
		}
		if tc.open {
			wantOpen[task.ID] = true
		}
		if tc.poll {
			wantPoll[task.ID] = true
		}
	}

	check := func(tasks []*Task, err error, want map[string]bool) {
		t.Helper()
		if err != nil || len(tasks) != len(want) {
			t.Fatalf("listed %d tasks, want %d: %v", len(tasks), len(want), err)
		}
		for _, task := range tasks {
			if !want[task.ID] {
				t.Errorf("unexpected task %+v", task)
			}
			delete(want, task.ID)
		}
	}
	open, err := st.ListOpenTasks(ctx)
	check(open, err, wantOpen)
	pollable, err := st.ListPollableTasksByRepo(ctx, "OWNER/Repo")
	check(pollable, err, wantPoll)
}

func TestListAllPollableTasks(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Now().UTC()
	for _, task := range []*Task{
		{ID: "pr", Repo: "owner/first", PRNumber: 1, Status: StatusIdle, UpdatedAt: now.Add(-time.Hour)},
		{ID: "branch", Repo: "other/second", Branch: "dev/task", Status: StatusRunning, UpdatedAt: now},
		{ID: "cleaned", Repo: "owner/first", Branch: "dev/old", PRNumber: 2, Status: StatusCleaned, UpdatedAt: now},
		{ID: "empty", Repo: "other/second", Status: StatusIdle, UpdatedAt: now},
	} {
		updatedAt := task.UpdatedAt
		if err := st.UpsertTask(ctx, task); err != nil {
			t.Fatal(err)
		}
		// Set timestamps explicitly so ordering is independent of clock precision.
		if _, err := st.db.ExecContext(ctx, "UPDATE tasks SET updated_at = ? WHERE id = ?", formatTime(updatedAt), task.ID); err != nil {
			t.Fatal(err)
		}
	}
	tasks, err := st.ListAllPollableTasks(ctx)
	if err != nil || len(tasks) != 2 || tasks[0].ID != "branch" || tasks[1].ID != "pr" {
		t.Fatalf("pollable tasks = %+v, %v", tasks, err)
	}
}

func TestMatrixReactionMigrationsPreserveLegacyInboxAndSupplements(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "legacy-matrix.db")
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = raw.Exec(`
CREATE TABLE supplements (
	id INTEGER PRIMARY KEY, task_id TEXT NOT NULL, kind TEXT NOT NULL,
	content TEXT NOT NULL, consumed INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL
);
INSERT INTO supplements VALUES (1,'task','append','Old note',0,'2026-01-01T00:00:00Z');
CREATE TABLE mx_received (
	seq INTEGER PRIMARY KEY, room_id TEXT NOT NULL, event_id TEXT NOT NULL, connection_id TEXT NOT NULL,
	pending TEXT NOT NULL, UNIQUE (room_id,event_id)
);
INSERT INTO mx_received VALUES (1,'!room','$legacy','conn','Old reply');
`)
	closeErr := raw.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("seed legacy database: %v, close: %v", err, closeErr)
	}
	for range 2 {
		st, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		queued, err := st.MXReceivedByState(ctx, "conn", MXQueued, 0, 1)
		if err != nil || len(queued) != 1 || queued[0] != "$legacy" {
			t.Fatalf("migrated inbox: %v, %v", queued, err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
	}

	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	sups, err := st.PopPendingSupplements(ctx, "task")
	if err != nil || len(sups) != 1 || sups[0].Content != "Old note" || sups[0].SourceEventID != "" {
		t.Fatalf("migrated supplements: %v, %v", sups, err)
	}
	n, err := st.AckMXMessage(ctx, "conn", 1)
	if err != nil || n != 1 {
		t.Fatalf("ack migrated message: %d, %v", n, err)
	}
	pending, err := st.ListPendingMatrixReactions(ctx, "!room")
	if err != nil || len(pending) != 1 || pending[0].TargetEventID != "$legacy" || pending[0].DesiredEmoji != "👀" {
		t.Fatalf("migrated message reaction: %+v, %v", pending, err)
	}
	if _, err := st.FinishMXProcessing(ctx, "conn"); err != nil {
		t.Fatal(err)
	}
	done, err := st.MXReceivedByState(ctx, "conn", MXDone, 0, 1)
	if err != nil || len(done) != 1 || done[0] != "$legacy" {
		t.Fatalf("finished inbox: %v, %v", done, err)
	}
}
