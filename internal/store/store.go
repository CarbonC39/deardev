package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// Task status values.
const (
	StatusQueued  = "queued"
	StatusRunning = "running"
	StatusReview  = "review"
	StatusStopped = "stopped"
	StatusFailed  = "failed"
	StatusCleaned = "cleaned"
)

const timeFormat = "2006-01-02T15:04:05.000000000Z"

// Task represents an issue-driven coding task managed by deardev.
type Task struct {
	ID              string     `json:"id"`
	ShortID         int64      `json:"short_id"`
	Repo            string     `json:"repo"`
	IssueNumber     int        `json:"issue_number"`
	IssueTitle      string     `json:"issue_title"`
	IssueURL        string     `json:"issue_url"`
	PRNumber        int        `json:"pr_number"`
	PRURL           string     `json:"pr_url"`
	Branch          string     `json:"branch"`
	BaseBranch      string     `json:"base_branch"`
	WorktreePath    string     `json:"worktree_path"`
	Agent           string     `json:"agent"`
	Model           string     `json:"model"`
	SessionID       string     `json:"session_id"`
	Status          string     `json:"status"`
	AutoShutdown    bool       `json:"auto_shutdown"`
	LastError       string     `json:"last_error"`
	LastSummary     string     `json:"last_summary"`
	DiffStat        string     `json:"diff_stat"`
	SourceCommentID int64      `json:"source_comment_id"`
	AllComments     bool       `json:"all_comments"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
}

// Run represents a single execution attempt of an agent for a task.
type Run struct {
	ID         int64      `json:"id"`
	TaskID     string     `json:"task_id"`
	Kind       string     `json:"kind"`
	Agent      string     `json:"agent"`
	Model      string     `json:"model"`
	PromptPath string     `json:"prompt_path"`
	LogPath    string     `json:"log_path"`
	Status     string     `json:"status"`
	ExitCode   int        `json:"exit_code"`
	ErrorMsg   string     `json:"error_msg"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

// Supplement represents a queued append or steer instruction for a task.
type Supplement struct {
	ID        int64     `json:"id"`
	TaskID    string    `json:"task_id"`
	Kind      string    `json:"kind"`
	Content   string    `json:"content"`
	Consumed  bool      `json:"consumed"`
	CreatedAt time.Time `json:"created_at"`
}

// Store provides SQLite-backed persistence for tasks, runs, supplements, and key-value state.
type Store struct {
	db *sql.DB
}

// Open opens or creates the SQLite database at dbPath, configures WAL mode and busy_timeout,
// and applies schema migrations idempotently.
func Open(dbPath string) (*Store, error) {
	if dbPath == "" {
		return nil, errors.New("dbPath must not be empty")
	}
	if dbPath != ":memory:" && !strings.HasPrefix(dbPath, "file:") {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
			return nil, fmt.Errorf("create db parent dir: %w", err)
		}
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", dbPath, err)
	}
	// Single connection keeps :memory: consistent and prevents write lock contention in Go's pool.
	db.SetMaxOpenConns(1)

	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite %s: %w", dbPath, err)
	}

	if _, err := db.Exec(`PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;`); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("configure sqlite pragmas: %w", err)
	}

	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate sqlite schema: %w", err)
	}
	return s, nil
}

// Close closes the underlying SQLite database connection.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) migrate() error {
	const schema = `
CREATE TABLE IF NOT EXISTS tasks (
	id TEXT PRIMARY KEY,
	short_id INTEGER NOT NULL DEFAULT 0,
	repo TEXT NOT NULL,
	issue_number INTEGER NOT NULL,
	issue_title TEXT NOT NULL DEFAULT '',
	issue_url TEXT NOT NULL DEFAULT '',
	pr_number INTEGER NOT NULL DEFAULT 0,
	pr_url TEXT NOT NULL DEFAULT '',
	branch TEXT NOT NULL DEFAULT '',
	base_branch TEXT NOT NULL DEFAULT '',
	worktree_path TEXT NOT NULL DEFAULT '',
	agent TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	session_id TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL,
	auto_shutdown INTEGER NOT NULL DEFAULT 0,
	last_error TEXT NOT NULL DEFAULT '',
	last_summary TEXT NOT NULL DEFAULT '',
	diff_stat TEXT NOT NULL DEFAULT '',
	source_comment_id INTEGER NOT NULL DEFAULT 0,
	all_comments INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	started_at TEXT,
	finished_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_tasks_repo_issue ON tasks(repo, issue_number);
CREATE INDEX IF NOT EXISTS idx_tasks_status_updated ON tasks(status, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_tasks_updated ON tasks(updated_at DESC);

CREATE TABLE IF NOT EXISTS runs (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	task_id TEXT NOT NULL,
	kind TEXT NOT NULL,
	agent TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	prompt_path TEXT NOT NULL DEFAULT '',
	log_path TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL,
	exit_code INTEGER NOT NULL DEFAULT 0,
	error_msg TEXT NOT NULL DEFAULT '',
	started_at TEXT NOT NULL,
	finished_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_runs_task_id ON runs(task_id, id DESC);

CREATE TABLE IF NOT EXISTS supplements (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	task_id TEXT NOT NULL,
	kind TEXT NOT NULL,
	content TEXT NOT NULL,
	consumed INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_supplements_pending ON supplements(task_id, consumed, id ASC);

CREATE TABLE IF NOT EXISTS kv (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
`
	if _, err := s.db.Exec(schema); err != nil {
		return err
	}
	return s.migrateShortIDs()
}

func (s *Store) migrateShortIDs() error {
	// Add short_id column on existing databases created before short_id existed.
	rows, err := s.db.Query(`PRAGMA table_info(tasks)`)
	if err != nil {
		return fmt.Errorf("inspect tasks schema: %w", err)
	}
	hasShortID := false
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err == nil && name == "short_id" {
			hasShortID = true
		}
	}
	rows.Close()
	if !hasShortID {
		if _, err := s.db.Exec(`ALTER TABLE tasks ADD COLUMN short_id INTEGER NOT NULL DEFAULT 0`); err != nil {
			return fmt.Errorf("add tasks.short_id column: %w", err)
		}
	}

	if _, err := s.db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_short_id ON tasks(short_id) WHERE short_id > 0`); err != nil {
		return fmt.Errorf("create idx_tasks_short_id: %w", err)
	}

	// Backfill any pre-existing tasks without a short_id in creation order.
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var maxID int64
	if err := tx.QueryRow(`SELECT COALESCE(MAX(short_id), 0) FROM tasks`).Scan(&maxID); err != nil {
		return err
	}
	missingRows, err := tx.Query(`SELECT id FROM tasks WHERE short_id <= 0 ORDER BY created_at ASC, id ASC`)
	if err != nil {
		return err
	}
	var ids []string
	for missingRows.Next() {
		var id string
		if err := missingRows.Scan(&id); err == nil {
			ids = append(ids, id)
		}
	}
	missingRows.Close()

	for _, id := range ids {
		maxID++
		if _, err := tx.Exec(`UPDATE tasks SET short_id = ? WHERE id = ?`, maxID, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// MakeTaskID builds a deterministic, owner-qualified task ID such as "CarbonC-deardev-42".
func MakeTaskID(repo string, issueNum int) string {
	sanitized := strings.ReplaceAll(strings.TrimSpace(repo), "/", "-")
	return fmt.Sprintf("%s-%d", sanitized, issueNum)
}

// MakeTaskID builds a deterministic, owner-qualified task ID.
func (s *Store) MakeTaskID(repo string, issueNum int) string {
	return MakeTaskID(repo, issueNum)
}

// UpsertTask inserts or updates a task record, assigning a stable auto-incrementing
// ShortID on first creation and preserving it on subsequent updates.
func (s *Store) UpsertTask(ctx context.Context, t *Task) error {
	if t == nil {
		return errors.New("task must not be nil")
	}
	if strings.TrimSpace(t.ID) == "" {
		t.ID = MakeTaskID(t.Repo, t.IssueNumber)
	}
	now := time.Now().UTC()
	if t.CreatedAt.IsZero() {
		t.CreatedAt = now
	}
	t.UpdatedAt = now

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin upsert task %s: %w", t.ID, err)
	}
	defer tx.Rollback()

	var existingShortID int64
	err = tx.QueryRowContext(ctx, `SELECT short_id FROM tasks WHERE id = ?`, t.ID).Scan(&existingShortID)
	switch {
	case err == nil && existingShortID > 0:
		t.ShortID = existingShortID
	case err == nil || errors.Is(err, sql.ErrNoRows):
		if t.ShortID <= 0 {
			var maxID int64
			if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(short_id), 0) FROM tasks`).Scan(&maxID); err != nil {
				return fmt.Errorf("allocate short_id for %s: %w", t.ID, err)
			}
			t.ShortID = maxID + 1
		}
	default:
		return fmt.Errorf("lookup short_id for %s: %w", t.ID, err)
	}

	const q = `
INSERT INTO tasks (
	id, short_id, repo, issue_number, issue_title, issue_url,
	pr_number, pr_url, branch, base_branch, worktree_path,
	agent, model, session_id, status, auto_shutdown,
	last_error, last_summary, diff_stat, source_comment_id, all_comments,
	created_at, updated_at, started_at, finished_at
) VALUES (
	?, ?, ?, ?, ?, ?,
	?, ?, ?, ?, ?,
	?, ?, ?, ?, ?,
	?, ?, ?, ?, ?,
	?, ?, ?, ?
)
ON CONFLICT(id) DO UPDATE SET
	short_id = CASE WHEN tasks.short_id > 0 THEN tasks.short_id ELSE excluded.short_id END,
	repo = excluded.repo,
	issue_number = excluded.issue_number,
	issue_title = excluded.issue_title,
	issue_url = excluded.issue_url,
	pr_number = excluded.pr_number,
	pr_url = excluded.pr_url,
	branch = excluded.branch,
	base_branch = excluded.base_branch,
	worktree_path = excluded.worktree_path,
	agent = excluded.agent,
	model = excluded.model,
	session_id = excluded.session_id,
	status = excluded.status,
	auto_shutdown = excluded.auto_shutdown,
	last_error = excluded.last_error,
	last_summary = excluded.last_summary,
	diff_stat = excluded.diff_stat,
	source_comment_id = excluded.source_comment_id,
	all_comments = excluded.all_comments,
	updated_at = excluded.updated_at,
	started_at = excluded.started_at,
	finished_at = excluded.finished_at;
`
	if _, err := tx.ExecContext(ctx, q,
		t.ID, t.ShortID, t.Repo, t.IssueNumber, t.IssueTitle, t.IssueURL,
		t.PRNumber, t.PRURL, t.Branch, t.BaseBranch, t.WorktreePath,
		t.Agent, t.Model, t.SessionID, t.Status, boolToInt(t.AutoShutdown),
		t.LastError, t.LastSummary, t.DiffStat, t.SourceCommentID, boolToInt(t.AllComments),
		formatTime(t.CreatedAt), formatTime(t.UpdatedAt), formatNullTime(t.StartedAt), formatNullTime(t.FinishedAt),
	); err != nil {
		return fmt.Errorf("upsert task %s: %w", t.ID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit upsert task %s: %w", t.ID, err)
	}
	return nil
}

const taskSelectCols = `
	id, short_id, repo, issue_number, issue_title, issue_url,
	pr_number, pr_url, branch, base_branch, worktree_path,
	agent, model, session_id, status, auto_shutdown,
	last_error, last_summary, diff_stat, source_comment_id, all_comments,
	created_at, updated_at, started_at, finished_at
`

// GetTaskByShortID fetches a task by its stable numeric short_id.
func (s *Store) GetTaskByShortID(ctx context.Context, shortID int64) (*Task, error) {
	q := `SELECT ` + taskSelectCols + ` FROM tasks WHERE short_id = ?`
	t, err := scanTask(s.db.QueryRowContext(ctx, q, shortID))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("get task #%d: %w", shortID, err)
	}
	return t, nil
}

// GetTask fetches a task by ID. It returns sql.ErrNoRows if not found.
func (s *Store) GetTask(ctx context.Context, id string) (*Task, error) {
	q := `SELECT ` + taskSelectCols + ` FROM tasks WHERE id = ?`
	t, err := scanTask(s.db.QueryRowContext(ctx, q, id))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("get task %s: %w", id, err)
	}
	return t, nil
}

// GetTaskByRepoIssue fetches the most recently updated task for the given repository and issue number.
func (s *Store) GetTaskByRepoIssue(ctx context.Context, repo string, issueNum int) (*Task, error) {
	q := `SELECT ` + taskSelectCols + ` FROM tasks WHERE repo = ? COLLATE NOCASE AND issue_number = ? ORDER BY updated_at DESC LIMIT 1`
	t, err := scanTask(s.db.QueryRowContext(ctx, q, repo, issueNum))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("get task %s#%d: %w", repo, issueNum, err)
	}
	return t, nil
}

// ListTasks returns tasks ordered by updated_at DESC. If limit > 0, at most limit tasks are returned.
func (s *Store) ListTasks(ctx context.Context, limit int) ([]*Task, error) {
	q := `SELECT ` + taskSelectCols + ` FROM tasks ORDER BY updated_at DESC, id ASC`
	var rows *sql.Rows
	var err error
	if limit > 0 {
		q += ` LIMIT ?`
		rows, err = s.db.QueryContext(ctx, q, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, q)
	}
	if err != nil {
		return nil, fmt.Errorf("list tasks: %w", err)
	}
	defer rows.Close()
	return scanTasks(rows)
}

// ListActiveTasks returns all tasks with status "queued" or "running", ordered by updated_at DESC.
func (s *Store) ListActiveTasks(ctx context.Context) ([]*Task, error) {
	q := `SELECT ` + taskSelectCols + ` FROM tasks WHERE status IN (?, ?) ORDER BY updated_at DESC, id ASC`
	rows, err := s.db.QueryContext(ctx, q, StatusQueued, StatusRunning)
	if err != nil {
		return nil, fmt.Errorf("list active tasks: %w", err)
	}
	defer rows.Close()
	return scanTasks(rows)
}

// CreateRun inserts a new run record and returns its assigned ID.
func (s *Store) CreateRun(ctx context.Context, r *Run) (int64, error) {
	if r == nil {
		return 0, errors.New("run must not be nil")
	}
	if r.StartedAt.IsZero() {
		r.StartedAt = time.Now().UTC()
	}
	if r.Status == "" {
		r.Status = StatusRunning
	}

	const q = `
INSERT INTO runs (
	task_id, kind, agent, model, prompt_path, log_path,
	status, exit_code, error_msg, started_at, finished_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`
	res, err := s.db.ExecContext(ctx, q,
		r.TaskID, r.Kind, r.Agent, r.Model, r.PromptPath, r.LogPath,
		r.Status, r.ExitCode, r.ErrorMsg, formatTime(r.StartedAt), formatNullTime(r.FinishedAt),
	)
	if err != nil {
		return 0, fmt.Errorf("create run for task %s: %w", r.TaskID, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("get run last insert id: %w", err)
	}
	r.ID = id
	return id, nil
}

// FinishRun marks a run as finished with its final status, exit code, and error message.
func (s *Store) FinishRun(ctx context.Context, runID int64, status string, exitCode int, errMsg string) error {
	now := time.Now().UTC()
	const q = `UPDATE runs SET status = ?, exit_code = ?, error_msg = ?, finished_at = ? WHERE id = ?`
	res, err := s.db.ExecContext(ctx, q, status, exitCode, errMsg, formatTime(now), runID)
	if err != nil {
		return fmt.Errorf("finish run %d: %w", runID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("finish run %d rows affected: %w", runID, err)
	}
	if n == 0 {
		return fmt.Errorf("run %d: %w", runID, sql.ErrNoRows)
	}
	return nil
}

// LatestRun returns the most recent run for taskID, or sql.ErrNoRows if none exists.
func (s *Store) LatestRun(ctx context.Context, taskID string) (*Run, error) {
	const q = `
SELECT id, task_id, kind, agent, model, prompt_path, log_path, status, exit_code, error_msg, started_at, finished_at
FROM runs
WHERE task_id = ?
ORDER BY id DESC
LIMIT 1
`
	var r Run
	var startedStr string
	var finishedStr sql.NullString
	err := s.db.QueryRowContext(ctx, q, taskID).Scan(
		&r.ID, &r.TaskID, &r.Kind, &r.Agent, &r.Model, &r.PromptPath, &r.LogPath,
		&r.Status, &r.ExitCode, &r.ErrorMsg, &startedStr, &finishedStr,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("latest run for task %s: %w", taskID, err)
	}
	r.StartedAt, err = parseTime(startedStr)
	if err != nil {
		return nil, fmt.Errorf("parse run started_at: %w", err)
	}
	r.FinishedAt, err = parseNullTime(finishedStr)
	if err != nil {
		return nil, fmt.Errorf("parse run finished_at: %w", err)
	}
	return &r, nil
}

// EnqueueSupplement adds an append or steer instruction to a task's queue.
func (s *Store) EnqueueSupplement(ctx context.Context, taskID, kind, content string) (int64, error) {
	now := time.Now().UTC()
	const q = `INSERT INTO supplements (task_id, kind, content, consumed, created_at) VALUES (?, ?, ?, 0, ?)`
	res, err := s.db.ExecContext(ctx, q, taskID, kind, content, formatTime(now))
	if err != nil {
		return 0, fmt.Errorf("enqueue supplement for task %s: %w", taskID, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("get supplement last insert id: %w", err)
	}
	return id, nil
}

// PopPendingSupplements atomically consumes and returns all pending supplements for taskID ordered by id ASC.
func (s *Store) PopPendingSupplements(ctx context.Context, taskID string) ([]*Supplement, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin tx for pop supplements: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	const selQ = `
SELECT id, task_id, kind, content, created_at
FROM supplements
WHERE task_id = ? AND consumed = 0
ORDER BY id ASC
`
	rows, err := tx.QueryContext(ctx, selQ, taskID)
	if err != nil {
		return nil, fmt.Errorf("select pending supplements for %s: %w", taskID, err)
	}

	var items []*Supplement
	var maxID int64
	for rows.Next() {
		var sup Supplement
		var createdStr string
		if err := rows.Scan(&sup.ID, &sup.TaskID, &sup.Kind, &sup.Content, &createdStr); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan supplement: %w", err)
		}
		sup.CreatedAt, err = parseTime(createdStr)
		if err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("parse supplement created_at: %w", err)
		}
		sup.Consumed = true
		if sup.ID > maxID {
			maxID = sup.ID
		}
		items = append(items, &sup)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate supplements: %w", err)
	}
	_ = rows.Close()

	if len(items) > 0 {
		const updQ = `UPDATE supplements SET consumed = 1 WHERE task_id = ? AND consumed = 0 AND id <= ?`
		if _, err := tx.ExecContext(ctx, updQ, taskID, maxID); err != nil {
			return nil, fmt.Errorf("mark supplements consumed for %s: %w", taskID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit pop supplements for %s: %w", taskID, err)
	}
	return items, nil
}

// GetKV retrieves a value from the key-value store.
func (s *Store) GetKV(ctx context.Context, key string) (string, bool, error) {
	const q = `SELECT value FROM kv WHERE key = ?`
	var val string
	err := s.db.QueryRowContext(ctx, q, key).Scan(&val)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("get kv %q: %w", key, err)
	}
	return val, true, nil
}

// SetKV stores or updates a key-value pair.
func (s *Store) SetKV(ctx context.Context, key, value string) error {
	now := time.Now().UTC()
	const q = `
INSERT INTO kv (key, value, updated_at) VALUES (?, ?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
`
	if _, err := s.db.ExecContext(ctx, q, key, value, formatTime(now)); err != nil {
		return fmt.Errorf("set kv %q: %w", key, err)
	}
	return nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanTask(row rowScanner) (*Task, error) {
	var t Task
	var autoShutdown, allComments int
	var createdStr, updatedStr string
	var startedStr, finishedStr sql.NullString

	err := row.Scan(
		&t.ID, &t.ShortID, &t.Repo, &t.IssueNumber, &t.IssueTitle, &t.IssueURL,
		&t.PRNumber, &t.PRURL, &t.Branch, &t.BaseBranch, &t.WorktreePath,
		&t.Agent, &t.Model, &t.SessionID, &t.Status, &autoShutdown,
		&t.LastError, &t.LastSummary, &t.DiffStat, &t.SourceCommentID, &allComments,
		&createdStr, &updatedStr, &startedStr, &finishedStr,
	)
	if err != nil {
		return nil, err
	}

	t.AutoShutdown = autoShutdown != 0
	t.AllComments = allComments != 0

	t.CreatedAt, err = parseTime(createdStr)
	if err != nil {
		return nil, fmt.Errorf("parse created_at: %w", err)
	}
	t.UpdatedAt, err = parseTime(updatedStr)
	if err != nil {
		return nil, fmt.Errorf("parse updated_at: %w", err)
	}
	t.StartedAt, err = parseNullTime(startedStr)
	if err != nil {
		return nil, fmt.Errorf("parse started_at: %w", err)
	}
	t.FinishedAt, err = parseNullTime(finishedStr)
	if err != nil {
		return nil, fmt.Errorf("parse finished_at: %w", err)
	}
	return &t, nil
}

func scanTasks(rows *sql.Rows) ([]*Task, error) {
	var tasks []*Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, fmt.Errorf("scan task: %w", err)
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate tasks: %w", err)
	}
	return tasks, nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func formatTime(t time.Time) string {
	return t.UTC().Format(timeFormat)
}

func formatNullTime(t *time.Time) sql.NullString {
	if t == nil || t.IsZero() {
		return sql.NullString{}
	}
	return sql.NullString{String: formatTime(*t), Valid: true}
}

func parseTime(s string) (time.Time, error) {
	if t, err := time.Parse(timeFormat, s); err == nil {
		return t, nil
	}
	return time.Parse(time.RFC3339Nano, s)
}

func parseNullTime(ns sql.NullString) (*time.Time, error) {
	if !ns.Valid || ns.String == "" {
		return nil, nil
	}
	t, err := parseTime(ns.String)
	if err != nil {
		return nil, err
	}
	return &t, nil
}
