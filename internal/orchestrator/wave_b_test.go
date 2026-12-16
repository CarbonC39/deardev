package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/docs"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func mustWave(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func waveRepo(t *testing.T, script string) (*config.Config, string) {
	t.Helper()
	origin, repo := initTestGitRepo(t)
	bin := filepath.Join(t.TempDir(), "agent")
	mustWave(t, os.WriteFile(bin, []byte("#!/bin/sh\nset -eu\n"+script), 0700))
	cfg := &config.Config{DefaultAgent: "agy", MaxConcurrentTasks: 1, Repos: []config.RepoConfig{{Name: "owner/repo", LocalPath: repo, DefaultBase: "main"}}, Runners: config.RunnersConfig{"agy": {"bin": bin}}}
	return cfg, origin
}

func waveTask(t *testing.T, o *Orchestrator, status string) *store.Task {
	t.Helper()
	cfg := o.runtime(t.Context()).Config
	task := &store.Task{Repo: "owner/repo", IssueNumber: 1, Agent: "agy", Branch: "issue-1", BaseBranch: "main", Status: status, WorktreePath: cfg.WorktreeDir("owner/repo", 1)}
	mustWave(t, o.store.UpsertTask(t.Context(), task))
	return task
}

func launchWave(t *testing.T, o *Orchestrator, task *store.Task) {
	t.Helper()
	state := o.runtime(t.Context())
	repo, _ := state.Config.ResolveRepo(task.Repo)
	if !o.tracker.ReserveRun(task.ID, task.Repo) {
		t.Fatal("could not reserve task")
	}
	o.launchExecution(state, repo, task, "initial", "original instruction", false, 0)
}

func TestUnchangedHeadWithExistingAheadCommits(t *testing.T) {
	cfg, origin := waveRepo(t, "exit 0\n")
	var remoteCalls atomic.Int32
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remoteCalls.Add(1)
		http.Error(w, "unexpected Forgejo request", 500)
	}))
	defer fj.Close()
	cfg.Forgejo.TriggerLabel = "ai"
	o := workflowOrchestrator(t, cfg, forgejo.NewClient(fj.URL, "token"), nil)
	o.power = power.NewGuard(power.Options{Enabled: true, GracePeriod: time.Hour}, nil, nil)
	defer o.power.Close()
	task := waveTask(t, o, store.StatusQueued)
	task.AutoShutdown = true
	mustWave(t, o.store.UpsertTask(t.Context(), task))
	_, err := o.worktree.EnsureWorktree(t.Context(), cfg.Repos[0].LocalPath, task.WorktreePath, task.Branch, "main", "")
	mustWave(t, err)
	_, err = repoGit(t.Context(), task.WorktreePath, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "--allow-empty", "-m", "existing commit")
	mustWave(t, err)
	launchWave(t, o, task)
	o.wg.Wait()
	saved, err := o.store.GetTask(t.Context(), task.ID)
	mustWave(t, err)
	refs, err := repoGit(t.Context(), origin, "for-each-ref", "refs/heads/"+task.Branch)
	mustWave(t, err)
	if saved.Status != store.StatusReview || saved.PRNumber != 0 || refs != "" || remoteCalls.Load() != 0 || o.power.State().WhenIdleArmed {
		t.Fatalf("unchanged head delivered side effects: status=%s PR=%d remote ref=%q requests=%d shutdown=%+v", saved.Status, saved.PRNumber, refs, remoteCalls.Load(), o.power.State())
	}
}

func TestInitialHeadReadFailure(t *testing.T) {
	cfg, _ := waveRepo(t, "touch agent-launched\n")
	cfg.Repos[0].BootstrapCmd = "git update-ref -d HEAD"
	o := workflowOrchestrator(t, cfg, nil, nil)
	task := waveTask(t, o, store.StatusQueued)
	launchWave(t, o, task)
	o.wg.Wait()
	saved, err := o.store.GetTask(t.Context(), task.ID)
	mustWave(t, err)
	if saved.Status != store.StatusFailed || !strings.Contains(saved.LastError, "read initial HEAD") {
		t.Fatalf("task = %+v", saved)
	}
	requireArtifact(t, filepath.Join(task.WorktreePath, "agent-launched"), false)
}

type turnBarrierRunner struct {
	runner.Runner
	started chan int
	proceed <-chan struct{}
	turns   int
}

func (r *turnBarrierRunner) Start(ctx context.Context, req runner.RunRequest) (*runner.RunningProcess, error) {
	r.turns++
	select {
	case r.started <- r.turns:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-r.proceed:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return r.Runner.Start(ctx, req)
}

func TestSteerClaimedBeforeAnnouncement(t *testing.T) {
	cfg, _ := waveRepo(t, "exit 0\n")
	o := workflowOrchestrator(t, cfg, nil, nil)
	task := waveTask(t, o, store.StatusQueued)
	state := o.runtime(t.Context())
	underlying, err := state.runners.Get("agy")
	mustWave(t, err)
	proceed := make(chan struct{})
	r := &turnBarrierRunner{Runner: underlying, started: make(chan int, 8), proceed: proceed}
	state.runners = runner.NewRegistry(r)
	queued, allowAnnouncement, announced := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	o.afterEnqueueSupplement = func(int64) { close(queued); <-allowAnnouncement }
	waitTurn := func(want int) {
		t.Helper()
		select {
		case got := <-r.started:
			if got != want {
				t.Fatalf("turn=%d, want %d", got, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("turn %d never started", want)
		}
	}
	launchWave(t, o, task)
	waitTurn(1)
	go func() { _, err := o.SteerTask(t.Context(), task.ID, "unique steering instruction"); announced <- err }()
	awaitWave(t, queued)
	proceed <- struct{}{}
	waitTurn(2)
	close(allowAnnouncement)
	mustWave(t, <-announced)
	close(proceed)
	o.wg.Wait()
	run, err := o.store.LatestRun(t.Context(), task.ID)
	mustWave(t, err)
	prompt, err := os.ReadFile(run.PromptPath)
	mustWave(t, err)
	if r.turns != 2 || run.Kind != "steer" || run.Status != "succeeded" || strings.Count(string(prompt), "unique steering instruction") != 1 {
		t.Fatalf("turns=%d latest=%+v prompt=%q", r.turns, run, prompt)
	}
}

func awaitWave(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for test barrier")
	}
}

type waveDocRunner func(context.Context, string, ...string) ([]byte, []byte, error)

func (f waveDocRunner) Run(ctx context.Context, bin string, args ...string) ([]byte, []byte, error) {
	return f(ctx, bin, args...)
}

func TestLiveAppendDuringCompletionAndCleanup(t *testing.T) {
	cfg, _ := waveRepo(t, "exit 0\n")
	o := workflowOrchestrator(t, cfg, nil, nil)
	task := waveTask(t, o, store.StatusRunning)
	task.SessionID = "session"
	mustWave(t, o.store.UpsertTask(t.Context(), task))
	entered, proceed := make(chan struct{}), make(chan struct{})
	var downloads atomic.Int32
	state := o.runtime(t.Context())
	state.docs.SetRunner(waveDocRunner(func(_ context.Context, _ string, args ...string) ([]byte, []byte, error) {
		if downloads.Add(1) == 1 {
			close(entered)
			<-proceed
		}
		return nil, nil, os.WriteFile(filepath.Join(args[len(args)-1], "plan.md"), []byte("plan"), 0600)
	}))
	injector := &appendTestInjector{}
	ex := o.tracker.reserve(task.ID, task.Repo, phaseRunning)
	ex.state, ex.runner, ex.proc = state, injector, &runner.RunningProcess{}
	result := make(chan error, 1)
	go func() {
		_, err := o.AppendTask(t.Context(), task.ID, ipc.SupplementRequest{Content: "See https://docs.google.com/document/d/testPlan/edit"})
		result <- err
	}()
	awaitWave(t, entered)
	// Reproduce the executor's successful completion transition while the
	// document fetch is blocked.
	task.Status = store.StatusReview
	mustWave(t, o.store.UpsertTask(t.Context(), task))
	if _, _, _, pending := o.tracker.checkCompletion(task.ID, ex, 0, true); pending != nil || o.tracker.busy(task.ID) {
		t.Fatal("live append prevented execution ownership from being released")
	}
	if _, err := o.CleanupTask(t.Context(), task.ID); !errors.Is(err, ipc.ErrBadRequest) {
		t.Errorf("cleanup error = %v", err)
	}
	orphan := filepath.Join(cfg.TaskDir(task.ID), ".docs-stage-orphan", "file")
	writeArtifact(t, orphan)
	_, err := o.GC(t.Context(), false)
	mustWave(t, err)
	requireArtifact(t, orphan, true)
	close(proceed)
	mustWave(t, <-result)
	o.wg.Wait()
	run, err := o.store.LatestRun(t.Context(), task.ID)
	mustWave(t, err)
	if injector.injected || run.Kind != "append" || run.Status != "succeeded" {
		t.Fatalf("injected=%t run=%+v", injector.injected, run)
	}
}

func TestCleanupRejectsSymlinkedArtifactAncestors(t *testing.T) {
	for _, ancestor := range []string{"tasks", "task ID"} {
		t.Run(ancestor, func(t *testing.T) {
			cfg := &config.Config{Repos: []config.RepoConfig{{Name: "owner/repo"}}}
			o := workflowOrchestrator(t, cfg, nil, nil)
			task := waveTask(t, o, store.StatusReview)
			task.PRNumber = 4
			mustWave(t, o.store.UpsertTask(t.Context(), task))
			external := t.TempDir()
			link := filepath.Join(cfg.DataDir, "tasks")
			target := external
			if ancestor == "task ID" {
				mustWave(t, os.Mkdir(link, 0700))
				link = filepath.Join(link, task.ID)
			} else {
				external = filepath.Join(external, task.ID)
			}
			sentinel := filepath.Join(external, "docs", "sentinel")
			writeArtifact(t, sentinel)
			mustWave(t, os.Symlink(target, link))
			_, err := o.GC(t.Context(), false)
			if err == nil || !strings.Contains(err.Error(), "refusing symlinked") {
				t.Errorf("GC error=%v", err)
			}
			requireArtifact(t, sentinel, true)
			_, err = o.CleanupTask(t.Context(), task.ID)
			if err == nil || !strings.Contains(err.Error(), "refusing symlinked") {
				t.Errorf("cleanup error=%v", err)
			}
			requireArtifact(t, sentinel, true)
			if msg, done := o.cleanupMergedWorktree(t.Context(), task); done || msg != "failed (see daemon log)" {
				t.Errorf("merged cleanup = %q %t", msg, done)
			}
			requireArtifact(t, sentinel, true)
		})
	}
}

func TestCorruptLabelHistoryDoesNotDispatch(t *testing.T) {
	var dispatches, notices atomic.Int32
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/issues") {
			fmt.Fprint(w, `[{"number":1,"title":"task","state":"open"}]`)
			return
		}
		dispatches.Add(1)
		http.NotFound(w, r)
	}))
	defer fj.Close()
	mx := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		notices.Add(1)
		fmt.Fprint(w, `{"event_id":"$notice"}`)
	}))
	defer mx.Close()
	cfg := &config.Config{Repos: []config.RepoConfig{{Name: "owner/repo"}}, Forgejo: config.ForgejoConfig{TriggerLabel: "ai"}}
	o := workflowOrchestrator(t, cfg, forgejo.NewClient(fj.URL, "token"), matrix.NewClient(mx.URL, "token", "!room:test", nil))
	key := kvLabelSeenPref + "owner/repo:ai"
	mustWave(t, o.store.SetKV(t.Context(), key, "{corrupt"))
	mustWave(t, o.store.SetKV(t.Context(), kvLabelInitPref+"owner/repo:ai", "1"))
	o.PollForgejoOnce(t.Context())
	o.PollForgejoOnce(t.Context())
	got, _, err := o.store.GetKV(t.Context(), key)
	mustWave(t, err)
	if got != "{corrupt" || dispatches.Load() != 0 || notices.Load() != 1 {
		t.Fatalf("history=%q dispatches=%d notices=%d", got, dispatches.Load(), notices.Load())
	}
}

func TestMergedCleanupSucceededSyncFailedRetry(t *testing.T) {
	cfg, origin := waveRepo(t, "exit 0\n")
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/pulls/8") {
			t.Errorf("unexpected review request %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"number":8,"state":"closed","merged":true,"base":{"ref":"main"}}`)
	}))
	defer fj.Close()
	var notices atomic.Int32
	mx := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { notices.Add(1); fmt.Fprint(w, `{"event_id":"$merged"}`) }))
	defer mx.Close()
	o := workflowOrchestrator(t, cfg, forgejo.NewClient(fj.URL, "token"), matrix.NewClient(mx.URL, "token", "!room:test", nil))
	task := waveTask(t, o, store.StatusReview)
	task.PRNumber = 8
	mustWave(t, o.store.UpsertTask(t.Context(), task))
	_, err := o.worktree.EnsureWorktree(t.Context(), cfg.Repos[0].LocalPath, task.WorktreePath, task.Branch, "main", "")
	mustWave(t, err)
	_, err = repoGit(t.Context(), cfg.Repos[0].LocalPath, "remote", "set-url", "origin", origin+"-missing")
	mustWave(t, err)
	o.pollPRReviewsForRepo(t.Context(), cfg.Repos[0], "owner", "repo")
	saved, err := o.store.GetTask(t.Context(), task.ID)
	mustWave(t, err)
	_, marked, err := o.store.GetKV(t.Context(), kvPRMergedPref+task.ID)
	mustWave(t, err)
	requireArtifact(t, task.WorktreePath, false)
	if saved.Status != store.StatusCleaned || marked || notices.Load() != 0 {
		t.Fatalf("status=%s merged=%t notices=%d", saved.Status, marked, notices.Load())
	}
	_, err = repoGit(t.Context(), cfg.Repos[0].LocalPath, "remote", "set-url", "origin", origin)
	mustWave(t, err)
	o.pollPRReviewsForRepo(t.Context(), cfg.Repos[0], "owner", "repo")
	marker, _, err := o.store.GetKV(t.Context(), kvPRMergedPref+task.ID)
	mustWave(t, err)
	if marker != "8" || notices.Load() != 1 {
		t.Fatalf("merged=%q notices=%d", marker, notices.Load())
	}
}

func TestReworkDocumentBatchRollback(t *testing.T) {
	cfg, _ := waveRepo(t, "exit 0\n")
	cfg.Docs.MaxFiles = new(1)
	o := workflowOrchestrator(t, cfg, nil, nil)
	task := waveTask(t, o, store.StatusReview)
	dir := filepath.Join(cfg.TaskDir(task.ID), "docs")
	for _, name := range []string{"nested/plan.md", docsManifest} {
		writeArtifact(t, filepath.Join(dir, name))
	}
	var fetches atomic.Int32
	o.runtime(t.Context()).docs.SetRunner(waveDocRunner(func(_ context.Context, _ string, args ...string) ([]byte, []byte, error) {
		fetches.Add(1)
		return nil, nil, os.WriteFile(filepath.Join(args[len(args)-1], "new.md"), []byte("new"), 0600)
	}))
	_, err := o.ReworkTask(t.Context(), task.ID, ipc.ReworkRequest{Note: "https://docs.google.com/document/d/firstDoc/edit https://docs.google.com/document/d/secondDoc/edit"})
	if !errors.Is(err, docs.ErrLimitExceeded) || fetches.Load() != 1 {
		t.Fatalf("rework=%v fetches=%d", err, fetches.Load())
	}
	for _, name := range []string{"nested/plan.md", docsManifest} {
		content, err := os.ReadFile(filepath.Join(dir, name))
		mustWave(t, err)
		if string(content) != "artifact" {
			t.Fatalf("%s changed: %q", name, content)
		}
	}
	entries, err := os.ReadDir(dir)
	mustWave(t, err)
	if len(entries) != 2 {
		t.Fatalf("unexpected published files: %v", entries)
	}
	entries, err = os.ReadDir(filepath.Dir(dir))
	mustWave(t, err)
	if len(entries) != 1 {
		t.Fatalf("staging files leaked: %v", entries)
	}
}

func TestGCReopenedPRPreservesDocs(t *testing.T) {
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"number":8,"state":"open"}`) }))
	defer fj.Close()
	cfg := &config.Config{Docs: config.DocsConfig{Retention: config.Duration(time.Hour)}}
	o := workflowOrchestrator(t, cfg, forgejo.NewClient(fj.URL, "token"), nil)
	task := waveTask(t, o, store.StatusReview)
	old := time.Now().Add(-2 * time.Hour)
	task.PRNumber, task.FinishedAt = 8, &old
	mustWave(t, o.store.UpsertTask(t.Context(), task))
	key := kvPRClosedPref + task.ID
	mustWave(t, o.store.SetKV(t.Context(), key, "8:"+old.UTC().Format(time.RFC3339)))
	doc := filepath.Join(cfg.TaskDir(task.ID), "docs", "plan.md")
	writeArtifact(t, doc)

	// Dry-run must preserve both docs and persistent KV state.
	_, err := o.GC(t.Context(), true)
	mustWave(t, err)
	requireArtifact(t, doc, true)
	_, ok, err := o.store.GetKV(t.Context(), key)
	mustWave(t, err)
	if !ok {
		t.Fatal("dry-run GC deleted closed marker from KV")
	}

	// Real GC clears stale closed marker and preserves docs.
	_, err = o.GC(t.Context(), false)
	mustWave(t, err)
	requireArtifact(t, doc, true)
	_, ok, err = o.store.GetKV(t.Context(), key)
	mustWave(t, err)
	if ok {
		t.Fatal("reopened PR retained its closed marker")
	}
}

func TestGCClosedMarkerWithoutForgejoClientPreservesArtifacts(t *testing.T) {
	cfg := &config.Config{Docs: config.DocsConfig{Retention: config.Duration(time.Hour)}}
	o := workflowOrchestrator(t, cfg, nil, nil)
	worktree := t.TempDir()
	task := waveTask(t, o, store.StatusReview)
	old := time.Now().Add(-2 * time.Hour)
	task.PRNumber, task.WorktreePath, task.FinishedAt = 8, worktree, &old
	mustWave(t, o.store.UpsertTask(t.Context(), task))
	key := kvPRClosedPref + task.ID
	mustWave(t, o.store.SetKV(t.Context(), key, "8:"+old.UTC().Format(time.RFC3339)))
	doc := filepath.Join(cfg.TaskDir(task.ID), "docs", "plan.md")
	logFile := filepath.Join(cfg.TaskDir(task.ID), "logs", "run.log")
	writeArtifact(t, doc)
	writeArtifact(t, logFile)
	link := filepath.Join(worktree, ".deardev-docs")
	mustWave(t, os.Symlink(filepath.Join(cfg.TaskDir(task.ID), "docs"), link))

	res, err := o.GC(t.Context(), false)
	mustWave(t, err)
	if len(res.Removed) != 0 {
		t.Fatalf("GC removed %v without Forgejo confirmation", res.Removed)
	}
	requireArtifact(t, doc, true)
	requireArtifact(t, logFile, true)
	requireArtifact(t, link, true)
}

func TestGCReservationDoesNotConsumeLabel(t *testing.T) {
	cfg, _ := waveRepo(t, "exit 0\n")
	cfg.Forgejo.TriggerLabel = "ai"
	var requests atomic.Int32
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/issues"):
			fmt.Fprint(w, `[{"number":1,"title":"task","state":"open"}]`)
		case strings.HasSuffix(r.URL.Path, "/issues/1"):
			requests.Add(1)
			fmt.Fprint(w, `{"number":1,"title":"task","body":"Implement task","state":"open"}`)
		default:
			fmt.Fprint(w, "[]")
		}
	}))
	defer fj.Close()
	off := false
	cfg.Repos[0].AutoCreatePR = &off
	o := workflowOrchestrator(t, cfg, forgejo.NewClient(fj.URL, "token"), nil)
	task := waveTask(t, o, store.StatusFailed)
	suffix := "owner/repo:ai"
	mustWave(t, o.store.SetKV(t.Context(), kvLabelInitPref+suffix, "1"))
	mustWave(t, o.store.SetKV(t.Context(), kvLabelSeenPref+suffix, "[]"))

	// Maintenance reservation (phaseCleaning) must defer without marking seen.
	if !o.tracker.ReserveClean(task.ID) {
		t.Fatal("could not reserve maintenance")
	}
	o.pollTriggerLabelForRepo(t.Context(), cfg.Repos[0], "owner", "repo", "ai")
	o.tracker.release(task.ID)
	value, _, err := o.store.GetKV(t.Context(), kvLabelSeenPref+suffix)
	mustWave(t, err)
	if value != "[]" || requests.Load() != 0 {
		t.Fatalf("busy maintenance consumed the label: %q, %d requests", value, requests.Load())
	}

	// Unsettled execution reservation (phaseReserving) must also defer without marking seen.
	if !o.tracker.ReserveRun(task.ID, "owner/repo") {
		t.Fatal("could not reserve unsettled run")
	}
	o.pollTriggerLabelForRepo(t.Context(), cfg.Repos[0], "owner", "repo", "ai")
	o.tracker.release(task.ID)
	value, _, err = o.store.GetKV(t.Context(), kvLabelSeenPref+suffix)
	mustWave(t, err)
	if value != "[]" || requests.Load() != 0 {
		t.Fatalf("unsettled reservation consumed the label: %q, %d requests", value, requests.Load())
	}

	o.pollTriggerLabelForRepo(t.Context(), cfg.Repos[0], "owner", "repo", "ai")
	o.wg.Wait()
	if requests.Load() != 1 {
		t.Fatalf("dispatch requests after reservations=%d", requests.Load())
	}
}
