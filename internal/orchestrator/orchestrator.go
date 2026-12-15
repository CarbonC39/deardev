package orchestrator

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"forge.lomia.uk/CarbonC/deardev/internal/childenv"
	"forge.lomia.uk/CarbonC/deardev/internal/config"
	"forge.lomia.uk/CarbonC/deardev/internal/docs"
	"forge.lomia.uk/CarbonC/deardev/internal/forgejo"
	"forge.lomia.uk/CarbonC/deardev/internal/ipc"
	"forge.lomia.uk/CarbonC/deardev/internal/matrix"
	"forge.lomia.uk/CarbonC/deardev/internal/power"
	"forge.lomia.uk/CarbonC/deardev/internal/runner"
	"forge.lomia.uk/CarbonC/deardev/internal/settings"
	"forge.lomia.uk/CarbonC/deardev/internal/store"
	"forge.lomia.uk/CarbonC/deardev/internal/worktree"
)

const (
	kvMatrixNextBatch = "matrix:next_batch"
	kvLastReviewPref  = "forgejo:last_review:"
	kvPRMergedPref    = "forgejo:pr_merged:"
	kvPRClosedPref    = "forgejo:pr_closed:"
	kvLabelInitPref   = "forgejo:label_init:"
	kvLabelSeenPref   = "forgejo:label_seen:"
)

type taskLock struct {
	mu   sync.Mutex
	refs int
}

type activeExecution struct {
	state         *runtimeState
	mu            sync.Mutex
	proc          *runner.RunningProcess
	runner        runner.Runner
	stopRequested   bool
	steerPending    bool
	agentShutdown   *uint64
	autoShutdownGen *uint64
	afterShutdown   bool
	finishing       bool
}

// Orchestrator coordinates Forgejo polling, Matrix commands, git worktrees,
// document fetching, agent runners, and activity-aware power management.
type Orchestrator struct {
	store    *store.Store
	forgejo  *forgejo.Client
	worktree *worktree.Manager
	matrix   *matrix.Client
	power    *power.Guard
	logger   *log.Logger

	state           atomic.Pointer[runtimeState]
	configMu        sync.Mutex
	configPath      string
	baseConfig      *config.Config
	injectedRunners *runner.Registry
	injectedDocs    *docs.Fetcher
	cfgChangedCh    chan struct{}

	sem          dynamicSemaphore
	mu           sync.Mutex
	runCtx       context.Context
	active       map[string]*activeExecution
	inFlight     map[string]struct{}
	cleaning     map[string]struct{}
	queuedStop   map[string]context.CancelFunc
	taskLocks    map[string]*taskLock
	labelSeenMu  sync.Mutex
	scanMu       sync.Mutex
	scans        map[string]repoScan
	pendingRepos map[string]string
	wg           sync.WaitGroup
}

// Options configures optional dependencies for constructing an Orchestrator.
type Options struct {
	ConfigPath string
	BaseConfig *config.Config
	Config     *config.Config
	Store      *store.Store
	Forgejo    *forgejo.Client
	Docs       *docs.Fetcher
	Worktree   *worktree.Manager
	Runners    *runner.Registry
	Matrix     *matrix.Client
	Power      *power.Guard
	Logger     *log.Logger
}

// New constructs an Orchestrator with sensible defaults for any nil optional components.
func New(opts Options) (*Orchestrator, error) {
	if opts.Store == nil {
		return nil, errors.New("orchestrator: store is required")
	}

	logger := opts.Logger
	if logger == nil {
		logger = log.New(os.Stderr, "[deardev] ", log.LstdFlags)
	}

	base := opts.BaseConfig
	if base == nil {
		base = opts.Config
	}
	if opts.ConfigPath != "" {
		opts.ConfigPath = config.ResolveConfigPath(opts.ConfigPath)
	}
	if base == nil {
		if opts.ConfigPath == "" {
			return nil, errors.New("orchestrator: config is required")
		}
		var err error
		base, err = config.LoadBase(opts.ConfigPath)
		if err != nil {
			return nil, err
		}
	}
	base = base.Clone()
	effective, err := settings.Load(context.Background(), base, opts.Store)
	if err != nil {
		return nil, fmt.Errorf("load effective configuration: %w", err)
	}
	wtMgr := opts.Worktree
	if wtMgr == nil {
		wtMgr = worktree.NewManager()
	}

	if opts.Matrix != nil {
		opts.Matrix.SetLogger(logger)
	}

	o := &Orchestrator{
		baseConfig:      base,
		configPath:      opts.ConfigPath,
		injectedRunners: opts.Runners,
		injectedDocs:    opts.Docs,
		cfgChangedCh:    make(chan struct{}, 1),
		store:           opts.Store,
		forgejo:         opts.Forgejo,
		worktree:        wtMgr,
		matrix:          opts.Matrix,
		logger:          logger,
		runCtx:          context.Background(),
		active:          make(map[string]*activeExecution),
		inFlight:        make(map[string]struct{}),
		cleaning:        make(map[string]struct{}),
		queuedStop:      make(map[string]context.CancelFunc),
		taskLocks:       make(map[string]*taskLock),
	}

	o.power = opts.Power
	powerOpts := power.OptionsFromConfig(effective.Config.Power)
	if o.power == nil {
		o.power = power.NewGuard(powerOpts, o.activeTaskDescriptions, o.notifyMatrix)
		o.power.UpdateOptions(powerOpts)
	} else {
		for key, source := range effective.Meta.KeySources {
			if source == "db" && strings.HasPrefix(key, "power.") {
				o.power.UpdateOptions(powerOpts)
				break
			}
		}
	}

	o.sem.SetLimit(effective.Config.MaxConcurrentTasks)
	o.state.Store(o.makeRuntimeState(effective))

	return o, nil
}

func buildDefaultRegistry(cfg *config.Config) *runner.Registry {
	agyOpts := runner.AgyOptions{
		Bin:       cfg.Runners.Agy.Bin,
		Mode:      cfg.Runners.Agy.Mode,
		Model:     cfg.Runners.Agy.Model,
		Effort:    cfg.Runners.Agy.Effort,
		Agent:     cfg.Runners.Agy.Agent,
		ExtraArgs: cfg.Runners.Agy.ExtraArgs,
	}
	codexOpts := runner.CodexOptions{
		Bin:             cfg.Runners.Codex.Bin,
		Model:           cfg.Runners.Codex.Model,
		ApproveForMe:    config.BoolVal(cfg.Runners.Codex.ApproveForMe, true),
		Sandbox:         cfg.Runners.Codex.Sandbox,
		ReasoningEffort: cfg.Runners.Codex.ReasoningEffort,
		ExtraArgs:       cfg.Runners.Codex.ExtraArgs,
	}
	ocOpts := runner.OpencodeOptions{
		Bin:        cfg.Runners.Opencode.Bin,
		Model:      cfg.Runners.Opencode.Model,
		Agent:      cfg.Runners.Opencode.Agent,
		Auto:       config.BoolVal(cfg.Runners.Opencode.Auto, true),
		Standalone: config.BoolVal(cfg.Runners.Opencode.Standalone, true),
		ExtraArgs:  cfg.Runners.Opencode.ExtraArgs,
	}
	return runner.NewRegistry(
		runner.NewAgyRunner(agyOpts),
		runner.NewCodexRunner(codexOpts),
		runner.NewOpencodeRunner(ocOpts),
	)
}

func (o *Orchestrator) daemonContext() context.Context {
	o.mu.Lock()
	ctx := o.runCtx
	o.mu.Unlock()
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// Run starts all daemon loops (crash recovery, Forgejo polling, Matrix sync,
// periodic power-when-idle ticks, and IPC Unix socket server) until ctx is cancelled.
func (o *Orchestrator) Run(ctx context.Context) error {
	state := o.runtime(ctx)
	if ctx.Value(daemonLockKey{}) == state.Config.DataDir {
		return o.run(ctx, state)
	}
	return WithDaemonLock(ctx, state.Config.DataDir, func(ctx context.Context) error {
		return o.run(ctx, state)
	})
}

func (o *Orchestrator) run(ctx context.Context, state *runtimeState) error {
	o.mu.Lock()
	o.runCtx = ctx
	o.mu.Unlock()

	if err := o.recoverInterruptedTasks(ctx); err != nil {
		return fmt.Errorf("recover interrupted tasks: %w", err)
	}

	ipcSrv := ipc.NewServer(state.Config.SocketPath, o)
	if err := ipcSrv.Start(ctx); err != nil {
		return fmt.Errorf("start ipc server: %w", err)
	}
	defer ipcSrv.Close()
	o.logger.Printf("IPC listening on %s", state.Config.SocketPath)

	if o.forgejo != nil {
		o.wg.Add(1)
		go func() {
			defer o.wg.Done()
			o.runForgejoLoop(ctx)
		}()
	}

	if o.matrix != nil && state.Config.Matrix.Enabled {
		o.wg.Add(1)
		go func() {
			defer o.wg.Done()
			o.runMatrixLoop(ctx)
		}()
	}

	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				o.power.TickWhenIdle(ctx)
			}
		}
	}()

	<-ctx.Done()
	o.logger.Printf("shutting down daemon, stopping active and queued tasks...")
	_ = ipcSrv.Close()
	o.stopAllActive(5 * time.Second)
	o.power.Close()
	o.wg.Wait()
	return nil
}

type daemonLockKey struct{}

// WithDaemonLock lets daemon startup hold the lock before opening its database.
func WithDaemonLock(ctx context.Context, dataDir string, run func(context.Context) error) error {
	lock, err := lockDaemon(dataDir)
	if err != nil {
		return err
	}
	defer lock.Close()
	return run(context.WithValue(ctx, daemonLockKey{}, dataDir))
}

func lockDaemon(dataDir string) (*os.File, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dataDir, "daemon.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("another deardev daemon is already running for %s", dataDir)
		}
		return nil, fmt.Errorf("acquire daemon lock: %w", err)
	}
	if err := lock.Chmod(0o600); err != nil {
		_ = lock.Close()
		return nil, err
	}
	return lock, nil
}

func (o *Orchestrator) recoverInterruptedTasks(ctx context.Context) error {
	if err := o.store.RecoverClaimedSupplements(ctx); err != nil {
		return err
	}
	tasks, err := o.store.ListActiveTasks(ctx)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	for _, t := range tasks {
		if t.Status == store.StatusRunning || t.Status == store.StatusQueued {
			t.Status = store.StatusStopped
			t.LastError = "interrupted by daemon restart"
			t.FinishedAt = &now
			if err := o.store.UpsertTask(ctx, t); err != nil {
				return err
			}
			o.logger.Printf("marked stale task %s as stopped after restart", t.ID)
		}
	}
	return nil
}

func (o *Orchestrator) stopAllActive(grace time.Duration) {
	o.mu.Lock()
	execs := make([]*activeExecution, 0, len(o.active))
	for _, ex := range o.active {
		execs = append(execs, ex)
	}
	cancels := make([]context.CancelFunc, 0, len(o.queuedStop))
	for _, cancel := range o.queuedStop {
		cancels = append(cancels, cancel)
	}
	o.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}
	for _, ex := range execs {
		ex.mu.Lock()
		ex.stopRequested = true
		p := ex.proc
		ex.mu.Unlock()
		if p != nil {
			_ = p.Stop(grace)
		}
	}
}

func (o *Orchestrator) lockTask(taskID string) func() {
	o.mu.Lock()
	entry := o.taskLocks[taskID]
	if entry == nil {
		entry = &taskLock{}
		o.taskLocks[taskID] = entry
	}
	entry.refs++
	o.mu.Unlock()
	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		o.mu.Lock()
		defer o.mu.Unlock()
		entry.refs--
		if entry.refs == 0 {
			delete(o.taskLocks, taskID)
		}
	}
}

func (o *Orchestrator) activeTaskDescriptions(ctx context.Context, excludeTaskID string) ([]string, error) {
	tasks, err := o.store.ListActiveTasks(ctx)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, t := range tasks {
		if excludeTaskID != "" && t.ID == excludeTaskID {
			continue
		}
		out = append(out, fmt.Sprintf("%s (%s)", t.ID, t.Status))
	}
	return out, nil
}

func (o *Orchestrator) notifyMatrix(ctx context.Context, plain, htmlBody string) {
	o.notifyMatrixRef(ctx, plain, htmlBody, "", "")
}

func (o *Orchestrator) notifyMatrixRef(ctx context.Context, plain, htmlBody, kind, target string) {
	if o.matrix == nil {
		return
	}
	sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	var eventID string
	var err error
	if strings.TrimSpace(htmlBody) != "" {
		eventID, err = o.matrix.SendHTML(sendCtx, plain, htmlBody)
	} else {
		eventID, err = o.matrix.SendText(sendCtx, plain)
	}
	if err != nil {
		o.logger.Printf("matrix notify failed: %v", err)
	} else if eventID != "" && kind != "" && target != "" {
		if err := o.store.SaveMatrixRef(sendCtx, o.matrix.RoomID(), eventID, kind, target); err != nil {
			o.logger.Printf("save matrix reply reference: %v", err)
		}
	}
}

// =============================================================================
// Forgejo Polling Loop (Trigger Label + Native PR Request Changes)
// =============================================================================

func (o *Orchestrator) runForgejoLoop(ctx context.Context) {
	for ctx.Err() == nil {
		interval := o.state.Load().Config.Forgejo.PollInterval.Std()
		var tick <-chan time.Time
		var timer *time.Timer
		if interval > 0 {
			o.PollForgejoOnce(ctx)
			timer = time.NewTimer(interval)
			tick = timer.C
		}
		select {
		case <-ctx.Done():
		case <-tick:
		case <-o.cfgChangedCh:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

// PollForgejoOnce runs a single polling pass over configured repositories for
// trigger labels and native PR Request Changes reviews. Exported for testing.
func (o *Orchestrator) PollForgejoOnce(ctx context.Context) {
	ctx = o.pinRuntime(ctx)
	state := o.runtime(ctx)
	if o.forgejo == nil || ctx.Err() != nil {
		return
	}
	triggerLabels := state.Config.TriggerLabels()
	for _, repoCfg := range state.Config.Repos {
		if ctx.Err() != nil {
			return
		}
		owner, repo, ok := splitOwnerRepo(repoCfg.Name)
		if !ok {
			continue
		}

		for _, lbl := range triggerLabels {
			o.pollTriggerLabelForRepo(ctx, repoCfg, owner, repo, lbl)
		}

		o.pollPRReviewsForRepo(ctx, repoCfg, owner, repo)
	}
}

func (o *Orchestrator) pollTriggerLabelForRepo(ctx context.Context, repoCfg config.RepoConfig, owner, repo, triggerLabel string) {
	state := o.runtime(ctx)
	issues, err := o.forgejo.ListOpenIssuesByLabel(ctx, owner, repo, triggerLabel)
	if err != nil {
		o.logger.Printf("forgejo poll issues (%s, label %q): %v", repoCfg.Name, triggerLabel, err)
		return
	}

	currentSet := make(map[int]struct{}, len(issues))
	var openIssues []forgejo.Issue
	for _, iss := range issues {
		if iss.PullRequest != nil {
			continue
		}
		currentSet[iss.Number] = struct{}{}
		openIssues = append(openIssues, iss)
	}

	labelKeySuffix := repoCfg.Name + ":" + strings.ToLower(triggerLabel)
	initKey := kvLabelInitPref + labelKeySuffix
	seenKey := kvLabelSeenPref + labelKeySuffix
	o.labelSeenMu.Lock()
	if strings.EqualFold(triggerLabel, state.Config.Forgejo.TriggerLabel) {
		if err := o.store.MigrateLabelKeys(ctx, "forgejo:label_migrated:"+repoCfg.Name, kvLabelInitPref+repoCfg.Name, kvLabelSeenPref+repoCfg.Name, initKey, seenKey); err != nil {
			o.labelSeenMu.Unlock()
			o.logger.Printf("migrate Forgejo label history: %v", err)
			return
		}
	}
	_, initialized, err := o.store.GetKV(ctx, initKey)
	if err != nil {
		o.labelSeenMu.Unlock()
		return
	}
	// Cold start for a repo+label: record pre-existing labeled issues as baseline so
	// existing tags are never ambushed and auto-dispatched on first startup.
	if !initialized {
		if err := o.saveIntSetKV(ctx, seenKey, currentSet); err != nil {
			o.labelSeenMu.Unlock()
			o.logger.Printf("save initial Forgejo label history: %v", err)
			return
		}
		if err := o.store.SetKV(ctx, initKey, "1"); err != nil {
			o.logger.Printf("mark initial Forgejo label sync: %v", err)
		}
		o.labelSeenMu.Unlock()
		if len(currentSet) > 0 {
			nums := formatIssueNumbers(currentSet)
			msg := fmt.Sprintf("Initial sync for %s: skipped %d pre-existing %q-labeled issue(s) (%s). Re-apply the label or use !run to dispatch.",
				repoCfg.Name, len(currentSet), triggerLabel, nums)
			o.logger.Print(msg)
			o.notifyMatrix(ctx, "ℹ️ "+msg, "ℹ️ "+matrix.EscapeHTML(msg))
		}
		return
	}

	prevSet := o.loadIntSetKV(ctx, seenKey)
	nextSeen := make(map[int]struct{}, len(currentSet))
	for num := range prevSet {
		if _, stillPresent := currentSet[num]; stillPresent {
			nextSeen[num] = struct{}{}
		}
	}
	_ = o.saveIntSetKV(ctx, seenKey, nextSeen)
	o.labelSeenMu.Unlock()

	templateOverride, _ := state.Config.LabelTemplateFor(triggerLabel)

	for _, iss := range openIssues {
		if _, alreadySeen := prevSet[iss.Number]; alreadySeen {
			continue
		}
		existing, err := o.store.GetTaskByRepoIssue(ctx, repoCfg.Name, iss.Number)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			o.logger.Printf("look up issue task: %v", err)
			continue
		}
		if existing != nil && o.isTaskBusy(ctx, existing.ID) {
			o.addLabelSeen(ctx, seenKey, iss.Number)
			continue
		}
		if !o.isAuthorizedForIssue(ctx, owner, repo, iss) {
			continue
		}
		issueCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		_, err = o.RunTask(issueCtx, ipc.RunTaskRequest{
			Repo:         repoCfg.Name,
			IssueNumber:  iss.Number,
			Template:     templateOverride,
			AutoShutdown: repoCfg.AutoShutdown,
		})
		cancel()
		if err != nil {
			if errors.Is(err, ipc.ErrBadRequest) {
				o.addLabelSeen(ctx, seenKey, iss.Number)
			}
			o.logger.Printf("auto-dispatch %s#%d (label %q) failed: %v", repoCfg.Name, iss.Number, triggerLabel, err)
			o.notifyMatrix(ctx,
				fmt.Sprintf("⚠️ Could not dispatch %s#%d: %v", repoCfg.Name, iss.Number, err),
				fmt.Sprintf("⚠️ Could not dispatch %s: %s", matrix.FormatBold(fmt.Sprintf("%s#%d", repoCfg.Name, iss.Number)), matrix.EscapeHTML(err.Error())),
			)
			continue
		}
		o.addLabelSeen(ctx, seenKey, iss.Number)
	}
}

func (o *Orchestrator) addLabelSeen(ctx context.Context, seenKey string, issueNum int) {
	o.labelSeenMu.Lock()
	defer o.labelSeenMu.Unlock()
	set := o.loadIntSetKV(ctx, seenKey)
	set[issueNum] = struct{}{}
	_ = o.saveIntSetKV(ctx, seenKey, set)
}

func (o *Orchestrator) removeLabelSeen(ctx context.Context, seenKey string, issueNum int) {
	o.labelSeenMu.Lock()
	defer o.labelSeenMu.Unlock()
	set := o.loadIntSetKV(ctx, seenKey)
	delete(set, issueNum)
	_ = o.saveIntSetKV(ctx, seenKey, set)
}

func (o *Orchestrator) loadIntSetKV(ctx context.Context, key string) map[int]struct{} {
	set := make(map[int]struct{})
	raw, ok, err := o.store.GetKV(ctx, key)
	if err != nil || !ok || raw == "" {
		return set
	}
	var nums []int
	if err := json.Unmarshal([]byte(raw), &nums); err != nil {
		return set
	}
	for _, n := range nums {
		set[n] = struct{}{}
	}
	return set
}

func (o *Orchestrator) saveIntSetKV(ctx context.Context, key string, set map[int]struct{}) error {
	nums := make([]int, 0, len(set))
	for n := range set {
		nums = append(nums, n)
	}
	sort.Ints(nums)
	raw, err := json.Marshal(nums)
	if err != nil {
		return err
	}
	return o.store.SetKV(ctx, key, string(raw))
}

func formatIssueNumbers(set map[int]struct{}) string {
	nums := make([]int, 0, len(set))
	for n := range set {
		nums = append(nums, n)
	}
	sort.Ints(nums)
	parts := make([]string, len(nums))
	for i, n := range nums {
		parts[i] = fmt.Sprintf("#%d", n)
	}
	return strings.Join(parts, ", ")
}

func (o *Orchestrator) isAuthorizedForIssue(ctx context.Context, owner, repo string, iss forgejo.Issue) bool {
	state := o.runtime(ctx)
	if len(state.Config.Forgejo.AllowedAuthors) == 0 {
		return true
	}
	if isAllowedUser(iss.User.Username, state.Config.Forgejo.AllowedAuthors) {
		return true
	}
	comments, err := o.forgejo.ListIssueComments(ctx, owner, repo, iss.Number)
	if err != nil {
		return false
	}
	for _, c := range comments {
		reactions, err := o.forgejo.ListCommentReactions(ctx, owner, repo, c.ID)
		if err != nil {
			continue
		}
		if o.forgejo.HasReactionByAllowedUser(reactions, state.Config.Forgejo.SolutionReaction, state.Config.Forgejo.AllowedAuthors) {
			return true
		}
	}
	return false
}

func (o *Orchestrator) pollPRReviewsForRepo(ctx context.Context, repoCfg config.RepoConfig, owner, repo string) {
	state := o.runtime(ctx)
	tasks, err := o.store.ListReviewTasksByRepo(ctx, repoCfg.Name)
	if err != nil {
		return
	}
	for _, t := range tasks {
		if ctx.Err() != nil {
			return
		}
		if merged, _, _ := o.store.GetKV(ctx, kvPRMergedPref+t.ID); merged == strconv.Itoa(t.PRNumber) {
			continue
		}
		// Skip PRs already observed as merged or closed.
		if closedVal, ok, _ := o.store.GetKV(ctx, kvPRClosedPref+t.ID); ok {
			number, stamp, _ := strings.Cut(closedVal, ":")
			if closedAt, err := time.Parse(time.RFC3339, stamp); err == nil && number == strconv.Itoa(t.PRNumber) && !closedAt.After(time.Now()) && time.Since(closedAt) < 10*time.Minute {
				continue
			}
		}

		pr, err := o.forgejo.GetPR(ctx, owner, repo, t.PRNumber)
		if err != nil {
			continue
		}
		if pr.Merged {
			o.handleMergedPR(ctx, repoCfg, t, pr)
			continue
		}
		if !strings.EqualFold(pr.State, "open") {
			_ = o.store.SetKV(ctx, kvPRClosedPref+t.ID, fmt.Sprintf("%d:%s", t.PRNumber, time.Now().UTC().Format(time.RFC3339)))
			continue
		}

		if o.isTaskBusy(ctx, t.ID) {
			continue
		}

		reviews, err := o.forgejo.ListPRReviews(ctx, owner, repo, t.PRNumber)
		if err != nil {
			continue
		}
		lastID := o.getLastReviewID(ctx, t.ID)
		maxSeenID := lastID

		// Evaluate the latest decision per allowed reviewer so REQUEST_CHANGES
		// superseded by APPROVED in the same poll interval does not trigger rework.
		latestByReviewer := make(map[string]forgejo.PRReview)
		for _, rev := range reviews {
			if rev.ID <= lastID {
				continue
			}
			if rev.ID > maxSeenID {
				maxSeenID = rev.ID
			}
			if len(state.Config.Forgejo.AllowedAuthors) > 0 && !isAllowedUser(rev.User.Username, state.Config.Forgejo.AllowedAuthors) {
				continue
			}
			state := strings.ToUpper(strings.TrimSpace(rev.State))
			if state == "REQUEST_CHANGES" || state == "APPROVED" || state == "DISMISSED" {
				reviewerKey := strings.ToLower(rev.User.Username)
				if prev, ok := latestByReviewer[reviewerKey]; !ok || rev.ID > prev.ID {
					latestByReviewer[reviewerKey] = rev
				}
			}
		}

		triggered := false
		for _, rev := range latestByReviewer {
			if strings.EqualFold(rev.State, "REQUEST_CHANGES") {
				triggered = true
				break
			}
		}

		if triggered {
			o.logger.Printf("detected PR #%d REQUEST_CHANGES for task %s, triggering rework", t.PRNumber, t.ID)
			if _, err := o.ReworkTask(ctx, t.ID, ipc.ReworkRequest{}); err != nil {
				o.logger.Printf("auto-rework for %s failed: %v", t.ID, err)
				if errors.Is(err, ipc.ErrBadRequest) && maxSeenID > lastID {
					_ = o.setLastReviewID(ctx, t.ID, maxSeenID)
				}
			}
		} else if maxSeenID > lastID {
			_ = o.setLastReviewID(ctx, t.ID, maxSeenID)
		}
	}
}

func (o *Orchestrator) getLastReviewID(ctx context.Context, taskID string) int64 {
	v, ok, err := o.store.GetKV(ctx, kvLastReviewPref+taskID)
	if err != nil || !ok {
		return 0
	}
	id, _ := strconv.ParseInt(v, 10, 64)
	return id
}

func (o *Orchestrator) setLastReviewID(ctx context.Context, taskID string, id int64) error {
	return o.store.SetKV(ctx, kvLastReviewPref+taskID, strconv.FormatInt(id, 10))
}

func (o *Orchestrator) seedLastReviewIDIfUnset(ctx context.Context, owner, repo, taskID string, prNumber int) {
	if prNumber <= 0 {
		return
	}
	if _, ok, err := o.store.GetKV(ctx, kvLastReviewPref+taskID); err == nil && ok {
		return
	}
	reviews, err := o.forgejo.ListPRReviews(ctx, owner, repo, prNumber)
	if err != nil {
		return
	}
	var maxID int64
	for _, r := range reviews {
		if r.ID > maxID {
			maxID = r.ID
		}
	}
	_ = o.setLastReviewID(ctx, taskID, maxID)
}

func (o *Orchestrator) isTaskBusy(ctx context.Context, taskID string) bool {
	o.mu.Lock()
	_, active := o.active[taskID]
	_, queued := o.inFlight[taskID]
	_, cleaning := o.cleaning[taskID]
	o.mu.Unlock()
	if active || queued || cleaning {
		return true
	}
	t, err := o.store.GetTask(ctx, taskID)
	if err != nil {
		return false
	}
	return t.Status == store.StatusRunning || t.Status == store.StatusQueued
}

// reserveInFlight atomically reserves taskID so concurrent RunTask/ReworkTask
// calls cannot race through slow I/O before launching.
func (o *Orchestrator) reserveInFlight(ctx context.Context, taskID string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, active := o.active[taskID]; active {
		return false
	}
	if _, queued := o.inFlight[taskID]; queued {
		return false
	}
	if _, cleaning := o.cleaning[taskID]; cleaning {
		return false
	}
	if t, err := o.store.GetTask(ctx, taskID); err == nil {
		if t.Status == store.StatusRunning || t.Status == store.StatusQueued {
			return false
		}
	}
	o.inFlight[taskID] = struct{}{}
	return true
}

func (o *Orchestrator) reserveCleaning(ctx context.Context, taskID string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, active := o.active[taskID]; active {
		return false
	}
	if _, queued := o.inFlight[taskID]; queued {
		return false
	}
	if _, cleaning := o.cleaning[taskID]; cleaning {
		return false
	}
	if t, err := o.store.GetTask(ctx, taskID); err == nil {
		if t.Status == store.StatusRunning || t.Status == store.StatusQueued {
			return false
		}
	}
	if o.cleaning == nil {
		o.cleaning = make(map[string]struct{})
	}
	o.cleaning[taskID] = struct{}{}
	return true
}

func (o *Orchestrator) releaseCleaning(taskID string) {
	o.mu.Lock()
	delete(o.cleaning, taskID)
	o.mu.Unlock()
}

func (o *Orchestrator) releaseInFlight(taskID string) {
	o.mu.Lock()
	delete(o.inFlight, taskID)
	delete(o.pendingRepos, taskID)
	delete(o.queuedStop, taskID)
	o.mu.Unlock()
}

// =============================================================================
// Matrix Command Loop
// =============================================================================

func (o *Orchestrator) runMatrixLoop(ctx context.Context) {
	messages := make(chan matrix.IncomingMessage, 32)
	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-messages:
				if ctx.Err() != nil {
					return
				}
				func() {
					defer func() {
						if r := recover(); r != nil {
							o.logger.Printf("panic handling matrix message %s: %v", msg.EventID, r)
						}
					}()
					cmdCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
					defer cancel()
					o.HandleMatrixMessage(cmdCtx, msg)
				}()
			}
		}
	}()
	backoffs := []time.Duration{1 * time.Second, 2 * time.Second, 5 * time.Second, 15 * time.Second, 30 * time.Second}
	attempt := 0

	for {
		if ctx.Err() != nil {
			return
		}
		if userID, err := o.matrix.WhoAmI(ctx); err != nil {
			o.logger.Printf("matrix whoami failed (retry %d): %v", attempt+1, err)
		} else {
			o.logger.Printf("matrix connected as %s", userID)
		}

		since, _, _ := o.store.GetKV(ctx, kvMatrixNextBatch)
		startedAt := time.Now()
		err := o.matrix.RunSyncLoop(ctx, since, func(nextBatch string) {
			_ = o.store.SetKV(context.Background(), kvMatrixNextBatch, nextBatch)
		}, func(_ context.Context, msg matrix.IncomingMessage) {
			select {
			case messages <- msg:
			case <-ctx.Done():
			}
		})

		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return
		}
		if time.Since(startedAt) > time.Minute {
			attempt = 0
		}
		delay := backoffs[len(backoffs)-1]
		if attempt < len(backoffs) {
			delay = backoffs[attempt]
		}
		attempt++
		o.logger.Printf("matrix sync loop exited: %v; reconnecting in %s", err, delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// HandleMatrixMessage parses and executes a single Matrix ops command.
func (o *Orchestrator) HandleMatrixMessage(ctx context.Context, msg matrix.IncomingMessage) {
	ref, err := o.matrixReplyRef(ctx, msg.ReplyToEventID)
	if err != nil {
		o.notifyMatrix(ctx, "❌ Reply lookup failed: "+err.Error(), "")
		return
	}
	cmd, ok := matrix.ParseCommandWithReply(msg.Body, ref != nil && (ref.Kind == "task" || ref.Kind == "issue"))
	if !ok {
		return
	}

	if err := o.applyMatrixReply(ctx, &cmd, ref); err != nil {
		o.notifyMatrix(ctx, "❌ "+err.Error(), "")
		return
	}
	switch cmd.Kind {
	case matrix.CmdIssue:
		if err := o.handleMatrixIssue(ctx, msg, cmd); err != nil {
			o.notifyMatrix(ctx, "❌ Issue: "+err.Error(), "")
		}
	case matrix.CmdRepo:
		if err := o.handleMatrixRepo(ctx, msg, cmd, ref); err != nil {
			o.notifyMatrix(ctx, "❌ Repo: "+err.Error(), "")
		}
	case matrix.CmdTemplate:
		reply, err := o.handleMatrixTemplate(ctx, cmd)
		if err != nil {
			reply = "❌ Template: " + err.Error()
		}
		o.notifyMatrix(ctx, reply, matrix.FormatPre(reply))
	case matrix.CmdConfig:
		reply, err := o.handleMatrixConfig(ctx, cmd)
		if err != nil {
			reply = "❌ Config: " + err.Error()
		}
		o.notifyMatrix(ctx, reply, matrix.FormatPre(reply))

	case matrix.CmdHelp:
		plain, html := matrix.HelpText()
		o.notifyMatrix(ctx, plain, html)

	case matrix.CmdUnknown:
		errText := cmd.Error
		if errText == "" {
			errText = "Unknown command. Send !help to see available commands."
		}
		o.notifyMatrix(ctx, "⚠️ "+errText, "⚠️ "+matrix.EscapeHTML(errText))

	case matrix.CmdStatus:
		st, err := o.Status(ctx)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Status failed: "+err.Error(), "")
			return
		}
		plain, html := formatStatusMessage(st)
		o.notifyMatrix(ctx, plain, html)

	case matrix.CmdTask:
		det, err := o.TaskDetail(ctx, cmd.Target)
		if err != nil {
			o.notifyMatrix(ctx, fmt.Sprintf("❌ Task %s: %v", cmd.Target, err), "")
			return
		}
		plain, html := formatTaskDetailMessage(det)
		o.notifyMatrixRef(ctx, plain, html, "task", det.Task.ID)

	case matrix.CmdLogs:
		logsResp, err := o.TaskLogs(ctx, cmd.Target, cmd.Lines)
		if err != nil {
			o.notifyMatrix(ctx, fmt.Sprintf("❌ Logs for %s: %v", cmd.Target, err), "")
			return
		}
		body := strings.Join(logsResp.Lines, "\n")
		if strings.TrimSpace(body) == "" {
			body = "(log is empty)"
		}
		plain := fmt.Sprintf("Logs for %s (last %d lines):\n%s", logsResp.TaskID, len(logsResp.Lines), body)
		html := fmt.Sprintf("%s (last %d lines):%s", matrix.FormatBold("Logs for "+logsResp.TaskID), len(logsResp.Lines), matrix.FormatPre(body))
		o.notifyMatrixRef(ctx, plain, html, "task", logsResp.TaskID)

	case matrix.CmdRun:
		ctx := o.pinRuntime(ctx)
		parsed, err := forgejo.ParseIssueTarget(cmd.Target)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Invalid target: "+err.Error(), "")
			return
		}
		resp, err := o.runTask(ctx, ipc.RunTaskRequest{
			Repo:         parsed.Repo,
			IssueNumber:  parsed.IssueNumber,
			CommentID:    parsed.CommentID,
			Agent:        cmd.Agent,
			Model:        cmd.Model,
			Template:     cmd.Template,
			Note:         cmd.Note,
			AllComments:  cmd.AllComments,
			AutoShutdown: cmd.AutoShutdown,
		}, dispatchOptions{matrix: true, allowTitleOnly: ref != nil && ref.Kind == "issue" && ref.Target == cmd.Target})
		if err != nil {
			o.notifyMatrix(ctx, "❌ Run failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "📥 "+resp.Message, "📥 "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdRework:
		resp, err := o.ReworkTask(ctx, cmd.Target, ipc.ReworkRequest{
			Fresh: cmd.Fresh,
			Agent: cmd.Agent,
			Model: cmd.Model,
			Note:  cmd.Note,
		})
		if err != nil {
			o.notifyMatrix(ctx, "❌ Rework failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "🔁 "+resp.Message, "🔁 "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdAppend:
		resp, err := o.AppendTask(ctx, cmd.Target, ipc.SupplementRequest{
			Content:   cmd.Note,
			AfterTurn: cmd.AfterTurn,
		})
		if err != nil {
			o.notifyMatrix(ctx, "❌ Append failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "➕ "+resp.Message, "➕ "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdSteer:
		resp, err := o.SteerTask(ctx, cmd.Target, cmd.Note)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Steer failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "🧭 "+resp.Message, "🧭 "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdStop:
		resp, err := o.StopTask(ctx, cmd.Target)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Stop failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "🛑 "+resp.Message, "🛑 "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdCleanup:
		resp, err := o.CleanupTask(ctx, cmd.Target)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Cleanup failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "🧹 "+resp.Message, "🧹 "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdShutdown:
		req := ipc.ShutdownRequest{
			WhenIdle:  cmd.ShutdownWhenIdle,
			Cancel:    cmd.ShutdownCancel,
			Force:     cmd.ShutdownForce,
			AfterTask: cmd.Target,
			Source:    "matrix:" + msg.Sender,
		}
		if req.AfterTask == "" && !cmd.ShutdownCancel && !cmd.ShutdownNow && !cmd.ShutdownForce && !cmd.ShutdownWhenIdle {
			active, _ := o.store.ListActiveTasks(ctx)
			if len(active) > 0 {
				req.WhenIdle = true
			}
		}
		resp, err := o.Shutdown(ctx, req)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Shutdown error: "+err.Error(), "")
			return
		}
		icon := "⏻ "
		if resp.Busy && !resp.ArmedWhenIdle {
			icon = "⏸️ "
		}
		o.notifyMatrix(ctx, icon+resp.Message, icon+matrix.EscapeHTML(resp.Message))
	}
}

// =============================================================================
// ipc.Handler Implementation (Shared by Local CLI and Matrix Bot)
// =============================================================================

func (o *Orchestrator) Status(ctx context.Context) (*ipc.StatusResponse, error) {
	active, err := o.store.ListActiveTasks(ctx)
	if err != nil {
		return nil, err
	}
	recent, err := o.store.ListTasks(ctx, 10)
	if err != nil {
		return nil, err
	}
	pState := o.power.State()
	report := o.power.CheckActivity(ctx, "", 0)
	actSummary := "idle"
	if !report.Idle {
		actSummary = "busy: " + strings.Join(report.Reasons, "; ")
	}
	return &ipc.StatusResponse{
		ActiveTasks:          active,
		RecentTasks:          recent,
		ShutdownWhenIdle:     pState.WhenIdleArmed,
		ShutdownPending:      pState.CountdownActive,
		ShutdownRemainingSec: int(pState.CountdownRemaining.Seconds()),
		ActivitySummary:      actSummary,
	}, nil
}

func (o *Orchestrator) TaskDetail(ctx context.Context, taskID string) (*ipc.TaskDetailResponse, error) {
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	latestRun, err := o.store.LatestRun(ctx, t.ID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	return &ipc.TaskDetailResponse{Task: t, LatestRun: latestRun}, nil
}

func (o *Orchestrator) TaskLogs(ctx context.Context, taskID string, lines int) (*ipc.LogsResponse, error) {
	if lines <= 0 {
		lines = 50
	}
	if lines > matrix.MaxLogLines {
		return nil, fmt.Errorf("%w: logs are limited to %d lines", ipc.ErrBadRequest, matrix.MaxLogLines)
	}
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	run, err := o.store.LatestRun(ctx, t.ID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return &ipc.LogsResponse{TaskID: t.ID}, nil
		}
		return nil, err
	}
	tail, err := readLastLines(run.LogPath, lines)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return &ipc.LogsResponse{
		TaskID:  t.ID,
		LogPath: run.LogPath,
		Lines:   tail,
	}, nil
}

func (o *Orchestrator) RunTask(ctx context.Context, req ipc.RunTaskRequest) (*ipc.ActionResponse, error) {
	return o.runTask(ctx, req, dispatchOptions{})
}

type dispatchOptions struct {
	matrix         bool
	allowTitleOnly bool
}

func (o *Orchestrator) runTask(ctx context.Context, req ipc.RunTaskRequest, opts dispatchOptions) (*ipc.ActionResponse, error) {
	ctx = o.pinRuntime(ctx)
	state := o.runtime(ctx)
	if o.forgejo == nil {
		return nil, errors.New("forgejo client is not configured")
	}
	repoCfg, ok := state.Config.ResolveRepo(req.Repo)
	if !ok {
		return nil, fmt.Errorf("%w: repository %q not found (or ambiguous) in config", ipc.ErrBadRequest, req.Repo)
	}
	owner, repo, ok := splitOwnerRepo(repoCfg.Name)
	if !ok {
		return nil, fmt.Errorf("%w: invalid repository name %q", ipc.ErrBadRequest, repoCfg.Name)
	}
	if req.IssueNumber <= 0 {
		return nil, fmt.Errorf("%w: issue number must be > 0", ipc.ErrBadRequest)
	}

	agentName := strings.TrimSpace(req.Agent)
	if agentName == "" {
		agentName = repoCfg.EffectiveAgent(state.Config.DefaultAgent)
	}
	if _, err := state.runners.Get(agentName); err != nil {
		return nil, fmt.Errorf("%w: %v", ipc.ErrBadRequest, err)
	}

	templateSpec, err := o.resolveInitialTemplate(ctx, req.Template, repoCfg, opts.matrix)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ipc.ErrBadRequest, err)
	}

	existing, err := o.store.GetTaskByRepoIssue(ctx, repoCfg.Name, req.IssueNumber)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	taskID := store.MakeTaskID(repoCfg.Name, req.IssueNumber)
	if existing != nil {
		taskID = existing.ID
	}
	if !o.reserveRepoTask(ctx, taskID, repoCfg.Name) {
		return nil, fmt.Errorf("%w: task %s is already queued or running", ipc.ErrBadRequest, taskID)
	}
	launched := false
	defer func() {
		if !launched {
			o.releaseInFlight(taskID)
		}
	}()

	issue, err := o.forgejo.GetIssue(ctx, owner, repo, req.IssueNumber)
	if err != nil {
		return nil, fmt.Errorf("fetch forgejo issue %s#%d: %w", repoCfg.Name, req.IssueNumber, err)
	}
	if issue.PullRequest != nil {
		return nil, fmt.Errorf("%w: %s#%d is a pull request, not an issue", ipc.ErrBadRequest, repoCfg.Name, req.IssueNumber)
	}
	if issue.State != "" && !strings.EqualFold(issue.State, "open") {
		return nil, fmt.Errorf("%w: issue %s#%d is %s (must be open)", ipc.ErrBadRequest, repoCfg.Name, req.IssueNumber, issue.State)
	}

	baseBranch := repoCfg.DefaultBase
	if baseBranch == "" {
		baseBranch = "main"
	}
	branch := worktree.BranchName(repoCfg.BranchPrefix, req.IssueNumber, issue.Title)
	wtPath := state.Config.WorktreeDir(repoCfg.Name, req.IssueNumber)

	if existing != nil && existing.Status != store.StatusCleaned {
		if existing.Branch != "" {
			branch = existing.Branch
		}
		if existing.WorktreePath != "" {
			wtPath = existing.WorktreePath
		}
	}

	autoShutdown := req.AutoShutdown || repoCfg.AutoShutdown
	taskDir := state.Config.TaskDir(taskID)
	docsDir := filepath.Join(taskDir, "docs")
	snap, err := o.prepareIssueSnapshot(ctx, owner, repo, issue, req.CommentID, req.AllComments, docsDir, branch, baseBranch, wtPath, templateSpec, req.Note, opts.allowTitleOnly, autoShutdown || state.Config.Power.AllowAgentShutdown)
	if err != nil {
		return nil, err
	}

	task := &store.Task{
		ID:              taskID,
		Repo:            repoCfg.Name,
		IssueNumber:     req.IssueNumber,
		IssueTitle:      issue.Title,
		IssueURL:        issue.HTMLURL,
		Branch:          branch,
		BaseBranch:      baseBranch,
		WorktreePath:    wtPath,
		Agent:           agentName,
		Model:           req.Model,
		Status:          store.StatusQueued,
		AutoShutdown:    autoShutdown,
		SourceCommentID: req.CommentID,
		AllComments:     req.AllComments,
		DispatchNote:    req.Note,
	}
	if existing != nil {
		task.CreatedAt = existing.CreatedAt
		if existing.Status != store.StatusCleaned {
			task.PRNumber = existing.PRNumber
			task.PRURL = existing.PRURL
		}
	}

	if err := o.store.UpsertTask(ctx, task); err != nil {
		return nil, fmt.Errorf("persist queued task %s: %w", taskID, err)
	}

	o.launchExecution(state, repoCfg, task, "initial", snap.prompt, false, snap.docCount)
	launched = true

	return &ipc.ActionResponse{
		OK:      true,
		TaskID:  taskID,
		Message: fmt.Sprintf("Queued %s (%s#%d) with %s (%d docs)", taskTag(task), repoCfg.Name, req.IssueNumber, agentName, snap.docCount),
	}, nil
}

func (o *Orchestrator) ReworkTask(ctx context.Context, taskID string, req ipc.ReworkRequest) (*ipc.ActionResponse, error) {
	ctx = o.pinRuntime(ctx)
	state := o.runtime(ctx)
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	if !o.reserveRepoTask(ctx, t.ID, t.Repo) {
		return nil, fmt.Errorf("%w: task %s is currently active; use append, steer, or stop first", ipc.ErrBadRequest, t.ID)
	}
	launched := false
	defer func() {
		if !launched {
			o.releaseInFlight(t.ID)
		}
	}()

	repoCfg, ok := state.Config.ResolveRepo(t.Repo)
	if !ok {
		return nil, fmt.Errorf("repo %q not found in config", t.Repo)
	}

	agentName := strings.TrimSpace(req.Agent)
	if agentName == "" {
		agentName = t.Agent
	}
	if agentName == "" {
		agentName = repoCfg.EffectiveAgent(state.Config.DefaultAgent)
	}
	if _, err := state.runners.Get(agentName); err != nil {
		return nil, fmt.Errorf("%w: %v", ipc.ErrBadRequest, err)
	}

	useFresh := req.Fresh || (agentName != t.Agent) || t.SessionID == ""
	if useFresh {
		t.SessionID = ""
	}
	if req.Model != "" {
		t.Model = req.Model
	}
	t.Agent = agentName
	t.Status = store.StatusQueued
	t.LastError = ""

	docsDir := filepath.Join(state.Config.TaskDir(t.ID), "docs")
	var reviewContexts []runner.ReviewCommentContext
	var newDocFiles []string
	var maxReviewID int64

	owner, repo, hasSplit := splitOwnerRepo(t.Repo)
	if o.forgejo != nil && hasSplit && t.PRNumber > 0 {
		revs, maxID, extraDocs, err := o.collectNewPRReviews(ctx, owner, repo, t, docsDir)
		if err != nil {
			return nil, fmt.Errorf("collect PR #%d review feedback: %w", t.PRNumber, err)
		}
		reviewContexts = revs
		maxReviewID = maxID
		newDocFiles = append(newDocFiles, extraDocs...)
	}

	if strings.TrimSpace(req.Note) != "" {
		refs := docs.ExtractRefs(req.Note, state.Config.Docs.GDriveRemote)
		if len(refs) > 0 {
			fetched, err := state.docs.FetchAll(ctx, refs, docsDir)
			if err != nil {
				return nil, fmt.Errorf("fetch documents from rework note: %w", err)
			}
			for _, d := range fetched {
				newDocFiles = append(newDocFiles, ".deardev-docs/"+d.RelName)
			}
		}
	}

	if len(reviewContexts) == 0 && strings.TrimSpace(req.Note) == "" && len(newDocFiles) == 0 {
		return nil, fmt.Errorf("%w: no new PR review comments or rework note provided for %s", ipc.ErrBadRequest, t.ID)
	}

	if len(newDocFiles) > 0 {
		o.refreshDocsManifest(docsDir)
		o.ensureDocsLinked(ctx, t.WorktreePath, docsDir)
	}

	reworkTmpl, err := o.resolveTemplate(ctx, "rework", state.Config.Prompts.Rework)
	if err != nil {
		return nil, err
	}
	prompt, err := runner.RenderReworkPromptSource(reworkTmpl, t.Branch, t.BaseBranch, t.WorktreePath, reviewContexts, req.Note, newDocFiles)
	if err != nil {
		return nil, err
	}
	if err := o.store.UpsertTask(ctx, t); err != nil {
		return nil, err
	}
	if maxReviewID > 0 {
		_ = o.setLastReviewID(ctx, t.ID, maxReviewID)
	}

	o.launchExecution(state, repoCfg, t, "rework", prompt, !useFresh, len(newDocFiles))
	launched = true

	modeLabel := "resuming session"
	if useFresh {
		modeLabel = "fresh session in existing worktree"
	}
	return &ipc.ActionResponse{
		OK:      true,
		TaskID:  t.ID,
		Message: fmt.Sprintf("Queued rework for %s with %s (%s, %d review items)", taskTag(t), agentName, modeLabel, len(reviewContexts)),
	}, nil
}

func (o *Orchestrator) AppendTask(ctx context.Context, taskID string, req ipc.SupplementRequest) (*ipc.ActionResponse, error) {
	ctx = o.pinRuntime(ctx)
	if strings.TrimSpace(req.Content) == "" {
		return nil, fmt.Errorf("%w: supplement content cannot be empty", ipc.ErrBadRequest)
	}
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}

	if !req.AfterTurn {
		o.mu.Lock()
		ex := o.active[t.ID]
		var proc *runner.RunningProcess
		var activeRunner runner.Runner
		if ex != nil {
			ex.mu.Lock()
			proc, activeRunner = ex.proc, ex.runner
			ex.mu.Unlock()
		}
		o.mu.Unlock()
		if injector, ok := activeRunner.(runner.LiveInjector); ok && proc != nil {
			turnCtx := context.WithValue(ctx, runtimeContextKey{}, ex.state)
			state := o.runtime(turnCtx)
			sid := proc.WaitSessionID(3 * time.Second)
			if sid == "" {
				sid = t.SessionID
			}
			if sid != "" {
				docsDir := filepath.Join(state.Config.TaskDir(t.ID), "docs")
				rendered, err := o.buildSupplementTurnPrompt(turnCtx, "append", []*store.Supplement{{Content: req.Content}}, t.WorktreePath, docsDir)
				if err == nil {
					injectCtx := childenv.WithSecrets(turnCtx, state.Config.Forgejo.TokenEnv, state.Config.Matrix.AccessTokenEnv)
					if err := injector.Inject(injectCtx, sid, t.WorktreePath, rendered); err == nil {
						return &ipc.ActionResponse{OK: true, TaskID: t.ID, Message: fmt.Sprintf("Injected supplement live into running %s session for %s", t.Agent, taskTag(t))}, nil
					} else {
						o.logger.Printf("live inject for %s failed: %v", t.ID, err)
					}
				}
			}
		}
	}
	return o.queueSupplement(ctx, t.ID, "append", req.Content, !req.AfterTurn)
}

func (o *Orchestrator) SteerTask(ctx context.Context, taskID string, content string) (*ipc.ActionResponse, error) {
	ctx = o.pinRuntime(ctx)
	if strings.TrimSpace(content) == "" {
		return nil, fmt.Errorf("%w: steer content cannot be empty", ipc.ErrBadRequest)
	}
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	return o.queueSupplement(ctx, t.ID, "steer", content, true)
}

func (o *Orchestrator) queueSupplement(ctx context.Context, id, kind, content string, interrupt bool) (*ipc.ActionResponse, error) {
	o.configMu.Lock()
	defer o.configMu.Unlock()
	state := o.runtime(ctx)
	o.mu.Lock()
	if _, cleaning := o.cleaning[id]; cleaning {
		o.mu.Unlock()
		return nil, fmt.Errorf("%w: task %s is currently being cleaned up", ipc.ErrBadRequest, id)
	}
	ex := o.active[id]
	_, busy := o.inFlight[id]
	if busy {
		if _, err := o.store.EnqueueSupplement(ctx, id, kind, content); err != nil {
			o.mu.Unlock()
			return nil, err
		}
		var proc *runner.RunningProcess
		if ex != nil && interrupt && !ex.finishing {
			ex.mu.Lock()
			ex.steerPending = true
			proc = ex.proc
			ex.mu.Unlock()
		}
		o.mu.Unlock()
		if proc != nil {
			go func() {
				_ = proc.WaitSessionID(3 * time.Second)
				_ = proc.Stop(10 * time.Second)
			}()
		}
		return &ipc.ActionResponse{OK: true, TaskID: id, Message: fmt.Sprintf("Queued %s instruction for %s", kind, id)}, nil
	}

	// The previous execution may have finished since the command resolved the task.
	t, err := o.store.GetTask(ctx, id)
	if err != nil {
		o.mu.Unlock()
		return nil, err
	}
	if t.Status == store.StatusRunning || t.Status == store.StatusQueued {
		o.mu.Unlock()
		return nil, fmt.Errorf("%w: task %s is already queued or running", ipc.ErrBadRequest, id)
	}
	if _, ok := o.state.Load().Config.ResolveRepo(t.Repo); !ok {
		o.mu.Unlock()
		return nil, fmt.Errorf("repo %q not found in config", t.Repo)
	}
	repoCfg, ok := state.Config.ResolveRepo(t.Repo)
	if !ok {
		o.mu.Unlock()
		return nil, fmt.Errorf("repo %q not found in config", t.Repo)
	}
	if _, err := o.store.EnqueueSupplement(ctx, id, kind, content); err != nil {
		o.mu.Unlock()
		return nil, err
	}
	t.Status = store.StatusQueued
	t.LastError = ""
	if err := o.store.UpsertTask(ctx, t); err != nil {
		o.mu.Unlock()
		return nil, err
	}
	o.inFlight[id] = struct{}{}
	o.mu.Unlock()
	o.launchExecution(state, repoCfg, t, kind, "", t.SessionID != "", 0)
	return &ipc.ActionResponse{OK: true, TaskID: id, Message: fmt.Sprintf("Resuming %s with %s instruction", taskTag(t), kind)}, nil
}

func (o *Orchestrator) StopTask(ctx context.Context, taskID string) (*ipc.ActionResponse, error) {
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}

	o.mu.Lock()
	ex, isActive := o.active[t.ID]
	qCancel, isQueued := o.queuedStop[t.ID]
	o.mu.Unlock()

	if isQueued {
		qCancel()
	}
	if !isActive {
		if isQueued || t.Status == store.StatusQueued {
			now := time.Now().UTC()
			t.Status = store.StatusStopped
			t.LastError = "stopped while queued"
			t.FinishedAt = &now
			_ = o.store.UpsertTask(ctx, t)
			return &ipc.ActionResponse{
				OK:      true,
				TaskID:  t.ID,
				Message: fmt.Sprintf("Cancelled queued task %s", taskTag(t)),
			}, nil
		}
		return &ipc.ActionResponse{
			OK:      true,
			TaskID:  t.ID,
			Message: fmt.Sprintf("Task %s is not currently running (status: %s)", taskTag(t), t.Status),
		}, nil
	}

	ex.mu.Lock()
	ex.stopRequested = true
	p := ex.proc
	ex.mu.Unlock()
	if p != nil {
		if err := p.Stop(10 * time.Second); err != nil {
			return nil, fmt.Errorf("stop task %s: %w", t.ID, err)
		}
	}

	return &ipc.ActionResponse{
		OK:      true,
		TaskID:  t.ID,
		Message: fmt.Sprintf("Stop signal sent to %s (worktree and session preserved)", taskTag(t)),
	}, nil
}

func (o *Orchestrator) CleanupTask(ctx context.Context, taskID string) (*ipc.ActionResponse, error) {
	ctx = o.pinRuntime(ctx)
	state := o.runtime(ctx)
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	if !o.reserveCleaning(ctx, t.ID) {
		return nil, fmt.Errorf("%w: cannot cleanup active task %s; stop it first", ipc.ErrBadRequest, t.ID)
	}
	defer o.releaseCleaning(t.ID)

	repoCfg, ok := state.Config.ResolveRepo(t.Repo)
	if !ok {
		return nil, fmt.Errorf("repo %q not found in config", t.Repo)
	}
	if t.WorktreePath != "" {
		if _, statErr := os.Lstat(t.WorktreePath); statErr == nil {
			dirty, err := o.worktree.HasUncommittedChanges(ctx, t.WorktreePath)
			if err != nil {
				return nil, err
			}
			if dirty {
				return nil, fmt.Errorf("%w: worktree %s has uncommitted changes; commit or discard them before cleanup", ipc.ErrBadRequest, t.WorktreePath)
			}
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return nil, fmt.Errorf("inspect worktree %s: %w", t.WorktreePath, statErr)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := o.worktree.RemoveWorktree(ctx, repoCfg.LocalPath, t.WorktreePath); err != nil {
			return nil, fmt.Errorf("remove worktree for %s: %w", t.ID, err)
		}
	}
	t.Status = store.StatusCleaned
	if err := o.store.UpsertTask(ctx, t); err != nil {
		return nil, err
	}
	return &ipc.ActionResponse{
		OK:      true,
		TaskID:  t.ID,
		Message: fmt.Sprintf("Cleaned local worktree for %s", taskTag(t)),
	}, nil
}

func (o *Orchestrator) Shutdown(ctx context.Context, req ipc.ShutdownRequest) (*ipc.ShutdownResponse, error) {
	state := o.runtime(ctx)
	after := req.AfterTask != ""
	if req.Cancel && (req.WhenIdle || after || req.Force || req.DryRun) ||
		req.DryRun && (req.WhenIdle || after || req.Force) ||
		req.WhenIdle && (after || req.Force) || after && req.Force {
		return nil, fmt.Errorf("%w: conflicting shutdown options", ipc.ErrBadRequest)
	}

	intentGen := o.power.CancelGen()
	authorizedAgent := false
	if req.FromTask != "" {
		t, err := o.resolveTask(ctx, req.FromTask)
		if err != nil {
			return nil, err
		}
		if !t.AutoShutdown && !state.Config.Power.AllowAgentShutdown {
			return &ipc.ShutdownResponse{
				Busy:    true,
				Reasons: []string{"agent-initiated shutdown is not enabled for this task or globally"},
				Message: fmt.Sprintf("Shutdown denied for task %s (auto_shutdown is disabled)", t.ID),
			}, nil
		}
		authorizedAgent = true
		if !req.Cancel && !req.DryRun && !req.Force && !after {
			o.mu.Lock()
			ex := o.active[t.ID]
			if ex != nil {
				ex.mu.Lock()
				ex.agentShutdown = &intentGen
				ex.mu.Unlock()
			}
			o.mu.Unlock()
			if ex != nil {
				return &ipc.ShutdownResponse{Accepted: true, ArmedWhenIdle: true,
					Message: fmt.Sprintf("Shutdown armed for after task %s completes and system is idle", t.ID)}, nil
			}
		}
	}
	if after {
		t, err := o.resolveTask(ctx, req.AfterTask)
		if err != nil {
			return nil, err
		}
		o.mu.Lock()
		if ex := o.active[t.ID]; ex != nil {
			ex.afterShutdown = true
		}
		o.mu.Unlock()
		if err := o.store.EnableTaskAutoShutdown(ctx, t.ID); err != nil {
			return nil, err
		}
	}
	res := o.power.Handle(ctx, power.Request{
		WhenIdle: req.WhenIdle || after, Cancel: req.Cancel, DryRun: req.DryRun, Force: req.Force,
		CallerPID: req.CallerPID, Source: req.Source, AuthorizedAgent: authorizedAgent,
		ExpectedCancelGen: &intentGen,
	})
	return &ipc.ShutdownResponse{
		Accepted:      res.Accepted,
		ArmedWhenIdle: res.ArmedWhenIdle,
		Busy:          res.Busy,
		Reasons:       res.Reasons,
		Message:       res.Message,
	}, nil
}

// =============================================================================
// Task Execution Engine
// =============================================================================

func (o *Orchestrator) launchExecution(state *runtimeState, repoCfg *config.RepoConfig, task *store.Task, kind, prompt string, resume bool, docCount int) {
	taskCopy := *task
	baseCtx := context.WithValue(o.daemonContext(), runtimeContextKey{}, state)
	execCtx, cancel := context.WithCancel(childenv.WithSecrets(baseCtx, state.Config.Forgejo.TokenEnv, state.Config.Matrix.AccessTokenEnv))
	o.mu.Lock()
	o.queuedStop[taskCopy.ID] = cancel
	o.mu.Unlock()

	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		defer cancel()
		o.executeTask(execCtx, repoCfg, &taskCopy, kind, prompt, resume, docCount)
	}()
}

type issueSnapshot struct {
	prompt   string
	docCount int
}

func (o *Orchestrator) prepareIssueSnapshot(
	ctx context.Context,
	owner, repo string,
	issue *forgejo.Issue,
	explicitCommentID int64,
	allComments bool,
	docsDir string,
	branch string,
	baseBranch string,
	worktreePath string,
	templateSpec runner.TemplateSpec,
	note string,
	allowTitleOnly bool,
	autoShutdownHint bool,
) (*issueSnapshot, error) {
	state := o.runtime(ctx)
	strippedBody := forgejo.StripIgnoredSections(issue.Body, state.Config.Forgejo.IgnoreSections)

	var solutionComments []runner.CommentContext
	var discussionComments []runner.CommentContext
	var textSources []string
	if strings.TrimSpace(strippedBody) != "" {
		textSources = append(textSources, strippedBody)
	}

	var attachmentList []forgejo.Attachment
	issueAtts, err := o.forgejo.ListIssueAttachments(ctx, owner, repo, issue.Number)
	if err != nil {
		return nil, fmt.Errorf("list issue attachments: %w", err)
	}
	attachmentList = append(attachmentList, issueAtts...)

	switch {
	case explicitCommentID > 0:
		c, err := o.forgejo.GetIssueComment(ctx, owner, repo, explicitCommentID)
		if err != nil {
			return nil, fmt.Errorf("fetch comment #%d: %w", explicitCommentID, err)
		}
		solutionComments = append(solutionComments, runner.CommentContext{
			ID:        c.ID,
			Author:    c.User.Username,
			CreatedAt: c.CreatedAt.UTC().Format(time.RFC3339),
			Body:      c.Body,
		})
		textSources = append(textSources, c.Body)
		attachmentList = append(attachmentList, c.Assets...)
		cAtts, err := o.forgejo.ListCommentAttachments(ctx, owner, repo, c.ID)
		if err != nil {
			return nil, fmt.Errorf("list attachments for comment #%d: %w", c.ID, err)
		}
		attachmentList = append(attachmentList, cAtts...)

	case allComments:
		comments, err := o.forgejo.ListIssueComments(ctx, owner, repo, issue.Number)
		if err != nil {
			return nil, fmt.Errorf("list issue comments: %w", err)
		}
		for _, c := range comments {
			discussionComments = append(discussionComments, runner.CommentContext{
				ID:        c.ID,
				Author:    c.User.Username,
				CreatedAt: c.CreatedAt.UTC().Format(time.RFC3339),
				Body:      c.Body,
			})
			textSources = append(textSources, c.Body)
			attachmentList = append(attachmentList, c.Assets...)
			cAtts, err := o.forgejo.ListCommentAttachments(ctx, owner, repo, c.ID)
			if err != nil {
				return nil, fmt.Errorf("list attachments for comment #%d: %w", c.ID, err)
			}
			attachmentList = append(attachmentList, cAtts...)
		}

	default:
		comments, err := o.forgejo.ListIssueComments(ctx, owner, repo, issue.Number)
		if err != nil {
			return nil, fmt.Errorf("list issue comments: %w", err)
		}
		for _, c := range comments {
			reactions, err := o.forgejo.ListCommentReactions(ctx, owner, repo, c.ID)
			if err != nil {
				return nil, fmt.Errorf("list reactions for comment #%d: %w", c.ID, err)
			}
			if o.forgejo.HasReactionByAllowedUser(reactions, state.Config.Forgejo.SolutionReaction, state.Config.Forgejo.AllowedAuthors) {
				solutionComments = append(solutionComments, runner.CommentContext{
					ID:        c.ID,
					Author:    c.User.Username,
					CreatedAt: c.CreatedAt.UTC().Format(time.RFC3339),
					Body:      c.Body,
				})
				textSources = append(textSources, c.Body)
				attachmentList = append(attachmentList, c.Assets...)
				cAtts, err := o.forgejo.ListCommentAttachments(ctx, owner, repo, c.ID)
				if err != nil {
					return nil, fmt.Errorf("list attachments for comment #%d: %w", c.ID, err)
				}
				attachmentList = append(attachmentList, cAtts...)
			}
		}
	}

	combinedText := strings.Join(textSources, "\n\n")

	// Stage downloads in a clean temp directory, then swap into docsDir atomically
	// so failed fetches never leave stale/partial files behind.
	if err := os.MkdirAll(filepath.Dir(docsDir), 0o700); err != nil {
		return nil, fmt.Errorf("create task dir: %w", err)
	}
	stageDir, err := os.MkdirTemp(filepath.Dir(docsDir), ".docs-stage-*")
	if err != nil {
		return nil, fmt.Errorf("create docs staging dir: %w", err)
	}
	defer os.RemoveAll(stageDir)

	var downloaded []docs.DownloadedDoc
	refs := docs.ExtractRefs(combinedText, state.Config.Docs.GDriveRemote)
	if len(refs) > 0 {
		fetched, err := state.docs.FetchAll(ctx, refs, stageDir)
		if err != nil {
			return nil, fmt.Errorf("fetch linked documents: %w", err)
		}
		downloaded = append(downloaded, fetched...)
	}

	attDocs, err := o.downloadForgejoAttachments(ctx, attachmentList, combinedText, stageDir)
	if err != nil {
		return nil, fmt.Errorf("download forgejo attachments: %w", err)
	}
	downloaded = append(downloaded, attDocs...)

	// Empty-context safety guard.
	if !(allowTitleOnly && strings.TrimSpace(issue.Title) != "") && strings.TrimSpace(note) == "" && strings.TrimSpace(strippedBody) == "" && len(solutionComments) == 0 && len(discussionComments) == 0 && len(downloaded) == 0 {
		return nil, fmt.Errorf("%w: issue #%d has empty body, no selected/pinned solution comment, and no attachments; pass a comment link or react with :%s: on a solution comment",
			ipc.ErrBadRequest, issue.Number, state.Config.Forgejo.SolutionReaction)
	}

	var manifestRel string
	var docFiles []string
	if len(downloaded) > 0 {
		if _, err := docs.WriteManifest(stageDir, downloaded); err != nil {
			return nil, fmt.Errorf("write docs manifest: %w", err)
		}
		_ = os.RemoveAll(docsDir)
		if err := os.Rename(stageDir, docsDir); err != nil {
			return nil, fmt.Errorf("commit staged docs dir: %w", err)
		}
		manifestRel = ".deardev-docs/CONTEXT_MANIFEST.md"
		for _, d := range downloaded {
			docFiles = append(docFiles, ".deardev-docs/"+d.RelName)
		}
	} else {
		_ = os.RemoveAll(docsDir)
	}

	prompt, err := runner.RenderInitialPromptSource(templateSpec, runner.InitialPromptInput{
		Note:             note,
		Repo:             owner + "/" + repo,
		IssueNumber:      issue.Number,
		IssueTitle:       issue.Title,
		IssueURL:         issue.HTMLURL,
		IssueBody:        strippedBody,
		SolutionComments: solutionComments,
		AllComments:      discussionComments,
		Branch:           branch,
		BaseBranch:       baseBranch,
		WorktreePath:     worktreePath,
		DocsManifestPath: manifestRel,
		DocFiles:         docFiles,
		AutoShutdownHint: autoShutdownHint,
	})
	if err != nil {
		return nil, err
	}

	return &issueSnapshot{
		prompt:   prompt,
		docCount: len(downloaded),
	}, nil
}

func (o *Orchestrator) refreshDocsManifest(docsDir string) {
	entries, err := os.ReadDir(docsDir)
	if err != nil {
		return
	}
	var all []docs.DownloadedDoc
	for _, de := range entries {
		if de.IsDir() || de.Name() == "CONTEXT_MANIFEST.md" || strings.HasPrefix(de.Name(), ".") {
			continue
		}
		info, err := de.Info()
		if err != nil {
			continue
		}
		all = append(all, docs.DownloadedDoc{
			Source:    de.Name(),
			Kind:      "file",
			LocalPath: filepath.Join(docsDir, de.Name()),
			RelName:   de.Name(),
			SizeBytes: info.Size(),
		})
	}
	_, _ = docs.WriteManifest(docsDir, all)
}

func (o *Orchestrator) downloadForgejoAttachments(
	ctx context.Context,
	atts []forgejo.Attachment,
	markdown string,
	docsDir string,
) ([]docs.DownloadedDoc, error) {
	state := o.runtime(ctx)
	normalizeURL := func(raw string) string {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return ""
		}
		u, err := url.Parse(raw)
		if err != nil {
			return raw
		}
		if u.Scheme == "" && state.Config.Forgejo.URL != "" {
			return strings.TrimRight(state.Config.Forgejo.URL, "/") + "/" + strings.TrimLeft(raw, "/")
		}
		return u.String()
	}

	seenURL := make(map[string]struct{})
	var targets []struct {
		url  string
		name string
	}
	for _, a := range atts {
		norm := normalizeURL(a.DownloadURL)
		if norm == "" {
			continue
		}
		if _, dup := seenURL[norm]; dup {
			continue
		}
		seenURL[norm] = struct{}{}
		name := a.Name
		if name == "" {
			name = filepath.Base(norm)
		}
		targets = append(targets, struct{ url, name string }{url: norm, name: name})
	}
	for _, u := range forgejo.ExtractAttachmentURLs(markdown, state.Config.Forgejo.URL) {
		norm := normalizeURL(u)
		if norm == "" {
			continue
		}
		if _, dup := seenURL[norm]; dup {
			continue
		}
		seenURL[norm] = struct{}{}
		targets = append(targets, struct{ url, name string }{url: norm, name: filepath.Base(norm)})
	}
	if len(targets) == 0 {
		return nil, nil
	}
	if err := os.MkdirAll(docsDir, 0o700); err != nil {
		return nil, err
	}

	var out []docs.DownloadedDoc
	for i, tgt := range targets {
		safeName := sanitizeFileName(tgt.name)
		if safeName == "" {
			safeName = fmt.Sprintf("attachment-%d", i+1)
		}
		dest, err := attachmentDestination(ctx, docsDir, safeName)
		if err != nil {
			return nil, err
		}
		n, err := o.forgejo.DownloadAttachment(ctx, tgt.url, dest)
		if err != nil {
			return nil, fmt.Errorf("download attachment %s: %w", tgt.name, err)
		}
		out = append(out, docs.DownloadedDoc{
			Source:    tgt.url,
			Kind:      "forgejo_attachment",
			LocalPath: dest,
			RelName:   filepath.Base(dest),
			SizeBytes: n,
		})
	}
	return out, nil
}

func attachmentDestination(ctx context.Context, dir, name string) (string, error) {
	const maxName = 120
	if len(name) > maxName {
		ext := filepath.Ext(name)
		if len(ext) >= maxName {
			ext = ""
		}
		base := name[:maxName-len(ext)]
		for !utf8.ValidString(base) && len(base) > 0 {
			base = base[:len(base)-1]
		}
		name = base + ext
	}
	for i := range 1000 {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		candidate := filepath.Join(dir, name)
		if i > 0 {
			candidate = filepath.Join(dir, fmt.Sprintf("att%d-%s", i, name))
		}
		if _, err := os.Stat(candidate); errors.Is(err, os.ErrNotExist) {
			return candidate, nil
		} else if err != nil {
			return "", err
		}
	}
	return "", fmt.Errorf("no available attachment filename for %q", name)
}

func (o *Orchestrator) collectNewPRReviews(
	ctx context.Context,
	owner, repo string,
	t *store.Task,
	docsDir string,
) ([]runner.ReviewCommentContext, int64, []string, error) {
	state := o.runtime(ctx)
	reviews, err := o.forgejo.ListPRReviews(ctx, owner, repo, t.PRNumber)
	if err != nil {
		return nil, 0, nil, err
	}
	lastID := o.getLastReviewID(ctx, t.ID)
	maxID := lastID
	var out []runner.ReviewCommentContext
	var rawTexts []string

	for _, rev := range reviews {
		if rev.ID <= lastID {
			continue
		}
		if rev.ID > maxID {
			maxID = rev.ID
		}
		if len(state.Config.Forgejo.AllowedAuthors) > 0 && !isAllowedUser(rev.User.Username, state.Config.Forgejo.AllowedAuthors) {
			continue
		}
		if strings.TrimSpace(rev.Body) != "" {
			out = append(out, runner.ReviewCommentContext{
				Author: rev.User.Username,
				Body:   rev.Body,
				State:  rev.State,
			})
			rawTexts = append(rawTexts, rev.Body)
		}
		comments, err := o.forgejo.ListPRReviewComments(ctx, owner, repo, t.PRNumber, rev.ID)
		if err != nil {
			return nil, 0, nil, fmt.Errorf("list review comments for review %d: %w", rev.ID, err)
		}
		for _, rc := range comments {
			if strings.TrimSpace(rc.Body) == "" {
				continue
			}
			out = append(out, runner.ReviewCommentContext{
				Author: rc.User.Username,
				Path:   rc.Path,
				Line:   rc.Line,
				Body:   rc.Body,
				State:  rev.State,
			})
			rawTexts = append(rawTexts, rc.Body)
		}
	}

	var newDocFiles []string
	if len(rawTexts) > 0 {
		refs := docs.ExtractRefs(strings.Join(rawTexts, "\n"), state.Config.Docs.GDriveRemote)
		if len(refs) > 0 {
			fetched, err := state.docs.FetchAll(ctx, refs, docsDir)
			if err != nil {
				return nil, 0, nil, fmt.Errorf("fetch documents from PR review comments: %w", err)
			}
			for _, d := range fetched {
				newDocFiles = append(newDocFiles, ".deardev-docs/"+d.RelName)
			}
		}
	}
	return out, maxID, newDocFiles, nil
}

func (o *Orchestrator) executeTask(
	ctx context.Context,
	repoCfg *config.RepoConfig,
	t *store.Task,
	kind string,
	initialPrompt string,
	resume bool,
	docCount int,
) {
	released := false
	defer func() {
		if !released {
			o.mu.Lock()
			delete(o.active, t.ID)
			delete(o.inFlight, t.ID)
			delete(o.pendingRepos, t.ID)
			delete(o.queuedStop, t.ID)
			o.mu.Unlock()
		}
	}()

	// Acquire global concurrency slot (cancellable by daemon shutdown or StopTask while queued).
	if err := o.sem.Acquire(ctx); err != nil {
		now := time.Now().UTC()
		t.Status = store.StatusStopped
		t.LastError = "cancelled while queued"
		t.FinishedAt = &now
		_ = o.store.UpsertTask(context.Background(), t)
		return
	}

	defer o.sem.Release()
	ctx = o.pinRuntime(ctx)
	state := o.runtime(ctx)

	defer o.lockTask(t.ID)()

	ex := &activeExecution{state: state}
	o.mu.Lock()
	delete(o.queuedStop, t.ID)
	o.active[t.ID] = ex
	o.mu.Unlock()

	// Sync any fields updated while the task was waiting in queue (e.g. ShortID, AutoShutdown).
	if latest, err := o.store.GetTask(ctx, t.ID); err == nil {
		if latest.ShortID > 0 {
			t.ShortID = latest.ShortID
		}
		if latest.AutoShutdown {
			t.AutoShutdown = true
		}
	}
	if t.AutoShutdown {
		gen := o.power.CancelGen()
		ex.mu.Lock()
		if ex.autoShutdownGen == nil {
			ex.autoShutdownGen = &gen
		}
		ex.mu.Unlock()
	}

	startTime := time.Now().UTC()
	t.Status = store.StatusRunning
	t.StartedAt = &startTime
	t.FinishedAt = nil
	t.LastError = ""
	_ = o.store.UpsertTask(ctx, t)

	taskDir := state.Config.TaskDir(t.ID)
	docsDir := filepath.Join(taskDir, "docs")
	logsDir := filepath.Join(taskDir, "logs")
	if err := os.MkdirAll(logsDir, 0o700); err != nil {
		o.failTask(ctx, t, err)
		return
	}

	if _, err := o.worktree.EnsureWorktree(ctx, repoCfg.LocalPath, t.WorktreePath, t.Branch, t.BaseBranch, repoCfg.BootstrapCmd); err != nil {
		o.failTask(ctx, t, fmt.Errorf("prepare worktree: %w", err))
		return
	}
	if _, err := os.Stat(docsDir); err == nil {
		if _, err := o.worktree.LinkDocsDir(ctx, t.WorktreePath, docsDir); err != nil {
			o.failTask(ctx, t, fmt.Errorf("link docs dir: %w", err))
			return
		}
	}

	o.notifyTaskStarted(ctx, t, kind, docCount)

	r, err := state.runners.Get(t.Agent)
	if err != nil {
		o.failTask(ctx, t, err)
		return
	}

	currentPrompt := initialPrompt
	currentKind := kind
	useResume := resume

	var claims []int64
	defer func() {
		if err := o.store.ReleaseSupplements(context.Background(), claims); err != nil {
			o.logger.Printf("release supplements for %s: %v", t.ID, err)
		}
	}()
	prepareSupplement := func(sups []*store.Supplement) error {
		for _, sup := range sups {
			claims = append(claims, sup.ID)
		}
		currentKind = "append"
		for _, sup := range sups {
			if sup.Kind == "steer" {
				currentKind = "steer"
				break
			}
		}
		prompt, err := o.buildSupplementTurnPrompt(ctx, currentKind, sups, t.WorktreePath, docsDir)
		currentPrompt = prompt
		useResume = t.SessionID != ""
		return err
	}
	if currentPrompt == "" && (kind == "append" || kind == "steer") {
		sups, err := o.store.ClaimPendingSupplements(ctx, t.ID)
		if err == nil {
			err = prepareSupplement(sups)
		}
		if err != nil {
			o.failTask(ctx, t, err)
			return
		}
	}

	for {
		// Check if user requested stop during worktree/docs preparation before launching runner.
		ex.mu.Lock()
		alreadyStopped := ex.stopRequested || ctx.Err() != nil
		ex.mu.Unlock()
		if alreadyStopped {
			o.markStopped(t, "stopped before runner launch")
			return
		}

		turnTS := time.Now().UTC().Format("20060102-150405.000000000")
		promptPath := filepath.Join(taskDir, fmt.Sprintf("prompt-%s-%s.md", currentKind, turnTS))
		logPath := filepath.Join(logsDir, fmt.Sprintf("run-%s-%s.log", currentKind, turnTS))
		lastMsgPath := filepath.Join(taskDir, fmt.Sprintf("last-message-%s-%s.md", currentKind, turnTS))
		if err := os.WriteFile(promptPath, []byte(currentPrompt), 0o600); err != nil {
			o.failTask(ctx, t, err)
			return
		}

		runRec := &store.Run{
			TaskID:     t.ID,
			Kind:       currentKind,
			Agent:      t.Agent,
			Model:      t.Model,
			PromptPath: promptPath,
			LogPath:    logPath,
			Status:     "running",
			StartedAt:  time.Now().UTC(),
		}
		runID, err := o.store.CreateRun(ctx, runRec)
		if err != nil {
			o.failTask(ctx, t, err)
			return
		}

		req := runner.RunRequest{
			TaskID:          t.ID,
			WorktreePath:    t.WorktreePath,
			Prompt:          currentPrompt,
			SessionID:       t.SessionID,
			Model:           t.Model,
			LogPath:         logPath,
			LastMessagePath: lastMsgPath,
			ExtraEnv: []string{
				"DEARDEV_TASK_ID=" + t.ID,
				"DEARDEV_REPO=" + t.Repo,
				"DEARDEV_ISSUE_URL=" + t.IssueURL,
			},
			OnSessionID: func(sid string) {
				if sid == "" {
					return
				}
				if err := o.store.SetTaskSession(context.Background(), t.ID, sid); err != nil {
					o.logger.Printf("persist session for task %s: %v", t.ID, err)
				}
			},
		}

		var proc *runner.RunningProcess
		if useResume && t.SessionID != "" {
			proc, err = r.Resume(ctx, t.SessionID, req)
		} else {
			proc, err = r.Start(ctx, req)
		}
		if err != nil {
			_ = o.store.FinishRun(context.Background(), runID, "failed", 1, err.Error())
			o.failTask(ctx, t, fmt.Errorf("launch %s: %w", t.Agent, err))
			return
		}

		if err := o.store.AckSupplements(context.Background(), claims); err != nil {
			if stopErr := proc.Stop(time.Second); stopErr != nil {
				err = errors.Join(err, stopErr)
			}
			_ = o.store.FinishRun(context.Background(), runID, "failed", 1, err.Error())
			o.failTask(ctx, t, fmt.Errorf("acknowledge delivered supplements: %w", err))
			return
		}
		claims = nil

		ex.mu.Lock()
		ex.proc = proc
		ex.runner = r
		stopNow, steerNow := ex.stopRequested, ex.steerPending
		ex.mu.Unlock()
		if steerNow && !stopNow {
			_ = proc.WaitSessionID(3 * time.Second)
		}
		if stopNow || steerNow {
			_ = proc.Stop(10 * time.Second)
		}

		res, waitErr := proc.Wait()

		ex.mu.Lock()
		ex.proc = nil
		stopReq := ex.stopRequested || ctx.Err() != nil
		steerPending := ex.steerPending
		ex.steerPending = false
		ex.mu.Unlock()

		if res != nil && res.SessionID != "" {
			t.SessionID = res.SessionID
		}
		if res != nil && strings.TrimSpace(res.LastMessage) != "" {
			t.LastSummary = truncateString(strings.TrimSpace(res.LastMessage), 1500)
		}

		if stopReq {
			_ = o.store.FinishRun(context.Background(), runID, "stopped", exitCodeOf(res), "stopped by user")
			o.markStopped(t, "stopped by user")
			return
		}

		if !steerPending && (waitErr != nil || (res != nil && res.ExitCode != 0)) {
			errMsg := fmt.Sprintf("exit code %d", exitCodeOf(res))
			if waitErr != nil {
				errMsg = waitErr.Error()
			}
			_ = o.store.FinishRun(context.Background(), runID, "failed", exitCodeOf(res), errMsg)
			o.failTask(ctx, t, errors.New(errMsg))
			return
		}

		if steerPending {
			_ = o.store.FinishRun(context.Background(), runID, "stopped", exitCodeOf(res), "steered to next turn")
		} else {
			_ = o.store.FinishRun(context.Background(), runID, "succeeded", 0, "")
		}
		_ = o.store.UpsertTask(ctx, t)

		o.mu.Lock()
		sups, err := o.store.ClaimPendingSupplements(ctx, t.ID)
		ex.finishing = err == nil && len(sups) == 0
		o.mu.Unlock()
		if err != nil {
			o.failTask(ctx, t, err)
			return
		}
		if len(sups) == 0 {
			if err := o.prepareSuccess(ctx, repoCfg, t); err != nil {
				o.failTask(ctx, t, err)
				return
			}
			o.mu.Lock()
			ex.mu.Lock()
			stopping := ex.stopRequested || ctx.Err() != nil
			ex.mu.Unlock()
			if stopping {
				o.mu.Unlock()
				o.markStopped(t, "stopped while finalizing")
				return
			}
			sups, err = o.store.ClaimPendingSupplements(ctx, t.ID)
			if err == nil && len(sups) == 0 {
				now := time.Now().UTC()
				t.Status, t.FinishedAt = store.StatusReview, &now
				t.AutoShutdown = t.AutoShutdown || ex.afterShutdown
				err = o.store.UpsertTask(ctx, t)
				if err == nil {
					delete(o.active, t.ID)
					delete(o.inFlight, t.ID)
					delete(o.pendingRepos, t.ID)
					released = true
				}
			}
			ex.finishing = false
			o.mu.Unlock()
			if err != nil {
				o.failTask(ctx, t, err)
				return
			}
			if released {
				o.finalizeSuccess(ctx, t, time.Since(startTime), ex)
				return
			}
		}
		if err := prepareSupplement(sups); err != nil {
			o.failTask(ctx, t, err)
			return
		}
	}
}

func (o *Orchestrator) markStopped(t *store.Task, reason string) {
	now := time.Now().UTC()
	t.Status = store.StatusStopped
	t.LastError = reason
	t.FinishedAt = &now
	_ = o.store.UpsertTask(context.Background(), t)
	tag := taskTag(t)
	o.notifyMatrixRef(context.Background(),
		fmt.Sprintf("🛑 [%s] Stopped (%s; worktree & session preserved)", tag, reason),
		fmt.Sprintf("🛑 %s Stopped (%s; worktree & session preserved)", matrix.FormatBold("["+tag+"]"), matrix.EscapeHTML(reason)),
		"task", t.ID,
	)
	o.power.TickWhenIdle(context.Background())
}

func (o *Orchestrator) buildSupplementTurnPrompt(ctx context.Context, kind string, sups []*store.Supplement, worktreePath, docsDir string) (string, error) {
	state := o.runtime(ctx)
	var contents []string
	var newDocFiles []string
	for _, s := range sups {
		contents = append(contents, s.Content)
		refs := docs.ExtractRefs(s.Content, state.Config.Docs.GDriveRemote)
		if len(refs) > 0 {
			fetched, err := state.docs.FetchAll(ctx, refs, docsDir)
			if err != nil {
				return "", fmt.Errorf("fetch documents from %s supplement: %w", kind, err)
			}
			for _, d := range fetched {
				newDocFiles = append(newDocFiles, ".deardev-docs/"+d.RelName)
			}
		}
	}
	if len(newDocFiles) > 0 {
		o.refreshDocsManifest(docsDir)
		if _, err := o.worktree.LinkDocsDir(ctx, worktreePath, docsDir); err != nil {
			return "", fmt.Errorf("link supplement docs: %w", err)
		}
	}
	supTmpl, err := o.resolveTemplate(ctx, "supplement", state.Config.Prompts.Supplement)
	if err != nil {
		return "", err
	}
	return runner.RenderSupplementPromptSource(supTmpl, kind, contents, newDocFiles)
}

func (o *Orchestrator) ensureDocsLinked(ctx context.Context, worktreePath, docsDir string) {
	if worktreePath == "" || docsDir == "" {
		return
	}
	if _, err := os.Stat(worktreePath); err != nil {
		return
	}
	if _, err := os.Stat(docsDir); err != nil {
		return
	}
	if _, err := o.worktree.LinkDocsDir(ctx, worktreePath, docsDir); err != nil {
		o.logger.Printf("link docs dir %s -> %s: %v", worktreePath, docsDir, err)
	}
}

func (o *Orchestrator) prepareSuccess(ctx context.Context, repoCfg *config.RepoConfig, t *store.Task) error {
	state := o.runtime(ctx)
	// Guard against agents that modified files and exited without committing.
	if dirty, err := o.worktree.HasUncommittedChanges(ctx, t.WorktreePath); err != nil {
		return err
	} else if dirty {
		return errors.New("agent left uncommitted changes in worktree; review worktree or run rework to commit and push")
	}

	if diff, err := o.worktree.DiffStat(ctx, t.WorktreePath, t.BaseBranch); err == nil {
		t.DiffStat = diff
	}

	if o.forgejo != nil {
		if owner, repo, ok := splitOwnerRepo(t.Repo); ok {
			if config.BoolVal(repoCfg.AutoCreatePR, true) {
				if err := o.ensurePR(ctx, owner, repo, t); err != nil {
					return err
				}
			}
			// Only remove configured trigger labels after the task and PR delivery actually succeed.
			triggerLabels := state.Config.TriggerLabels()
			if len(triggerLabels) > 0 && config.BoolVal(state.Config.Forgejo.RemoveTriggerLabel, true) {
				if iss, err := o.forgejo.GetIssue(ctx, owner, repo, t.IssueNumber); err == nil {
					for _, triggerLabel := range triggerLabels {
						for _, lbl := range iss.Labels {
							if strings.EqualFold(lbl.Name, triggerLabel) {
								if err := o.forgejo.RemoveIssueLabelByName(ctx, owner, repo, t.IssueNumber, triggerLabel); err != nil {
									o.logger.Printf("remove trigger label %q on %s#%d: %v", triggerLabel, t.Repo, t.IssueNumber, err)
								} else {
									seenKey := kvLabelSeenPref + t.Repo + ":" + strings.ToLower(triggerLabel)
									o.removeLabelSeen(ctx, seenKey, t.IssueNumber)
								}
								break
							}
						}
					}
				}
			}
		}
	}

	return nil
}

func (o *Orchestrator) finalizeSuccess(ctx context.Context, t *store.Task, elapsed time.Duration, ex *activeExecution) {
	ex.mu.Lock()
	shutdownGen := ex.agentShutdown
	autoGen := ex.autoShutdownGen
	ex.mu.Unlock()
	o.notifyTaskCompleted(ctx, t, elapsed)
	switch {
	case shutdownGen != nil:
		o.power.Handle(ctx, power.Request{
			WhenIdle: true, AuthorizedAgent: true, ExpectedCancelGen: shutdownGen, Source: "agent:" + t.ID,
		})
	case autoGen != nil:
		o.power.Handle(ctx, power.Request{
			WhenIdle: true, ExpectedCancelGen: autoGen, Source: "auto-shutdown:" + t.ID,
		})
	default:
		o.power.TickWhenIdle(ctx)
	}
}

func (o *Orchestrator) ensurePR(ctx context.Context, owner, repo string, t *store.Task) error {
	ahead, err := o.worktree.CommitCountAhead(ctx, t.WorktreePath, t.BaseBranch)
	if err != nil {
		return fmt.Errorf("check commits ahead of %s: %w", t.BaseBranch, err)
	}

	// Always push when the branch has commits ahead of base (even if a PR already exists from an earlier turn).
	if ahead > 0 {
		if err := o.worktree.PushBranch(ctx, t.WorktreePath, t.Branch); err != nil {
			return fmt.Errorf("push branch %s: %w", t.Branch, err)
		}
	}

	// Look for an open PR matching this branch and base.
	pr, err := o.forgejo.FindOpenPRByHeadBranch(ctx, owner, repo, t.Branch, t.BaseBranch)
	if err != nil {
		return fmt.Errorf("lookup open PR for %s: %w", t.Branch, err)
	}
	if pr != nil {
		t.PRNumber = pr.Number
		t.PRURL = pr.HTMLURL
		o.seedLastReviewIDIfUnset(ctx, owner, repo, t.ID, pr.Number)
		return nil
	}

	if ahead <= 0 {
		return nil
	}

	prTitle := t.IssueTitle
	if strings.TrimSpace(prTitle) == "" {
		prTitle = fmt.Sprintf("Resolve #%d", t.IssueNumber)
	}
	var body strings.Builder
	fmt.Fprintf(&body, "Closes #%d\n", t.IssueNumber)
	if strings.TrimSpace(t.LastSummary) != "" {
		body.WriteString("\n## Summary\n\n")
		body.WriteString(t.LastSummary)
		body.WriteByte('\n')
	}

	created, err := o.forgejo.CreatePR(ctx, owner, repo, prTitle, body.String(), t.Branch, t.BaseBranch)
	if err != nil {
		return fmt.Errorf("create PR for %s: %w", t.Branch, err)
	}
	t.PRNumber = created.Number
	t.PRURL = created.HTMLURL
	o.seedLastReviewIDIfUnset(ctx, owner, repo, t.ID, created.Number)
	return nil
}

func (o *Orchestrator) failTask(ctx context.Context, t *store.Task, err error) {
	now := time.Now().UTC()
	t.Status = store.StatusFailed
	t.LastError = err.Error()
	t.FinishedAt = &now
	_ = o.store.UpsertTask(context.Background(), t)

	o.logger.Printf("task %s failed: %v", t.ID, err)
	tag := taskTag(t)
	o.notifyMatrixRef(context.Background(),
		fmt.Sprintf("❌ [%s] Failed: %s", tag, err.Error()),
		fmt.Sprintf("❌ %s Failed: %s", matrix.FormatBold("["+tag+"]"), matrix.EscapeHTML(err.Error())),
		"task", t.ID,
	)
	o.power.TickWhenIdle(context.Background())
}

func (o *Orchestrator) resolveTask(ctx context.Context, query string) (*store.Task, error) {
	state := o.runtime(ctx)
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, fmt.Errorf("%w: task ID is required", ipc.ErrBadRequest)
	}
	// Resolve stable numeric short ID (e.g. "3" or "#3") first.
	if numStr := strings.TrimPrefix(q, "#"); numStr != "" {
		if sid, err := strconv.ParseInt(numStr, 10, 64); err == nil && sid > 0 {
			if t, err := o.store.GetTaskByShortID(ctx, sid); err == nil {
				return t, nil
			} else if !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
	}
	if t, err := o.store.GetTask(ctx, q); err == nil {
		return t, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if parsed, err := forgejo.ParseIssueTarget(q); err == nil {
		if repoCfg, ok := state.Config.ResolveRepo(parsed.Repo); ok {
			if t, err := o.store.GetTaskByRepoIssue(ctx, repoCfg.Name, parsed.IssueNumber); err == nil {
				return t, nil
			} else if !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
	}
	tasks, err := o.store.ListTasks(ctx, 0)
	if err != nil {
		return nil, err
	}
	var match *store.Task
	for _, t := range tasks {
		if strings.EqualFold(t.ID, q) || strings.HasSuffix(strings.ToLower(t.ID), "-"+strings.ToLower(q)) {
			if match != nil {
				return nil, fmt.Errorf("%w: ambiguous task %q matches multiple tasks", ipc.ErrBadRequest, query)
			}
			match = t
		}
	}
	if match != nil {
		return match, nil
	}
	return nil, fmt.Errorf("%w: task %q", ipc.ErrNotFound, query)
}

// =============================================================================
// Formatting & Utilities (Human-readable Matrix & CLI notifications)
// =============================================================================

func taskTag(t *store.Task) string {
	if t == nil {
		return ""
	}
	if t.ShortID > 0 {
		return fmt.Sprintf("#%d %s", t.ShortID, t.ID)
	}
	return t.ID
}

func (o *Orchestrator) notifyTaskStarted(ctx context.Context, t *store.Task, kind string, docCount int) {
	runnerInfo := t.Agent
	if t.Model != "" {
		runnerInfo += " / " + t.Model
	}
	tag := taskTag(t)
	plain := fmt.Sprintf("🚀 [%s] Started (%s, %s)", tag, kind, runnerInfo)
	if docCount > 0 {
		plain += fmt.Sprintf(" — %d docs attached", docCount)
	}
	if t.IssueURL != "" {
		plain += "\n" + t.IssueURL
	}

	label := fmt.Sprintf("[%s]", tag)
	if t.IssueURL != "" {
		label = matrix.FormatLink(t.IssueURL, label)
	} else {
		label = matrix.FormatBold(label)
	}
	html := fmt.Sprintf("🚀 %s Started (%s, %s)", label, matrix.EscapeHTML(kind), matrix.FormatCode(runnerInfo))
	if docCount > 0 {
		html += fmt.Sprintf(" — %d docs attached", docCount)
	}
	o.notifyMatrixRef(ctx, plain, html, "task", t.ID)
}

func (o *Orchestrator) notifyTaskCompleted(ctx context.Context, t *store.Task, elapsed time.Duration) {
	remaining, _ := o.activeTaskDescriptions(ctx, t.ID)
	dur := elapsed.Round(time.Second).String()
	tag := taskTag(t)

	var plainParts []string
	plainParts = append(plainParts, fmt.Sprintf("✅ [%s] Ready (%s)", tag, dur))
	if t.DiffStat != "" {
		plainParts = append(plainParts, t.DiffStat)
	}
	if t.PRNumber > 0 && t.PRURL != "" {
		plainParts = append(plainParts, fmt.Sprintf("PR #%d: %s", t.PRNumber, t.PRURL))
	} else if t.IssueURL != "" {
		plainParts = append(plainParts, t.IssueURL)
	}
	plainParts = append(plainParts, fmt.Sprintf("Remaining active: %d", len(remaining)))

	var htmlParts []string
	title := matrix.FormatBold("[" + tag + "]")
	if t.IssueURL != "" {
		title = matrix.FormatLink(t.IssueURL, "["+tag+"]")
	}
	htmlParts = append(htmlParts, fmt.Sprintf("✅ %s Ready (%s)", title, matrix.EscapeHTML(dur)))
	if t.DiffStat != "" {
		htmlParts = append(htmlParts, matrix.FormatCode(t.DiffStat))
	}
	if t.PRNumber > 0 && t.PRURL != "" {
		htmlParts = append(htmlParts, matrix.FormatLink(t.PRURL, fmt.Sprintf("PR #%d", t.PRNumber)))
	}
	htmlParts = append(htmlParts, fmt.Sprintf("Remaining active: %d", len(remaining)))

	o.notifyMatrixRef(ctx, strings.Join(plainParts, " | "), strings.Join(htmlParts, " | "), "task", t.ID)
}

func formatStatusMessage(st *ipc.StatusResponse) (string, string) {
	var plain, html strings.Builder
	plain.WriteString("deardev Status\n")
	html.WriteString("<b>deardev Status</b><br>")

	if len(st.ActiveTasks) == 0 {
		plain.WriteString("Active: none\n")
		html.WriteString("Active: <i>none</i><br>")
	} else {
		fmt.Fprintf(&plain, "Active (%d):\n", len(st.ActiveTasks))
		fmt.Fprintf(&html, "Active (%d):<ul>", len(st.ActiveTasks))
		for _, t := range st.ActiveTasks {
			line := fmt.Sprintf("- %s [%s] (%s)", taskTag(t), t.Status, t.Agent)
			plain.WriteString(line + "\n")
			if t.ShortID > 0 {
				fmt.Fprintf(&html, "<li>%s %s [%s] (%s)</li>", matrix.FormatBold(fmt.Sprintf("#%d", t.ShortID)), matrix.FormatCode(t.ID), matrix.EscapeHTML(t.Status), matrix.EscapeHTML(t.Agent))
			} else {
				fmt.Fprintf(&html, "<li>%s [%s] (%s)</li>", matrix.FormatCode(t.ID), matrix.EscapeHTML(t.Status), matrix.EscapeHTML(t.Agent))
			}
		}
		html.WriteString("</ul>")
	}

	if len(st.RecentTasks) > 0 {
		plain.WriteString("Recent:\n")
		html.WriteString("Recent:<ul>")
		count := 0
		for _, t := range st.RecentTasks {
			if t.Status == store.StatusRunning || t.Status == store.StatusQueued {
				continue
			}
			if count >= 5 {
				break
			}
			count++
			prPart := ""
			htmlPR := ""
			if t.PRNumber > 0 && t.PRURL != "" {
				prPart = fmt.Sprintf(" PR #%d", t.PRNumber)
				htmlPR = " " + matrix.FormatLink(t.PRURL, fmt.Sprintf("PR #%d", t.PRNumber))
			}
			fmt.Fprintf(&plain, "- %s [%s]%s\n", taskTag(t), t.Status, prPart)
			if t.ShortID > 0 {
				fmt.Fprintf(&html, "<li>%s %s [%s]%s</li>", matrix.FormatBold(fmt.Sprintf("#%d", t.ShortID)), matrix.FormatCode(t.ID), matrix.EscapeHTML(t.Status), htmlPR)
			} else {
				fmt.Fprintf(&html, "<li>%s [%s]%s</li>", matrix.FormatCode(t.ID), matrix.EscapeHTML(t.Status), htmlPR)
			}
		}
		html.WriteString("</ul>")
	}

	fmt.Fprintf(&plain, "System: %s\n", st.ActivitySummary)
	fmt.Fprintf(&html, "System: %s<br>", matrix.EscapeHTML(st.ActivitySummary))
	if st.ShutdownPending {
		fmt.Fprintf(&plain, "Power: shutdown in %ds (!shutdown cancel to abort)\n", st.ShutdownRemainingSec)
		fmt.Fprintf(&html, "Power: <b>shutdown in %ds</b> (send %s to abort)", st.ShutdownRemainingSec, matrix.FormatCode("!shutdown cancel"))
	} else if st.ShutdownWhenIdle {
		plain.WriteString("Power: auto-shutdown armed when idle\n")
		html.WriteString("Power: <b>auto-shutdown armed when idle</b>")
	}
	return strings.TrimSpace(plain.String()), html.String()
}

func formatTaskDetailMessage(det *ipc.TaskDetailResponse) (string, string) {
	t := det.Task
	tag := taskTag(t)
	var plain, html strings.Builder
	fmt.Fprintf(&plain, "Task %s (%s)\nRepo: %s #%d — %s\nAgent: %s\nBranch: %s -> %s\n",
		tag, t.Status, t.Repo, t.IssueNumber, t.IssueTitle, t.Agent, t.Branch, t.BaseBranch)
	fmt.Fprintf(&html, "<b>Task %s</b> [%s]<br>Repo: %s #%d — %s<br>Agent: %s<br>Branch: %s → %s<br>",
		matrix.EscapeHTML(tag), matrix.EscapeHTML(t.Status), matrix.EscapeHTML(t.Repo), t.IssueNumber,
		matrix.EscapeHTML(t.IssueTitle), matrix.FormatCode(t.Agent), matrix.FormatCode(t.Branch), matrix.FormatCode(t.BaseBranch))
	if t.SessionID != "" {
		fmt.Fprintf(&plain, "Session: %s\n", t.SessionID)
		fmt.Fprintf(&html, "Session: %s<br>", matrix.FormatCode(t.SessionID))
	}
	if t.AutoShutdown {
		plain.WriteString("Auto-shutdown: armed\n")
		html.WriteString("Auto-shutdown: <b>armed</b><br>")
	}
	if t.PRURL != "" {
		fmt.Fprintf(&plain, "PR: %s\n", t.PRURL)
		fmt.Fprintf(&html, "PR: %s<br>", matrix.FormatLink(t.PRURL, fmt.Sprintf("#%d", t.PRNumber)))
	}
	if t.DiffStat != "" {
		fmt.Fprintf(&plain, "Diff: %s\n", t.DiffStat)
		fmt.Fprintf(&html, "Diff: %s<br>", matrix.FormatCode(t.DiffStat))
	}
	if t.LastError != "" {
		fmt.Fprintf(&plain, "Error: %s\n", t.LastError)
		fmt.Fprintf(&html, "Error: %s<br>", matrix.EscapeHTML(t.LastError))
	}
	return strings.TrimSpace(plain.String()), html.String()
}

func splitOwnerRepo(full string) (string, string, bool) {
	parts := strings.Split(strings.Trim(strings.TrimSpace(full), "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}

func isAllowedUser(username string, allowed []string) bool {
	for _, a := range allowed {
		if strings.EqualFold(strings.TrimSpace(a), strings.TrimSpace(username)) {
			return true
		}
	}
	return false
}

func sanitizeFileName(name string) string {
	base := filepath.Base(strings.TrimSpace(name))
	if base == "." || base == "/" || base == ".." {
		return ""
	}
	return strings.Map(func(r rune) rune {
		if r == '/' || r == '\\' || r == 0 {
			return '_'
		}
		return r
	}, base)
}

func exitCodeOf(res *runner.RunResult) int {
	if res == nil {
		return 1
	}
	return res.ExitCode
}

func truncateString(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

func readLastLines(path string, n int) ([]string, error) {
	if path == "" || n <= 0 {
		return nil, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	const maxLineBytes = 8 << 10
	br := bufio.NewReader(f)
	ring := make([]string, min(n, matrix.MaxLogLines))
	count, next := 0, 0
	var line []byte
	for {
		fragment, readErr := br.ReadSlice('\n')
		line = append(line, fragment[:min(len(fragment), maxLineBytes-len(line))]...)
		if errors.Is(readErr, bufio.ErrBufferFull) {
			continue
		}
		if len(line) > 0 {
			ring[next] = strings.TrimRight(string(line), "\r\n")
			next = (next + 1) % len(ring)
			count = min(count+1, len(ring))
			line = line[:0]
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	if count < len(ring) {
		return ring[:count], nil
	}
	return append(ring[next:len(ring):len(ring)], ring[:next]...), nil
}
