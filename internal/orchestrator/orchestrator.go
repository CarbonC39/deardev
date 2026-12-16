package orchestrator

import (
	"context"
	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/docs"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/settings"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
	"craft.lomia.uk/CarbonC/deardev/internal/worktree"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	kvMatrixNextBatch = "matrix:next_batch"
	kvLastReviewPref  = "forgejo:last_review:"
	kvPRMergedPref    = "forgejo:pr_merged:"
	kvPRClosedPref    = "forgejo:pr_closed:"
	kvLabelInitPref   = "forgejo:label_init:"
	kvLabelSeenPref   = "forgejo:label_seen:"
)

// Orchestrator coordinates Forgejo polling, Matrix commands, git worktrees,
// document fetching, agent runners, and activity-aware power management.
type Orchestrator struct {
	pollFailureMu     sync.Mutex
	pollFailures      map[string]pollFailure
	prCapabilityMu    sync.Mutex
	prCapabilityUntil map[string]time.Time
	store             *store.Store
	forgejo           *forgejo.Client
	worktree          *worktree.Manager
	matrix            *matrix.Client
	power             *power.Guard
	logger            *log.Logger

	state           atomic.Pointer[runtimeState]
	configMu        sync.Mutex
	configUpdates   chan struct{}
	configPath      string
	baseConfig      *config.Config
	injectedRunners *runner.Registry
	injectedDocs    *docs.Fetcher
	cfgChangedCh    chan struct{}

	sem                    dynamicSemaphore
	tracker                taskTracker
	runCtx                 atomic.Pointer[context.Context]
	docPublishLocks        [64]sync.Mutex
	afterEnqueueSupplement func(int64)
	beforePrepareSuccess   func()
	scanMu                 sync.Mutex
	scans                  map[string]repoScan

	wg sync.WaitGroup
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
		configUpdates:   make(chan struct{}, 1),
		store:           opts.Store,
		forgejo:         opts.Forgejo,
		worktree:        wtMgr,
		matrix:          opts.Matrix,
		logger:          logger,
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
	state, err := o.makeRuntimeState(effective)
	if err != nil {
		return nil, err
	}
	o.state.Store(state)

	return o, nil
}

func buildDefaultRegistry(cfg *config.Config) (*runner.Registry, error) {
	return runner.BuildRegistry(cfg.Runners)
}

func (o *Orchestrator) daemonContext() context.Context {
	if ctx := o.runCtx.Load(); ctx != nil {
		return *ctx
	}
	return context.Background()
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
	o.runCtx.Store(&ctx)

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

	o.wg.Go(func() { o.runGC(ctx) })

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
	signals := o.tracker.stopAll()
	for _, signal := range signals {
		if signal.cancel != nil {
			signal.cancel()
		}
	}
	for _, signal := range signals {
		if signal.proc != nil {
			if err := signal.proc.Stop(grace); err != nil {
				o.logger.Printf("stop active process: %v", err)
			}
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
