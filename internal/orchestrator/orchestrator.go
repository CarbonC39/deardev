package orchestrator

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/docs"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
	"craft.lomia.uk/CarbonC/deardev/internal/worktree"
)

const kvMatrixNextBatch = "matrix:next_batch"

// Orchestrator hosts agent sessions and routes Matrix and Forgejo events.
type Orchestrator struct {
	cfg      *config.Config
	runners  *runner.Registry
	docs     *docs.Fetcher
	store    *store.Store
	forgejo  *forgejo.Client
	worktree *worktree.Manager
	matrix   *matrix.Client
	power    *power.Guard
	logger   *log.Logger

	sem               dynamicSemaphore
	tracker           taskTracker
	reactions         reactionCoordinator
	runCtx            atomic.Pointer[context.Context]
	matrixStarting    atomic.Bool
	matrixCommandMu   sync.Mutex
	taskMu            sync.Mutex // Serializes full task writes with PR discovery.
	shutdownMu        sync.Mutex // Protects shutdown intents and serializes them with cancellation.
	mxShutdownIntents map[string]mxShutdownIntent
	doneExcludedProcs map[verifiedProcKey]doneExcludedProc
	threadMu          sync.Mutex // Serializes creation of a task's Matrix root.
	cloneMu           sync.Mutex // Serializes publishing workspace clones.
	pollMu            sync.Mutex
	pollEndMu         sync.Mutex
	mxGate            chan struct{}
	mxWaiters         sync.Map // Matrix question event ID to *mxWaiter.
	mxSubMu           sync.Mutex
	mxSubs            map[string]map[chan struct{}]bool // true for a streaming watcher
	wg                sync.WaitGroup
}

type Options struct {
	ConfigPath string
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

func New(opts Options) (*Orchestrator, error) {
	if opts.Store == nil {
		return nil, errors.New("orchestrator: store is required")
	}
	cfg := opts.Config
	if cfg == nil {
		var err error
		cfg, err = config.Load(config.ResolveConfigPath(opts.ConfigPath))
		if err != nil {
			return nil, err
		}
	}
	if opts.Logger == nil {
		opts.Logger = log.New(os.Stderr, "[deardev] ", log.LstdFlags)
	}
	if opts.Worktree == nil {
		opts.Worktree = worktree.NewManager()
	}
	if opts.Docs == nil {
		opts.Docs = docs.NewFetcherWithOptions(cfg.Docs.FetcherOptions())
	}
	if opts.Runners == nil {
		var err error
		opts.Runners, err = runner.BuildRegistry(cfg.Runners)
		if err != nil {
			return nil, err
		}
	}
	o := &Orchestrator{
		mxGate:            make(chan struct{}, 1),
		mxShutdownIntents: make(map[string]mxShutdownIntent),
		doneExcludedProcs: make(map[verifiedProcKey]doneExcludedProc),
		cfg:               cfg, store: opts.Store, forgejo: opts.Forgejo, worktree: opts.Worktree,
		docs: opts.Docs, runners: opts.Runners, matrix: opts.Matrix, logger: opts.Logger, power: opts.Power,
	}
	if o.matrix != nil {
		o.matrix.SetLogger(o.logger)
		gen, err := o.store.MaxMatrixReactionTurn(context.Background())
		if err != nil {
			return nil, fmt.Errorf("read Matrix reaction generation: %w", err)
		}
		o.tracker.nextGen = gen
	}
	if o.power == nil {
		o.power = power.NewGuard(power.OptionsFromConfig(cfg.Power), o.activeTaskDescriptions, o.notifyMatrix)
	}
	o.power.SetSingleExcludedProcs(o.singleExcludedProcs)
	o.sem.SetLimit(max(1, cfg.MaxConcurrentTasks))
	return o, nil
}

// persistTask preserves association changes made while an execution held a task snapshot.
func (o *Orchestrator) persistTask(ctx context.Context, t *store.Task) error {
	o.taskMu.Lock()
	defer o.taskMu.Unlock()
	return o.persistTaskLocked(ctx, t, false)
}

func (o *Orchestrator) persistTaskLocked(ctx context.Context, t *store.Task, updateAutoShutdown bool) error {
	if err := o.mergeTaskLocked(ctx, t, updateAutoShutdown); err != nil {
		return err
	}
	return o.store.UpsertTask(ctx, t)
}

func (o *Orchestrator) mergeTaskLocked(ctx context.Context, t *store.Task, updateAutoShutdown bool) error {
	current, err := o.store.GetTask(ctx, t.ID)
	if err == nil {
		if current.Status != store.StatusCleaned && t.Branch == current.Branch {
			t.PRNumber, t.PRURL = current.PRNumber, current.PRURL
		}
		if t.MatrixThreadID == "" {
			t.MatrixThreadID = current.MatrixThreadID
		}
		if !updateAutoShutdown {
			t.AutoShutdown = current.AutoShutdown
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	return nil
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
	if ctx.Value(daemonLockKey{}) == o.cfg.DataDir {
		return o.run(ctx)
	}
	return WithDaemonLock(ctx, o.cfg.DataDir, func(ctx context.Context) error {
		return o.run(ctx)
	})
}

func (o *Orchestrator) run(ctx context.Context) error {
	o.runCtx.Store(&ctx)

	if err := o.recoverInterruptedTasks(ctx); err != nil {
		return fmt.Errorf("recover interrupted tasks: %w", err)
	}

	if err := o.recoverPendingReactions(ctx); err != nil {
		return err
	}

	if err := o.recoverPendingPolls(ctx); err != nil {
		return fmt.Errorf("recover Matrix polls: %w", err)
	}

	if o.matrix != nil && o.cfg.Matrix.Enabled {
		o.matrixStarting.Store(true)
	}
	ipcSrv := ipc.NewServer(o.cfg.SocketPath, o)
	if err := ipcSrv.Start(ctx); err != nil {
		o.wg.Wait()
		return fmt.Errorf("start ipc server: %w", err)
	}
	defer ipcSrv.Close()
	o.logger.Printf("IPC listening on %s", o.cfg.SocketPath)

	if o.forgejo != nil {
		o.wg.Add(1)
		go func() {
			defer o.wg.Done()
			o.runForgejoLoop(ctx)
		}()
	}

	if o.matrix != nil && o.cfg.Matrix.Enabled {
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
				if o.matrix != nil {
					if err := o.pruneMX(ctx, time.Time{}); err != nil && ctx.Err() == nil {
						o.logger.Printf("expire standalone Matrix connections: %v", err)
					}
				}
				o.expireMXShutdownIntents(time.Now())
				o.power.TickWhenIdle(ctx)
				if err := o.recoverPendingReactions(ctx); err != nil {
					o.logger.Print(err)
				}
				if err := o.sendPendingPollEnds(ctx); err != nil {
					o.logger.Printf("retry Matrix poll closures: %v", err)
				}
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
			t.Status = store.StatusIdle
			t.LastError = "interrupted by daemon restart"
			t.FinishedAt = &now
			var err error
			if o.matrix != nil {
				err = o.store.UpsertInterruptedMatrixTask(ctx, t, o.matrix.RoomID())
			} else {
				err = o.store.UpsertTask(ctx, t)
			}
			if err != nil {
				return err
			}
			o.logger.Printf("marked stale task %s as idle after restart", t.ID)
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
	tasks, err := o.store.ListOpenTasks(ctx)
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
	if o.hasActiveMXAsk("") {
		out = append(out, "standalone Matrix question")
	}
	connections, err := o.activeMXWork(ctx)
	if err != nil {
		return nil, err
	}
	for _, c := range connections {
		out = append(out, fmt.Sprintf("connection c%d", c.ShortID))
	}
	return out, nil
}
