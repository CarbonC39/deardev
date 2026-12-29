package power

import (
	"context"
	"fmt"
	"html"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const (
	defaultGracePeriod   = 60 * time.Second
	defaultIdleThreshold = 10 * time.Minute
	defaultPoweroffCmd   = "systemctl poweroff"

	preShutdownTimeout   = 15 * time.Second
	loginctlTimeout      = 10 * time.Second
	poweroffCmdTimeout   = 30 * time.Second
	notifyDesktopTimeout = 3 * time.Second
	doctorCmdTimeout     = 5 * time.Second
)

// Options configures the power guard activity checks and shutdown behavior.
type Options struct {
	Enabled             bool
	GracePeriod         time.Duration
	IdleThreshold       time.Duration
	CheckSSH            bool
	CheckDesktopIdle    bool
	WatchProcesses      []string
	PreShutdownCheckCmd string
	PoweroffCmd         string
	AllowAgentShutdown  bool
	NotifyDesktop       bool
}

// ActiveTasksFunc returns descriptions of active or queued tasks, excluding excludeTaskID if non-empty.
type ActiveTasksFunc func(ctx context.Context, excludeTaskID string) ([]string, error)

// VerifiedProcess identifies one process instance using Linux /proc metadata.
type VerifiedProcess struct {
	PID       int
	StartTime uint64
	UID       int
	Comm      string
}

// SingleExcludedProcsFunc returns process identities to exempt individually.
type SingleExcludedProcsFunc func(ctx context.Context) ([]VerifiedProcess, error)

// NotifierFunc broadcasts shutdown lifecycle messages (countdown, cancelled, aborted, failed).
type NotifierFunc func(ctx context.Context, plain, html string)

// ActivityReport describes whether the system is currently idle and any reasons it is busy.
type ActivityReport struct {
	Idle    bool
	Reasons []string
}

// Request represents a shutdown, when-idle, dry-run, or cancel command.
type Request struct {
	WhenIdle          bool
	Cancel            bool
	DryRun            bool
	Force             bool
	FromTask          string
	CallerPID         int
	Source            string
	AuthorizedAgent   bool    `json:"-"`
	ExpectedCancelGen *uint64 `json:"-"`
}

// Result describes the outcome of handling a Request.
type Result struct {
	Accepted      bool
	ArmedWhenIdle bool
	Busy          bool
	Reasons       []string
	Message       string
}

// StateSnapshot represents a point-in-time view of the guard's armed and countdown state.
type StateSnapshot struct {
	WhenIdleArmed      bool
	CountdownActive    bool
	CountdownRemaining time.Duration
	CountdownSource    string
}

type procEntry struct {
	pid       int
	ppid      int
	state     byte
	comm      string
	cmdline   []string
	startTime uint64
	uid       int
}

type cmdRunnerFunc func(ctx context.Context, name string, args ...string) ([]byte, error)
type procReaderFunc func(ctx context.Context) ([]procEntry, error)

// Guard coordinates multi-dimensional idle detection, shutdown-when-idle arming,
// and cancellable grace-period poweroff countdowns.
type Guard struct {
	opts        Options
	activeTasks ActiveTasksFunc
	notifier    NotifierFunc

	mu                sync.Mutex
	closed            bool
	whenIdleArmed     bool
	countdownActive   bool
	countdownDeadline time.Time
	cancelGen         uint64
	activityVersion   uint64
	pendingActivity   int
	countdownSource   string
	countdownCancel   context.CancelFunc
	countdownGen      uint64
	singleExcluded    SingleExcludedProcsFunc

	procReader      procReaderFunc
	cmdRunner       cmdRunnerFunc
	now             func() time.Time
	monotonicMicros func() (int64, bool)
	selfPID         int
	notifyDesktopFn func(ctx context.Context, summary, body string)
	wg              sync.WaitGroup
}

// NewGuard constructs a Guard with normalized defaults.
func NewGuard(opts Options, activeTasks ActiveTasksFunc, notifier NotifierFunc) *Guard {
	if opts.GracePeriod <= 0 {
		opts.GracePeriod = defaultGracePeriod
	}
	if opts.IdleThreshold <= 0 {
		opts.IdleThreshold = defaultIdleThreshold
	}
	if strings.TrimSpace(opts.PoweroffCmd) == "" {
		opts.PoweroffCmd = defaultPoweroffCmd
	}
	if len(opts.WatchProcesses) > 0 {
		copied := make([]string, len(opts.WatchProcesses))
		copy(copied, opts.WatchProcesses)
		opts.WatchProcesses = copied
	}

	g := &Guard{
		opts:        opts,
		activeTasks: activeTasks,
		notifier:    notifier,
		procReader: func(ctx context.Context) ([]procEntry, error) {
			return readProcFS(ctx, "/proc")
		},
		cmdRunner:       defaultCmdRunner,
		now:             time.Now,
		monotonicMicros: defaultMonotonicMicros,
		selfPID:         os.Getpid(),
	}
	g.notifyDesktopFn = g.defaultNotifyDesktop
	return g
}

// UpdateOptions replaces the effective settings and cancels pending shutdown when disabled.
func (g *Guard) UpdateOptions(opts Options) {
	opts.WatchProcesses = slices.Clone(opts.WatchProcesses)
	if strings.TrimSpace(opts.PoweroffCmd) == "" {
		opts.PoweroffCmd = defaultPoweroffCmd
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.opts = opts
	if !opts.Enabled {
		g.whenIdleArmed = false
		if g.countdownCancel != nil {
			g.countdownCancel()
			g.countdownCancel = nil
			g.countdownActive = false
			g.countdownGen++
			g.countdownDeadline = time.Time{}
			g.countdownSource = ""
		}
	}
}

func (g *Guard) options() Options {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.opts
}

// SetSingleExcludedProcs installs the callback used on every activity check.
func (g *Guard) SetSingleExcludedProcs(fn SingleExcludedProcsFunc) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.singleExcluded = fn
}

// CheckActivity inspects tasks, watched processes, loginctl sessions, and any
// configured pre-shutdown hook to determine whether the host is idle.
func (g *Guard) CheckActivity(ctx context.Context, excludeTaskID string, callerPID int) ActivityReport {
	report, _ := g.checkActivity(ctx, excludeTaskID, callerPID)
	return report
}

// NotifyActivity records work admitted while an activity check may be in progress.
func (g *Guard) NotifyActivity() {
	g.mu.Lock()
	g.activityVersion++
	g.mu.Unlock()
}

// BeginActivity guards work that is being admitted but is not visible to
// the activity checker yet. Call the returned function after publishing it.
func (g *Guard) BeginActivity() func() {
	g.mu.Lock()
	g.pendingActivity++
	g.activityVersion++
	g.mu.Unlock()
	return func() {
		g.mu.Lock()
		g.pendingActivity--
		g.activityVersion++
		g.mu.Unlock()
	}
}

func (g *Guard) checkActivity(ctx context.Context, excludeTaskID string, callerPID int) (ActivityReport, uint64) {
	g.mu.Lock()
	opts, singleExcluded, version := g.opts, g.singleExcluded, g.activityVersion
	g.mu.Unlock()

	reasons := g.checkFastActivity(ctx, excludeTaskID, callerPID, opts, singleExcluded)
	hook := strings.TrimSpace(opts.PreShutdownCheckCmd)
	if opts.CheckSSH || opts.CheckDesktopIdle {
		reasons = append(reasons, g.checkLoginctlSessions(ctx, opts)...)
	}
	if hook != "" {
		if reason, busy := g.runPreShutdownHook(ctx, hook); busy {
			reasons = append(reasons, reason)
		}
	}
	if len(reasons) == 0 && (opts.CheckSSH || opts.CheckDesktopIdle || hook != "") {
		reasons = g.checkFastActivity(ctx, excludeTaskID, callerPID, opts, singleExcluded)
	}
	g.mu.Lock()
	if len(reasons) == 0 && (version != g.activityVersion || g.pendingActivity != 0) {
		reasons = append(reasons, "new activity arrived during the shutdown check")
	}
	g.mu.Unlock()
	return ActivityReport{Idle: len(reasons) == 0, Reasons: reasons}, version
}

func (g *Guard) checkFastActivity(ctx context.Context, excludeTaskID string, callerPID int, opts Options, singleExcluded SingleExcludedProcsFunc) []string {
	var reasons []string

	// 1. Active/queued tasks managed by daemon.
	if g.activeTasks != nil {
		tasks, err := g.activeTasks(ctx, excludeTaskID)
		if err != nil {
			reasons = append(reasons, fmt.Sprintf("failed to check active tasks: %v", err))
		} else if len(tasks) > 0 {
			reasons = append(reasons, formatActiveTasksReason(tasks))
		}
	}

	// 2. Watched processes in /proc.
	var verified []VerifiedProcess
	if singleExcluded != nil {
		procs, err := singleExcluded(ctx)
		if err != nil {
			reasons = append(reasons, fmt.Sprintf("failed to check process exemptions: %v", err))
		} else {
			verified = procs
		}
	}
	if len(opts.WatchProcesses) > 0 {
		procReasons := g.checkWatchedProcesses(ctx, callerPID, opts.WatchProcesses, verified)
		reasons = append(reasons, procReasons...)
	}

	return reasons
}

// Handle processes a shutdown, when-idle, dry-run, or cancel request.
func (g *Guard) Handle(ctx context.Context, req Request) Result {
	if req.Cancel && (req.WhenIdle || req.Force || req.DryRun) || req.DryRun && (req.WhenIdle || req.Force) || req.Force && req.WhenIdle {
		return Result{Message: "conflicting shutdown options"}
	}
	if req.Cancel {
		return g.handleCancel(ctx, req)
	}

	if req.DryRun {
		report := g.CheckActivity(ctx, req.FromTask, req.CallerPID)
		snap := g.State()
		msg := "system is idle (dry-run)"
		if !report.Idle {
			msg = fmt.Sprintf("system is busy (dry-run): %s", strings.Join(report.Reasons, "; "))
		}
		return Result{
			Accepted:      true,
			ArmedWhenIdle: snap.WhenIdleArmed,
			Busy:          !report.Idle,
			Reasons:       report.Reasons,
			Message:       msg,
		}
	}

	opts := g.options()
	if !opts.Enabled {
		return Result{
			Accepted: false,
			Message:  "power guard is disabled",
		}
	}

	srcLower := strings.ToLower(strings.TrimSpace(req.Source))
	if (req.FromTask != "" || srcLower == "agent" || strings.HasPrefix(srcLower, "agent:")) && !opts.AllowAgentShutdown && !req.AuthorizedAgent {
		return Result{
			Accepted: false,
			Message:  "agent-initiated shutdown is disabled",
		}
	}

	if req.WhenIdle {
		g.mu.Lock()
		if g.closed || !g.opts.Enabled {
			g.mu.Unlock()
			return Result{Message: "power guard is disabled"}
		}
		if req.ExpectedCancelGen != nil && g.cancelGen != *req.ExpectedCancelGen {
			g.mu.Unlock()
			return Result{Message: "shutdown request was cancelled"}
		}
		g.whenIdleArmed = true
		gen := g.cancelGen
		alreadyCountdown := g.countdownActive
		g.mu.Unlock()

		if alreadyCountdown {
			return Result{
				Accepted:      true,
				ArmedWhenIdle: true,
				Message:       "shutdown-when-idle armed; countdown already active",
			}
		}

		report := g.CheckActivity(ctx, req.FromTask, req.CallerPID)
		if g.CancelGen() != gen {
			return Result{Message: "shutdown request was cancelled"}
		}
		if !report.Idle {
			return Result{
				Accepted:      true,
				ArmedWhenIdle: true,
				Busy:          true,
				Reasons:       report.Reasons,
				Message:       "armed shutdown when idle; system is currently busy",
			}
		}

		started := g.startCountdown(req.Source, false, true, gen)
		if !started {
			if g.CancelGen() != gen {
				return Result{Message: "shutdown request was cancelled"}
			}
			return Result{
				Accepted:      true,
				ArmedWhenIdle: true,
				Message:       "shutdown countdown already active",
			}
		}
		return Result{
			Accepted:      true,
			ArmedWhenIdle: true,
			Message:       fmt.Sprintf("system is idle; starting poweroff countdown (%s)", formatDuration(opts.GracePeriod)),
		}
	}

	// Immediate shutdown request.
	gen := g.CancelGen()
	if req.ExpectedCancelGen != nil && gen != *req.ExpectedCancelGen {
		return Result{Message: "shutdown request was cancelled"}
	}
	if !req.Force {
		report := g.CheckActivity(ctx, req.FromTask, req.CallerPID)
		if !report.Idle {
			return Result{
				Accepted: false,
				Busy:     true,
				Reasons:  report.Reasons,
				Message:  fmt.Sprintf("shutdown blocked: %s", strings.Join(report.Reasons, "; ")),
			}
		}
	}

	started := g.startCountdown(req.Source, req.Force, false, gen)
	if !started {
		if g.CancelGen() != gen {
			return Result{Message: "shutdown request was cancelled"}
		}
		snap := g.State()
		return Result{
			Accepted:      true,
			ArmedWhenIdle: snap.WhenIdleArmed,
			Message:       "shutdown countdown already active",
		}
	}

	snap := g.State()
	return Result{
		Accepted:      true,
		ArmedWhenIdle: snap.WhenIdleArmed,
		Message:       fmt.Sprintf("poweroff countdown started (%s)", formatDuration(opts.GracePeriod)),
	}
}

// TickWhenIdle checks whether shutdown-when-idle is armed and starts the
// grace-period countdown if the system has become idle.
func (g *Guard) TickWhenIdle(ctx context.Context) {
	if !g.options().Enabled {
		return
	}

	g.mu.Lock()
	armed := g.whenIdleArmed
	active := g.countdownActive
	gen := g.cancelGen
	g.mu.Unlock()

	if !armed || active {
		return
	}

	report := g.CheckActivity(ctx, "", 0)
	if !report.Idle {
		return
	}

	g.startCountdown("when-idle", false, true, gen)
}

// Close cancels any active countdown and waits for background goroutines to finish.
func (g *Guard) Close() {
	g.mu.Lock()
	g.closed = true
	cancel := g.countdownCancel
	g.countdownCancel = nil
	g.countdownActive = false
	g.countdownGen++
	g.whenIdleArmed = false
	g.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	g.wg.Wait()
}

// State returns a snapshot of the guard's current armed/countdown state.
func (g *Guard) State() StateSnapshot {
	g.mu.Lock()
	defer g.mu.Unlock()

	snap := StateSnapshot{
		WhenIdleArmed:   g.whenIdleArmed,
		CountdownActive: g.countdownActive,
		CountdownSource: g.countdownSource,
	}
	if g.countdownActive {
		rem := max(0, g.countdownDeadline.Sub(g.now()))
		snap.CountdownRemaining = rem
	}
	return snap
}

func (g *Guard) CancelGen() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cancelGen
}

func (g *Guard) handleCancel(ctx context.Context, req Request) Result {
	g.mu.Lock()
	g.cancelGen++
	wasCountdown := g.countdownActive
	wasArmed := g.whenIdleArmed
	cancel := g.countdownCancel
	g.countdownCancel = nil
	g.countdownActive = false
	g.countdownDeadline = time.Time{}
	g.countdownSource = ""
	g.countdownGen++
	g.whenIdleArmed = false
	g.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	source := sourceDisplay(req.Source)
	if wasCountdown || wasArmed {
		var what, plain string
		switch {
		case wasCountdown && wasArmed:
			what = "shutdown countdown cancelled and shutdown-when-idle disarmed"
			plain = fmt.Sprintf("Poweroff countdown cancelled and shutdown-when-idle disarmed (by %s).", source)
		case wasCountdown:
			what = "shutdown countdown cancelled"
			plain = fmt.Sprintf("Poweroff countdown cancelled (by %s).", source)
		default:
			what = "shutdown-when-idle disarmed"
			plain = fmt.Sprintf("Shutdown-when-idle disarmed (by %s).", source)
		}
		htmlMsg := fmt.Sprintf("<p>%s</p>", html.EscapeString(plain))
		g.notify(ctx, plain, htmlMsg)

		return Result{
			Accepted: true,
			Message:  what,
		}
	}

	return Result{
		Accepted: true,
		Message:  "no active shutdown countdown or armed idle shutdown",
	}
}

func (g *Guard) startCountdown(source string, force, requireArmed bool, cancelGen uint64) bool {
	g.mu.Lock()
	if g.closed || !g.opts.Enabled || g.countdownActive || g.cancelGen != cancelGen {
		g.mu.Unlock()
		return false
	}
	if requireArmed && !g.whenIdleArmed {
		g.mu.Unlock()
		return false
	}

	cdCtx, cancel := context.WithCancel(context.Background())
	g.countdownGen++
	gen := g.countdownGen
	g.countdownActive = true
	opts := g.opts
	g.countdownDeadline = g.now().Add(opts.GracePeriod)
	timer := time.NewTimer(opts.GracePeriod)
	g.countdownSource = source
	g.countdownCancel = cancel
	g.wg.Add(1)
	g.mu.Unlock()

	go func() {
		defer g.wg.Done()
		defer cancel()
		g.runCountdown(cdCtx, timer, gen, source, force, opts)
	}()
	return true
}

func (g *Guard) runCountdown(cdCtx context.Context, timer *time.Timer, gen uint64, source string, force bool, opts Options) {
	defer timer.Stop()
	if cdCtx.Err() != nil {
		return
	}

	durStr := formatDuration(opts.GracePeriod)
	srcLabel := sourceDisplay(source)
	plain := fmt.Sprintf("System will power off in %s (source: %s). Cancel before timer expires to abort.", durStr, srcLabel)
	htmlMsg := fmt.Sprintf(
		"<p><strong>System will power off in %s</strong> (source: <code>%s</code>). Cancel before timer expires to abort.</p>",
		html.EscapeString(durStr),
		html.EscapeString(srcLabel),
	)
	g.wg.Go(func() { g.notify(cdCtx, plain, htmlMsg) })

	if opts.NotifyDesktop && g.notifyDesktopFn != nil {
		g.wg.Go(func() { g.notifyDesktopFn(cdCtx, "System Poweroff Scheduled", plain) })
	}

	select {
	case <-cdCtx.Done():
		return
	case <-timer.C:
	}

	var report ActivityReport
	var activityVersion uint64
	if !force {
		// The final check includes every task and caller process.
		report, activityVersion = g.checkActivity(cdCtx, "", 0)
	}

	g.mu.Lock()
	if cdCtx.Err() != nil || !g.opts.Enabled || g.countdownGen != gen {
		g.mu.Unlock()
		return
	}
	if !force && (!report.Idle || g.activityVersion != activityVersion || g.pendingActivity != 0) {
		g.clearCountdownLocked(gen, false)
		g.mu.Unlock()
		reasonText := strings.Join(report.Reasons, "; ")
		if reasonText == "" {
			reasonText = "new activity arrived during the shutdown check"
		}
		abortPlain := fmt.Sprintf("System poweroff aborted: activity detected (%s).", reasonText)
		abortHTML := fmt.Sprintf(
			"<p><strong>System poweroff aborted:</strong> activity detected (%s).</p>",
			html.EscapeString(reasonText),
		)
		g.notify(context.Background(), abortPlain, abortHTML)
		return
	}
	poweroffCmd := g.opts.PoweroffCmd
	g.clearCountdownLocked(gen, true)
	g.mu.Unlock()

	execCtx, cancel := context.WithTimeout(context.Background(), poweroffCmdTimeout)
	defer cancel()
	out, err := g.cmdRunner(execCtx, "sh", "-c", poweroffCmd)
	if err != nil {
		trimmed := strings.TrimSpace(string(out))
		detail := err.Error()
		if trimmed != "" {
			detail = fmt.Sprintf("%v: %s", err, trimmed)
		}
		failPlain := fmt.Sprintf("Poweroff command failed (%s): %s", poweroffCmd, detail)
		failHTML := fmt.Sprintf(
			"<p><strong>Poweroff command failed</strong> (<code>%s</code>): %s</p>",
			html.EscapeString(poweroffCmd),
			html.EscapeString(detail),
		)
		g.notify(context.Background(), failPlain, failHTML)
	}
}

func (g *Guard) clearCountdown(gen uint64, disarmWhenIdle bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.clearCountdownLocked(gen, disarmWhenIdle)
}

func (g *Guard) clearCountdownLocked(gen uint64, disarmWhenIdle bool) {
	if g.countdownGen != gen {
		return
	}
	g.countdownActive = false
	g.countdownDeadline = time.Time{}
	g.countdownSource = ""
	g.countdownCancel = nil
	if disarmWhenIdle {
		g.whenIdleArmed = false
	}
}

func (g *Guard) notify(ctx context.Context, plain, htmlMsg string) {
	if g.notifier == nil {
		return
	}
	g.notifier(ctx, plain, htmlMsg)
}

func (g *Guard) defaultNotifyDesktop(parentCtx context.Context, summary, body string) {
	if _, err := exec.LookPath("notify-send"); err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(parentCtx, notifyDesktopTimeout)
	defer cancel()
	_, _ = g.cmdRunner(ctx, "notify-send", "-u", "critical", summary, body)
}

func (g *Guard) checkWatchedProcesses(ctx context.Context, callerPID int, watch []string, verified []VerifiedProcess) []string {
	targets := processNames(watch)
	if len(targets) == 0 {
		return nil
	}

	entries, err := g.procReader(ctx)
	if err != nil {
		return []string{fmt.Sprintf("failed to inspect /proc: %v", err)}
	}

	byPID := make(map[int]procEntry, len(entries))
	children := make(map[int][]int, len(entries))
	for _, e := range entries {
		byPID[e.pid] = e
		if e.ppid > 0 {
			children[e.ppid] = append(children[e.ppid], e.pid)
		}
	}

	excluded := computeExcludedPIDs(byPID, children, g.selfPID, callerPID)

	var matched []procEntry
	for _, e := range entries {
		if excluded[e.pid] || e.state == 'Z' {
			continue
		}
		if isIgnoredBackgroundGit(e) {
			continue
		}
		if matchWatchedProcess(e, targets) && !slices.ContainsFunc(verified, e.matchesIdentity) {
			matched = append(matched, e)
		}
	}

	sort.Slice(matched, func(i, j int) bool {
		return matched[i].pid < matched[j].pid
	})

	reasons := make([]string, 0, len(matched))
	for _, e := range matched {
		reasons = append(reasons, fmt.Sprintf("watched process running: %s (pid %d)", e.comm, e.pid))
	}
	return reasons
}

func (e procEntry) matchesIdentity(p VerifiedProcess) bool {
	return e.pid == p.PID && p.StartTime > 0 && e.startTime == p.StartTime &&
		p.UID >= 0 && e.uid == p.UID && (p.Comm == "" || e.comm == p.Comm)
}

// MatchesVerifiedProcess checks a current process identity and executable name.
func MatchesVerifiedProcess(p VerifiedProcess, names []string) bool {
	if p.PID <= 0 || p.StartTime == 0 || p.UID < 0 {
		return false
	}
	dir := filepath.Join("/proc", strconv.Itoa(p.PID))
	e, ok := readProcEntry(p.PID, dir)
	if !ok || !e.matchesIdentity(p) {
		return false
	}
	targets := processNames(names)
	if matchProcessName(e.comm, targets) {
		return true
	}
	exe, err := os.Readlink(filepath.Join(dir, "exe"))
	if err != nil {
		return false
	}
	if matchProcessName(exe, targets) {
		return true
	}
	// Only interpreters can identify the agent by a script argument. A
	// general watch-list match could also find an editor visiting that path.
	switch filepath.Base(exe) {
	case "node", "nodejs", "bun", "deno":
		return matchWatchedProcess(e, targets)
	case "sh", "bash", "dash", "zsh":
		return len(e.cmdline) > 1 && matchProcessName(e.cmdline[1], targets)
	}
	return false
}

func processNames(names []string) map[string]struct{} {
	targets := make(map[string]struct{}, len(names))
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		targets[name] = struct{}{}
		if base := filepath.Base(name); base != "" && base != "." && base != string(filepath.Separator) {
			targets[base] = struct{}{}
		}
	}
	return targets
}

func computeExcludedPIDs(byPID map[int]procEntry, children map[int][]int, selfPID, callerPID int) map[int]bool {
	excluded := make(map[int]bool)

	markAncestors := func(start int) {
		cur := start
		for cur > 0 && !excluded[cur] {
			excluded[cur] = true
			entry, ok := byPID[cur]
			if !ok {
				break
			}
			cur = entry.ppid
		}
	}

	markDescendants := func(start int) {
		if start <= 0 {
			return
		}
		queue := []int{start}
		seen := map[int]bool{start: true}
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			excluded[cur] = true
			for _, child := range children[cur] {
				if !seen[child] {
					seen[child] = true
					queue = append(queue, child)
				}
			}
		}
	}

	markAncestors(selfPID)
	markAncestors(callerPID)
	markDescendants(selfPID)
	markDescendants(callerPID)

	return excluded
}

func readProcFS(ctx context.Context, procRoot string) ([]procEntry, error) {
	dirEntries, err := os.ReadDir(procRoot)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", procRoot, err)
	}

	var entries []procEntry
	for _, de := range dirEntries {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !de.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(de.Name())
		if err != nil || pid <= 0 {
			continue
		}

		if e, ok := readProcEntry(pid, filepath.Join(procRoot, de.Name())); ok {
			entries = append(entries, e)
		}
	}
	return entries, nil
}

func readProcEntry(pid int, dir string) (procEntry, bool) {
	statPath := filepath.Join(dir, "stat")
	raw, err := os.ReadFile(statPath)
	if err != nil {
		return procEntry{}, false
	}
	e, ok := parseProcStat(string(raw))
	if !ok || e.state == 'Z' || e.state == 'X' {
		return procEntry{}, false
	}
	e.pid = pid
	if rawCmd, err := os.ReadFile(filepath.Join(dir, "cmdline")); err == nil {
		e.cmdline = strings.FieldsFunc(string(rawCmd), func(r rune) bool { return r == 0 })
	}
	e.uid = readProcUID(filepath.Join(dir, "status"))
	if e.uid >= 0 && e.startTime > 0 {
		// Prevent mixing the UID or command line of a reused PID with the original stat.
		raw, err := os.ReadFile(statPath)
		after, ok := parseProcStat(string(raw))
		if err != nil || !ok || after.startTime != e.startTime || after.comm != e.comm ||
			after.state == 'Z' || after.state == 'X' {
			e.startTime = 0
		}
	}
	return e, true
}

func readProcUID(path string) int {
	status, err := os.ReadFile(path)
	if err != nil {
		return -1
	}
	for _, line := range strings.Split(string(status), "\n") {
		if value, ok := strings.CutPrefix(line, "Uid:"); ok {
			fields := strings.Fields(value)
			if len(fields) == 4 {
				if uid, err := strconv.Atoi(fields[0]); err == nil {
					return uid
				}
			}
			break
		}
	}
	return -1
}

// parseProcStat parses `/proc/<pid>/stat` safely even when comm contains spaces or parentheses.
func parseProcStat(raw string) (procEntry, bool) {
	openIdx := strings.IndexByte(raw, '(')
	closeIdx := strings.LastIndexByte(raw, ')')
	if openIdx < 0 || closeIdx <= openIdx {
		return procEntry{}, false
	}
	rest := strings.Fields(raw[closeIdx+1:])
	if len(rest) < 2 {
		return procEntry{}, false
	}
	p, err := strconv.Atoi(rest[1])
	if err != nil {
		return procEntry{}, false
	}
	e := procEntry{comm: raw[openIdx+1 : closeIdx], state: rest[0][0], ppid: p}
	if len(rest) > 19 {
		// The first field after comm is field 3, and starttime is field 22.
		e.startTime, err = strconv.ParseUint(rest[19], 10, 64)
		if err != nil {
			e.startTime = 0
		}
	}
	return e, true
}

func isIgnoredBackgroundGit(e procEntry) bool {
	if e.comm != "git" || len(e.cmdline) < 2 {
		return false
	}
	for _, arg := range e.cmdline[1:] {
		switch arg {
		case "fsmonitor--daemon", "maintenance", "gc":
			return true
		}
	}
	return false
}

func matchWatchedProcess(e procEntry, targets map[string]struct{}) bool {
	if _, ok := targets[e.comm]; ok {
		return true
	}
	if len(e.cmdline) == 0 {
		return false
	}
	if matchProcessName(e.cmdline[0], targets) {
		return true
	}
	// Check argv[1] for interpreter-launched CLIs (e.g. `node /.../codex`).
	return len(e.cmdline) > 1 && matchProcessName(e.cmdline[1], targets)
}

func matchProcessName(name string, targets map[string]struct{}) bool {
	base := filepath.Base(name)
	if _, ok := targets[base]; ok {
		return true
	}
	// Handle NixOS wrappers such as ".agy-wrapped".
	if strings.HasPrefix(base, ".") && strings.HasSuffix(base, "-wrapped") {
		unwrapped := strings.TrimSuffix(strings.TrimPrefix(base, "."), "-wrapped")
		_, ok := targets[unwrapped]
		return ok
	}
	return false
}

type loginctlSessionSummary struct {
	id    string
	user  string
	class string
	tty   string
}

func (g *Guard) checkLoginctlSessions(ctx context.Context, opts Options) []string {
	listCtx, cancel := context.WithTimeout(ctx, loginctlTimeout)
	defer cancel()

	out, err := g.cmdRunner(listCtx, "loginctl", "list-sessions", "--no-legend")
	if err != nil {
		if isCommandNotFound(err) {
			return []string{"loginctl is unavailable; cannot check login sessions"}
		}
		return []string{fmt.Sprintf("failed to query loginctl sessions: %v", err)}
	}

	sessions := parseListSessions(string(out))
	if len(sessions) == 0 {
		return nil
	}

	var reasons []string
	for _, sess := range sessions {
		if ctx.Err() != nil {
			break
		}
		showCtx, showCancel := context.WithTimeout(ctx, loginctlTimeout)
		propsOut, err := g.cmdRunner(
			showCtx,
			"loginctl", "show-session", sess.id,
			"-p", "State",
			"-p", "Remote",
			"-p", "Type",
			"-p", "Class",
			"-p", "IdleHint",
			"-p", "IdleSinceHint",
			"-p", "IdleSinceHintMonotonic",
			"-p", "User",
			"-p", "Name",
			"-p", "TTY",
		)
		showCancel()
		if err != nil {
			reasons = append(reasons, fmt.Sprintf("failed to inspect loginctl session %s: %v", sess.id, err))
			continue
		}

		props := parseKeyValueProps(string(propsOut))
		reason := g.evaluateSession(sess, props, opts)
		if reason != "" {
			reasons = append(reasons, reason)
		}
	}
	return reasons
}

func parseListSessions(out string) []loginctlSessionSummary {
	var sessions []loginctlSessionSummary
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		// Only rely on fields[0] (session ID) because column count varies across systemd versions.
		sessions = append(sessions, loginctlSessionSummary{id: fields[0]})
	}
	return sessions
}

func parseKeyValueProps(out string) map[string]string {
	props := make(map[string]string)
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		props[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return props
}

func (g *Guard) evaluateSession(sess loginctlSessionSummary, props map[string]string, opts Options) string {
	state := strings.ToLower(props["State"])
	remote := strings.ToLower(props["Remote"])
	sessType := strings.ToLower(props["Type"])
	class := strings.ToLower(props["Class"])
	if class == "" {
		class = strings.ToLower(sess.class)
	}

	// Ignore systemd --user manager or background/greeter sessions.
	if class != "" && class != "user" {
		return ""
	}

	tty := props["TTY"]
	if tty == "" || tty == "-" {
		tty = sess.tty
	}

	user := props["Name"]
	if user == "" {
		user = props["User"]
	}
	if user == "" {
		user = sess.user
	}

	// Check remote (SSH / Remote-SSH / mosh) session, even without an allocated TTY.
	if opts.CheckSSH && remote == "yes" {
		if state == "active" || state == "online" {
			switch {
			case user != "" && tty != "":
				return fmt.Sprintf("active SSH session: %s (%s)", user, tty)
			case user != "":
				return fmt.Sprintf("active SSH session: %s (session %s)", user, sess.id)
			default:
				return fmt.Sprintf("active SSH session: %s", sess.id)
			}
		}
		return ""
	}

	// Check local graphical/tty desktop session.
	if opts.CheckDesktopIdle && remote == "no" && state == "active" {
		if !isLocalInteractiveSession(sessType, tty) {
			return ""
		}

		idleHint := strings.ToLower(props["IdleHint"])
		if idleHint == "no" || idleHint == "" {
			return "desktop session active"
		}
		if idleHint == "yes" {
			idleDur, ok := g.computeSessionIdleDuration(props)
			if !ok {
				// Fail-safe: do not bypass idle_threshold when timestamp is missing/unparseable.
				return "desktop session idle timestamp unavailable"
			}
			if idleDur < opts.IdleThreshold {
				return fmt.Sprintf(
					"desktop session active (idle %s < %s)",
					formatDuration(idleDur),
					formatDuration(opts.IdleThreshold),
				)
			}
		}
	}

	return ""
}

func (g *Guard) computeSessionIdleDuration(props map[string]string) (time.Duration, bool) {
	// Prefer monotonic clock microseconds when available (immune to timezone/DST/NTP shifts).
	if rawMono := strings.TrimSpace(props["IdleSinceHintMonotonic"]); rawMono != "" && rawMono != "0" {
		if monoSince, err := strconv.ParseInt(rawMono, 10, 64); err == nil && monoSince > 0 && g.monotonicMicros != nil {
			if nowMono, ok := g.monotonicMicros(); ok && nowMono >= monoSince {
				return time.Duration(nowMono-monoSince) * time.Microsecond, true
			}
		}
	}

	idleSinceRaw := props["IdleSinceHintUSec"]
	if idleSinceRaw == "" || idleSinceRaw == "0" {
		idleSinceRaw = props["IdleSinceHint"]
	}
	if idleSince, ok := parseIdleSince(idleSinceRaw); ok {
		idleDur := g.now().Sub(idleSince)
		if idleDur < 0 {
			idleDur = 0
		}
		return idleDur, true
	}
	return 0, false
}

func isLocalInteractiveSession(sessType, tty string) bool {
	switch sessType {
	case "x11", "wayland", "mir", "tty":
		return true
	case "", "unspecified":
		return tty != ""
	default:
		return false
	}
}

func parseIdleSince(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "0" || strings.EqualFold(raw, "n/a") {
		return time.Time{}, false
	}
	if usec, err := strconv.ParseInt(raw, 10, 64); err == nil {
		// Require a plausible Unix epoch microsecond timestamp (> year 2001) so
		// monotonic uptime values can never be misinterpreted as 1970 wall clock.
		if usec < 1_000_000_000_000_000 {
			return time.Time{}, false
		}
		return time.UnixMicro(usec), true
	}
	// Try explicit offset formats first.
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"Mon 2006-01-02 15:04:05 -0700",
		"2006-01-02 15:04:05 -0700",
	} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t, true
		}
	}
	// For systemd local-time abbreviations ("Mon 2006-01-02 15:04:05 PST"),
	// parse in time.Local so Go does not fall back to UTC on ambiguous zone names.
	for _, layout := range []string{
		"Mon 2006-01-02 15:04:05 MST",
		"2006-01-02 15:04:05 MST",
		"Mon 2006-01-02 15:04:05",
		"2006-01-02 15:04:05",
	} {
		if t, err := time.ParseInLocation(layout, raw, time.Local); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func defaultMonotonicMicros() (int64, bool) {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return 0, false
	}
	return ts.Sec*1_000_000 + ts.Nsec/1_000, true
}

func isCommandNotFound(err error) bool {
	if err == nil {
		return false
	}
	if strings.Contains(err.Error(), exec.ErrNotFound.Error()) {
		return true
	}
	var execErr *exec.Error
	if ok := func() bool {
		if e, ok := err.(*exec.Error); ok {
			execErr = e
			return true
		}
		return false
	}(); ok && execErr.Err == exec.ErrNotFound {
		return true
	}
	return false
}

func (g *Guard) runPreShutdownHook(ctx context.Context, cmd string) (string, bool) {
	hookCtx, cancel := context.WithTimeout(ctx, preShutdownTimeout)
	defer cancel()

	out, err := g.cmdRunner(hookCtx, "sh", "-c", cmd)
	if err == nil {
		return "", false
	}
	trimmed := strings.TrimSpace(string(out))
	if trimmed != "" {
		return fmt.Sprintf("pre-shutdown hook rejected: %s", trimmed), true
	}
	return fmt.Sprintf("pre-shutdown hook rejected: %v", err), true
}

func formatActiveTasksReason(tasks []string) string {
	const maxListed = 5
	noun := "tasks"
	if len(tasks) == 1 {
		noun = "task"
	}
	if len(tasks) <= maxListed {
		return fmt.Sprintf("%d active %s: %s", len(tasks), noun, strings.Join(tasks, ", "))
	}
	shown := strings.Join(tasks[:maxListed], ", ")
	return fmt.Sprintf("%d active %s: %s (+%d more)", len(tasks), noun, shown, len(tasks)-maxListed)
}

func formatDuration(d time.Duration) string {
	d = d.Round(time.Second)
	if d >= time.Minute && d%time.Minute == 0 {
		return fmt.Sprintf("%dm", int(d/time.Minute))
	}
	if d >= time.Hour && d%time.Hour == 0 {
		return fmt.Sprintf("%dh", int(d/time.Hour))
	}
	return d.String()
}

func sourceDisplay(source string) string {
	s := strings.TrimSpace(source)
	if s == "" {
		return "unknown"
	}
	return s
}

func defaultCmdRunner(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	return cmd.CombinedOutput()
}

// CheckPoweroffPermission verifies that systemctl and loginctl are available and
// responsive for `deardev doctor`.
func CheckPoweroffPermission(ctx context.Context) (string, error) {
	return checkPoweroffPermissionWith(ctx, exec.LookPath, defaultCmdRunner)
}

func checkPoweroffPermissionWith(
	ctx context.Context,
	lookPath func(string) (string, error),
	runner cmdRunnerFunc,
) (string, error) {
	systemctlPath, err := lookPath("systemctl")
	if err != nil {
		return "", fmt.Errorf("systemctl not found in PATH: %w", err)
	}

	loginctlPath, err := lookPath("loginctl")
	if err != nil {
		return fmt.Sprintf("systemctl at %s", systemctlPath), fmt.Errorf("loginctl not found in PATH: %w", err)
	}

	checkCtx, cancel := context.WithTimeout(ctx, doctorCmdTimeout)
	defer cancel()
	out, err := runner(checkCtx, loginctlPath, "list-sessions", "--no-legend")
	if err != nil {
		trimmed := strings.TrimSpace(string(out))
		if trimmed != "" {
			return fmt.Sprintf("systemctl at %s", systemctlPath), fmt.Errorf("loginctl check failed: %w (%s)", err, trimmed)
		}
		return fmt.Sprintf("systemctl at %s", systemctlPath), fmt.Errorf("loginctl check failed: %w", err)
	}

	sessions := parseListSessions(string(out))
	return fmt.Sprintf("systemctl at %s; loginctl ok (%d sessions)", systemctlPath, len(sessions)), nil
}
