package power

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type notificationMsg struct {
	plain string
	html  string
}

type recordedCmd struct {
	name string
	args []string
}

type testRecorder struct {
	mu            sync.Mutex
	notifications []notificationMsg
	cmds          []recordedCmd
	desktopNotes  []string
	poweroffCh    chan recordedCmd
	notifyCh      chan notificationMsg
}

func newTestRecorder() *testRecorder {
	return &testRecorder{
		poweroffCh: make(chan recordedCmd, 4),
		notifyCh:   make(chan notificationMsg, 16),
	}
}

func (r *testRecorder) notifier() NotifierFunc {
	return func(_ context.Context, plain, htmlMsg string) {
		msg := notificationMsg{plain: plain, html: htmlMsg}
		r.mu.Lock()
		r.notifications = append(r.notifications, msg)
		r.mu.Unlock()
		select {
		case r.notifyCh <- msg:
		default:
		}
	}
}

func (r *testRecorder) desktopNotify() func(context.Context, string, string) {
	return func(_ context.Context, summary, body string) {
		r.mu.Lock()
		r.desktopNotes = append(r.desktopNotes, summary+": "+body)
		r.mu.Unlock()
	}
}

func (r *testRecorder) recordCmd(name string, args ...string) {
	c := recordedCmd{name: name, args: append([]string(nil), args...)}
	r.mu.Lock()
	r.cmds = append(r.cmds, c)
	r.mu.Unlock()
	if name == "sh" && len(args) >= 2 && args[0] == "-c" && strings.Contains(args[1], "poweroff") {
		select {
		case r.poweroffCh <- c:
		default:
		}
	}
}

func (r *testRecorder) allNotifications() []notificationMsg {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]notificationMsg, len(r.notifications))
	copy(out, r.notifications)
	return out
}

func (r *testRecorder) poweroffCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, c := range r.cmds {
		if c.name == "sh" && len(c.args) >= 2 && c.args[0] == "-c" && strings.Contains(c.args[1], "poweroff") {
			n++
		}
	}
	return n
}

func (r *testRecorder) desktopCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.desktopNotes)
}

func newTestGuard(opts Options, activeTasks ActiveTasksFunc, rec *testRecorder) *Guard {
	g := NewGuard(opts, activeTasks, rec.notifier())
	g.procReader = func(context.Context) ([]procEntry, error) { return nil, nil }
	g.cmdRunner = func(_ context.Context, name string, args ...string) ([]byte, error) {
		rec.recordCmd(name, args...)
		return nil, nil
	}
	g.notifyDesktopFn = rec.desktopNotify()
	return g
}

func writeFakeProcEntry(t *testing.T, root string, pid, ppid int, comm string) {
	t.Helper()
	dir := filepath.Join(root, fmt.Sprintf("%d", pid))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "comm"), []byte(comm+"\n"), 0o644); err != nil {
		t.Fatalf("write comm: %v", err)
	}
	stat := fmt.Sprintf("%d (%s) S %d %d %d 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 100 0 0", pid, comm, ppid, pid, pid)
	if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(stat+"\n"), 0o644); err != nil {
		t.Fatalf("write stat: %v", err)
	}
}

func TestNewGuardDefaults(t *testing.T) {
	watch := []string{"nvim"}
	g := NewGuard(Options{WatchProcesses: watch}, nil, nil)
	watch[0] = "mutated"

	if g.opts.GracePeriod != 60*time.Second {
		t.Fatalf("GracePeriod = %v, want 60s", g.opts.GracePeriod)
	}
	if g.opts.IdleThreshold != 10*time.Minute {
		t.Fatalf("IdleThreshold = %v, want 10m", g.opts.IdleThreshold)
	}
	if g.opts.PoweroffCmd != "systemctl poweroff" {
		t.Fatalf("PoweroffCmd = %q, want %q", g.opts.PoweroffCmd, "systemctl poweroff")
	}
	if g.opts.WatchProcesses[0] != "nvim" {
		t.Fatalf("WatchProcesses was not copied: %v", g.opts.WatchProcesses)
	}
}

func TestCheckActivity_BusyTasksAndExclude(t *testing.T) {
	rec := newTestRecorder()
	tasksFn := func(_ context.Context, excludeTaskID string) ([]string, error) {
		all := []string{"repo-42", "repo-43"}
		var out []string
		for _, id := range all {
			if id != excludeTaskID {
				out = append(out, id)
			}
		}
		return out, nil
	}

	g := newTestGuard(Options{Enabled: true}, tasksFn, rec)

	rep := g.CheckActivity(context.Background(), "", 0)
	if rep.Idle {
		t.Fatalf("expected busy when tasks exist, got idle")
	}
	if len(rep.Reasons) != 1 || rep.Reasons[0] != "2 active tasks: repo-42, repo-43" {
		t.Fatalf("unexpected reasons: %v", rep.Reasons)
	}

	rep = g.CheckActivity(context.Background(), "repo-42", 0)
	if rep.Idle {
		t.Fatalf("expected busy with 1 remaining task")
	}
	if len(rep.Reasons) != 1 || rep.Reasons[0] != "1 active task: repo-43" {
		t.Fatalf("unexpected reasons: %v", rep.Reasons)
	}

	// Only repo-42 active, excluded by --from-task -> idle.
	gOnlyOne := newTestGuard(Options{Enabled: true}, func(_ context.Context, exclude string) ([]string, error) {
		if exclude == "repo-42" {
			return nil, nil
		}
		return []string{"repo-42"}, nil
	}, rec)
	rep = gOnlyOne.CheckActivity(context.Background(), "repo-42", 0)
	if !rep.Idle || len(rep.Reasons) != 0 {
		t.Fatalf("expected idle when sole task excluded, got %+v", rep)
	}

	// Error from activeTasks callback must fail-safe as busy.
	gErr := newTestGuard(Options{Enabled: true}, func(context.Context, string) ([]string, error) {
		return nil, errors.New("db locked")
	}, rec)
	rep = gErr.CheckActivity(context.Background(), "", 0)
	if rep.Idle || len(rep.Reasons) == 0 {
		t.Fatalf("expected busy on activeTasks error, got %+v", rep)
	}
}

func TestCheckActivity_ProcWatchlistAndTreeExclusion(t *testing.T) {
	procRoot := t.TempDir()
	// Process tree:
	//   1 (systemd)
	//   ├── 100 (bash)           <- ancestor of callerPID (102)
	//   │   └── 101 (claude)     <- ancestor of callerPID (102)
	//   │       └── 102 (deardev) <- callerPID
	//   │           └── 103 (nvim) <- descendant of callerPID
	//   ├── 200 (deardevd)       <- selfPID
	//   │   └── 201 (nvim)       <- descendant of selfPID
	//   ├── 300 (nvim)           <- UNRELATED watched process -> MUST flag!
	//   └── 301 (Web (Content))  <- watched process with spaces/parens in comm -> MUST flag!
	//   plus non-numeric dir "sys" which must be ignored.
	writeFakeProcEntry(t, procRoot, 1, 0, "systemd")
	writeFakeProcEntry(t, procRoot, 100, 1, "bash")
	writeFakeProcEntry(t, procRoot, 101, 100, "claude")
	writeFakeProcEntry(t, procRoot, 102, 101, "deardev")
	writeFakeProcEntry(t, procRoot, 103, 102, "nvim")
	writeFakeProcEntry(t, procRoot, 200, 1, "deardevd")
	writeFakeProcEntry(t, procRoot, 201, 200, "nvim")
	writeFakeProcEntry(t, procRoot, 300, 1, "nvim")
	writeFakeProcEntry(t, procRoot, 301, 1, "Web (Content)")
	if err := os.MkdirAll(filepath.Join(procRoot, "sys"), 0o755); err != nil {
		t.Fatal(err)
	}

	rec := newTestRecorder()
	g := newTestGuard(Options{
		Enabled:        true,
		WatchProcesses: []string{"bash", "claude", "/usr/bin/nvim", "Web (Content)"},
	}, nil, rec)
	g.selfPID = 200
	g.procReader = func(ctx context.Context) ([]procEntry, error) {
		return readProcFS(ctx, procRoot)
	}

	rep := g.CheckActivity(context.Background(), "", 102)
	if rep.Idle {
		t.Fatalf("expected busy due to unrelated watched processes")
	}
	if len(rep.Reasons) != 2 {
		t.Fatalf("expected 2 watched reasons, got %d: %v", len(rep.Reasons), rep.Reasons)
	}
	if rep.Reasons[0] != "watched process running: nvim (pid 300)" {
		t.Fatalf("reason[0] = %q", rep.Reasons[0])
	}
	if rep.Reasons[1] != "watched process running: Web (Content) (pid 301)" {
		t.Fatalf("reason[1] = %q", rep.Reasons[1])
	}
}

func TestCheckActivity_LoginctlSSHAndDesktopIdle(t *testing.T) {
	now := time.Date(2026, 12, 8, 1, 30, 0, 0, time.UTC)

	tests := []struct {
		name           string
		opts           Options
		listOut        string
		listErr        error
		showByID       map[string]string
		wantIdle       bool
		wantSubstrings []string
	}{
		{
			name:    "active SSH session",
			opts:    Options{Enabled: true, CheckSSH: true},
			listOut: "5 1000 cc - 2001 user pts/0 no -\n",
			showByID: map[string]string{
				"5": "User=1000\nName=cc\nTTY=pts/0\nRemote=yes\nType=tty\nClass=user\nState=active\nIdleHint=no\n",
			},
			wantIdle:       false,
			wantSubstrings: []string{"active SSH session: cc (pts/0)"},
		},
		{
			name:    "online SSH session with pts",
			opts:    Options{Enabled: true, CheckSSH: true},
			listOut: "6 1000 cc - 2002 user pts/2 no -\n",
			showByID: map[string]string{
				"6": "User=cc\nTTY=pts/2\nRemote=yes\nState=online\n",
			},
			wantIdle:       false,
			wantSubstrings: []string{"active SSH session: cc (pts/2)"},
		},
		{
			name:    "desktop active IdleHint=no and manager session ignored",
			opts:    Options{Enabled: true, CheckDesktopIdle: true, IdleThreshold: 10 * time.Minute},
			listOut: "1 1000 cc seat0 1776 user tty1 no -\n2 1000 cc - 1811 manager - no -\n",
			showByID: map[string]string{
				"1": "User=1000\nName=cc\nTTY=tty1\nRemote=no\nType=wayland\nClass=user\nState=active\nIdleHint=no\nIdleSinceHint=0\n",
				"2": "User=1000\nName=cc\nTTY=\nRemote=no\nType=unspecified\nClass=manager\nState=active\nIdleHint=no\nIdleSinceHint=0\n",
			},
			wantIdle:       false,
			wantSubstrings: []string{"desktop session active"},
		},
		{
			name:    "desktop idle below threshold",
			opts:    Options{Enabled: true, CheckDesktopIdle: true, IdleThreshold: 10 * time.Minute},
			listOut: "1 1000 cc seat0 1776 user tty1 yes -\n",
			showByID: map[string]string{
				"1": fmt.Sprintf(
					"Name=cc\nTTY=tty1\nRemote=no\nType=x11\nClass=user\nState=active\nIdleHint=yes\nIdleSinceHintUSec=%d\n",
					now.Add(-2*time.Minute).UnixMicro(),
				),
			},
			wantIdle:       false,
			wantSubstrings: []string{"desktop session active (idle 2m < 10m)"},
		},
		{
			name:    "desktop idle above threshold and manager ignored",
			opts:    Options{Enabled: true, CheckDesktopIdle: true, IdleThreshold: 10 * time.Minute},
			listOut: "1 1000 cc seat0 1776 user tty1 yes -\n2 1000 cc - 1811 manager - no -\n",
			showByID: map[string]string{
				"1": fmt.Sprintf(
					"Name=cc\nTTY=tty1\nRemote=no\nType=wayland\nClass=user\nState=active\nIdleHint=yes\nIdleSinceHintUSec=%d\n",
					now.Add(-15*time.Minute).UnixMicro(),
				),
				"2": "Name=cc\nRemote=no\nType=unspecified\nClass=manager\nState=active\nIdleHint=no\n",
			},
			wantIdle: true,
		},
		{
			name:           "loginctl unavailable blocks shutdown",
			opts:           Options{Enabled: true, CheckSSH: true, CheckDesktopIdle: true},
			listErr:        exec.ErrNotFound,
			wantSubstrings: []string{"loginctl is unavailable"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := newTestRecorder()
			g := newTestGuard(tc.opts, nil, rec)
			g.now = func() time.Time { return now }
			g.cmdRunner = func(_ context.Context, name string, args ...string) ([]byte, error) {
				rec.recordCmd(name, args...)
				if name == "loginctl" && len(args) > 0 && args[0] == "list-sessions" {
					if tc.listErr != nil {
						return nil, tc.listErr
					}
					return []byte(tc.listOut), nil
				}
				if name == "loginctl" && len(args) > 1 && args[0] == "show-session" {
					out, ok := tc.showByID[args[1]]
					if !ok {
						return nil, errors.New("unknown session")
					}
					return []byte(out), nil
				}
				return nil, fmt.Errorf("unexpected cmd: %s %v", name, args)
			}

			rep := g.CheckActivity(context.Background(), "", 0)
			if rep.Idle != tc.wantIdle {
				t.Fatalf("Idle = %v, want %v (reasons: %v)", rep.Idle, tc.wantIdle, rep.Reasons)
			}
			for _, sub := range tc.wantSubstrings {
				found := false
				for _, r := range rep.Reasons {
					if strings.Contains(r, sub) {
						found = true
						break
					}
				}
				if !found {
					t.Fatalf("expected reason containing %q, got %v", sub, rep.Reasons)
				}
			}
			if tc.wantIdle && len(rep.Reasons) != 0 {
				t.Fatalf("expected no reasons when idle, got %v", rep.Reasons)
			}
		})
	}
}

func TestCheckActivity_PreShutdownHook(t *testing.T) {
	rec := newTestRecorder()
	g := newTestGuard(Options{
		Enabled:             true,
		PreShutdownCheckCmd: "check-backups",
	}, nil, rec)

	g.cmdRunner = func(_ context.Context, name string, args ...string) ([]byte, error) {
		rec.recordCmd(name, args...)
		if name == "sh" && len(args) >= 2 && args[1] == "check-backups" {
			return []byte("  borg backup active  \n"), errors.New("exit status 1")
		}
		return nil, nil
	}

	rep := g.CheckActivity(context.Background(), "", 0)
	if rep.Idle {
		t.Fatalf("expected busy when pre-shutdown hook fails")
	}
	if len(rep.Reasons) != 1 || rep.Reasons[0] != "pre-shutdown hook rejected: borg backup active" {
		t.Fatalf("unexpected reasons: %v", rep.Reasons)
	}
}

func TestHandle_DisabledAndAgentPolicy(t *testing.T) {
	rec := newTestRecorder()
	gDisabled := newTestGuard(Options{Enabled: false}, nil, rec)

	res := gDisabled.Handle(context.Background(), Request{Source: "cli"})
	if res.Accepted {
		t.Fatalf("expected disabled guard to reject immediate shutdown")
	}
	dry := gDisabled.Handle(context.Background(), Request{DryRun: true})
	if !dry.Accepted {
		t.Fatalf("expected dry-run to still be accepted")
	}

	gNoAgent := newTestGuard(Options{Enabled: true, AllowAgentShutdown: false}, nil, rec)
	res = gNoAgent.Handle(context.Background(), Request{Source: "agent"})
	if res.Accepted {
		t.Fatalf("expected agent shutdown to be rejected when AllowAgentShutdown=false")
	}
}

func TestHandle_DryRunDoesNotMutateState(t *testing.T) {
	rec := newTestRecorder()
	g := newTestGuard(Options{
		Enabled:     true,
		GracePeriod: 20 * time.Millisecond,
	}, func(context.Context, string) ([]string, error) {
		return []string{"task-1"}, nil
	}, rec)

	res := g.Handle(context.Background(), Request{DryRun: true})
	if !res.Accepted || !res.Busy || len(res.Reasons) != 1 {
		t.Fatalf("unexpected dry-run result: %+v", res)
	}
	snap := g.State()
	if snap.WhenIdleArmed || snap.CountdownActive {
		t.Fatalf("dry-run mutated guard state: %+v", snap)
	}
	if rec.poweroffCount() != 0 {
		t.Fatalf("dry-run executed poweroff")
	}
}

func TestHandle_GraceCountdownAndPoweroff(t *testing.T) {
	rec := newTestRecorder()
	g := newTestGuard(Options{
		Enabled:       true,
		GracePeriod:   40 * time.Millisecond,
		PoweroffCmd:   "custom-poweroff --now",
		NotifyDesktop: true,
	}, nil, rec)
	// Re-wire poweroffCh trigger for custom command.
	g.cmdRunner = func(_ context.Context, name string, args ...string) ([]byte, error) {
		c := recordedCmd{name: name, args: append([]string(nil), args...)}
		rec.mu.Lock()
		rec.cmds = append(rec.cmds, c)
		rec.mu.Unlock()
		if name == "sh" && len(args) >= 2 && args[1] == "custom-poweroff --now" {
			rec.poweroffCh <- c
		}
		return nil, nil
	}

	res := g.Handle(context.Background(), Request{Source: "matrix"})
	if !res.Accepted || res.Busy {
		t.Fatalf("unexpected handle result: %+v", res)
	}

	snap := g.State()
	if !snap.CountdownActive || snap.CountdownSource != "matrix" || snap.CountdownRemaining <= 0 {
		t.Fatalf("unexpected state during countdown: %+v", snap)
	}

	select {
	case cmd := <-rec.poweroffCh:
		if cmd.name != "sh" || len(cmd.args) != 2 || cmd.args[0] != "-c" || cmd.args[1] != "custom-poweroff --now" {
			t.Fatalf("unexpected poweroff cmd: %+v", cmd)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for poweroff command execution")
	}

	// State should be cleared after poweroff executes.
	snapAfter := g.State()
	if snapAfter.CountdownActive {
		t.Fatalf("expected CountdownActive=false after execution, got %+v", snapAfter)
	}

	notes := rec.allNotifications()
	if len(notes) == 0 || !strings.Contains(notes[0].plain, "will power off") {
		t.Fatalf("expected initial countdown notification, got %+v", notes)
	}
	if rec.desktopCount() != 1 {
		t.Fatalf("expected 1 desktop notification, got %d", rec.desktopCount())
	}
}

func TestHandle_GraceCountdownCancel(t *testing.T) {
	rec := newTestRecorder()
	g := newTestGuard(Options{
		Enabled:     true,
		GracePeriod: 500 * time.Millisecond,
	}, nil, rec)

	res := g.Handle(context.Background(), Request{Source: "cli"})
	if !res.Accepted {
		t.Fatalf("expected countdown start, got %+v", res)
	}

	// Wait for the initial countdown broadcast before cancelling.
	select {
	case <-rec.notifyCh:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for countdown broadcast")
	}

	cancelRes := g.Handle(context.Background(), Request{Cancel: true, Source: "matrix"})
	if !cancelRes.Accepted {
		t.Fatalf("expected cancel accepted, got %+v", cancelRes)
	}

	snap := g.State()
	if snap.CountdownActive || snap.WhenIdleArmed {
		t.Fatalf("expected cleared state after cancel, got %+v", snap)
	}

	// Give ample time past GracePeriod to confirm poweroff never runs.
	time.Sleep(80 * time.Millisecond)
	if rec.poweroffCount() != 0 {
		t.Fatalf("poweroff ran despite cancellation")
	}

	notes := rec.allNotifications()
	if len(notes) < 2 || !strings.Contains(notes[len(notes)-1].plain, "cancelled") {
		t.Fatalf("expected cancel notification, got %+v", notes)
	}
}

func TestHandle_GraceCountdownReCheckAbort(t *testing.T) {
	rec := newTestRecorder()
	var mu sync.Mutex
	busy := false

	g := newTestGuard(Options{
		Enabled:     true,
		GracePeriod: 60 * time.Millisecond,
	}, func(context.Context, string) ([]string, error) {
		mu.Lock()
		defer mu.Unlock()
		if busy {
			return []string{"late-task-99"}, nil
		}
		return nil, nil
	}, rec)

	res := g.Handle(context.Background(), Request{Source: "cli"})
	if !res.Accepted {
		t.Fatalf("expected countdown start, got %+v", res)
	}

	// Wait for countdown broadcast, then simulate new activity before timer expires.
	select {
	case <-rec.notifyCh:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for countdown broadcast")
	}

	mu.Lock()
	busy = true
	mu.Unlock()

	// Wait for abort notification.
	var aborted bool
	deadline := time.After(2 * time.Second)
	for !aborted {
		select {
		case msg := <-rec.notifyCh:
			if strings.Contains(msg.plain, "aborted") && strings.Contains(msg.plain, "late-task-99") {
				aborted = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for re-check abort notification; got %+v", rec.allNotifications())
		}
	}

	if rec.poweroffCount() != 0 {
		t.Fatalf("poweroff ran despite re-check detecting activity")
	}
	if g.State().CountdownActive {
		t.Fatalf("expected CountdownActive=false after abort")
	}
}

func TestHandle_ForceBypassesChecks(t *testing.T) {
	rec := newTestRecorder()
	g := newTestGuard(Options{
		Enabled:     true,
		GracePeriod: 20 * time.Millisecond,
	}, func(context.Context, string) ([]string, error) {
		return []string{"busy-task"}, nil
	}, rec)

	res := g.Handle(context.Background(), Request{Force: true, Source: "cli"})
	if !res.Accepted {
		t.Fatalf("expected forced shutdown accepted, got %+v", res)
	}

	select {
	case <-rec.poweroffCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for forced poweroff")
	}
}

func TestHandle_WhenIdleArmingTickAndReArm(t *testing.T) {
	rec := newTestRecorder()
	var mu sync.Mutex
	tasks := []string{"task-1"}

	g := newTestGuard(Options{
		Enabled:     true,
		GracePeriod: 35 * time.Millisecond,
	}, func(context.Context, string) ([]string, error) {
		mu.Lock()
		defer mu.Unlock()
		out := make([]string, len(tasks))
		copy(out, tasks)
		return out, nil
	}, rec)

	// 1. Arm when busy -> armed, no countdown.
	res := g.Handle(context.Background(), Request{WhenIdle: true, Source: "matrix"})
	if !res.Accepted || !res.ArmedWhenIdle || !res.Busy {
		t.Fatalf("unexpected when-idle result while busy: %+v", res)
	}
	if g.State().CountdownActive || !g.State().WhenIdleArmed {
		t.Fatalf("unexpected state after arming: %+v", g.State())
	}

	// 2. Tick while still busy -> stays armed, no countdown.
	g.TickWhenIdle(context.Background())
	if g.State().CountdownActive {
		t.Fatalf("countdown started while still busy")
	}

	// 3. Task finishes -> TickWhenIdle starts countdown.
	mu.Lock()
	tasks = nil
	mu.Unlock()
	g.TickWhenIdle(context.Background())
	if !g.State().CountdownActive {
		t.Fatalf("expected countdown to start once idle")
	}

	// 4. Simulate activity resuming during grace period -> countdown aborts,
	//    but WhenIdleArmed stays true so a subsequent idle tick re-triggers!
	select {
	case <-rec.notifyCh:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for countdown notification")
	}
	mu.Lock()
	tasks = []string{"task-2"}
	mu.Unlock()

	deadline := time.After(2 * time.Second)
	for {
		snap := g.State()
		if !snap.CountdownActive {
			if !snap.WhenIdleArmed {
				t.Fatalf("expected WhenIdleArmed to remain true after abort")
			}
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for countdown abort")
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	if rec.poweroffCount() != 0 {
		t.Fatalf("poweroff should not have executed on abort")
	}

	// 5. Task-2 finishes -> TickWhenIdle triggers countdown and completes poweroff!
	mu.Lock()
	tasks = nil
	mu.Unlock()
	g.TickWhenIdle(context.Background())

	select {
	case <-rec.poweroffCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for poweroff after re-armed when-idle tick")
	}

	if snap := g.State(); snap.WhenIdleArmed || snap.CountdownActive {
		t.Fatalf("expected clean state after poweroff, got %+v", snap)
	}
}

func TestHandle_WhenIdleCancelDisarms(t *testing.T) {
	rec := newTestRecorder()
	g := newTestGuard(Options{
		Enabled:     true,
		GracePeriod: 50 * time.Millisecond,
	}, func(context.Context, string) ([]string, error) {
		return []string{"task-1"}, nil
	}, rec)

	res := g.Handle(context.Background(), Request{WhenIdle: true, Source: "cli"})
	if !res.ArmedWhenIdle {
		t.Fatalf("expected ArmedWhenIdle=true")
	}

	cancelRes := g.Handle(context.Background(), Request{Cancel: true, Source: "cli"})
	if !cancelRes.Accepted {
		t.Fatalf("expected cancel accepted")
	}
	if snap := g.State(); snap.WhenIdleArmed || snap.CountdownActive {
		t.Fatalf("expected disarmed state after cancel, got %+v", snap)
	}
}

func TestCheckPoweroffPermission(t *testing.T) {
	ctx := context.Background()

	// Success case.
	msg, err := checkPoweroffPermissionWith(
		ctx,
		func(bin string) (string, error) { return "/usr/bin/" + bin, nil },
		func(_ context.Context, name string, args ...string) ([]byte, error) {
			if name != "/usr/bin/loginctl" {
				t.Fatalf("unexpected binary: %s", name)
			}
			return []byte("1 1000 cc seat0 1776 user tty1 no -\n"), nil
		},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg, "systemctl at /usr/bin/systemctl") || !strings.Contains(msg, "1 sessions") {
		t.Fatalf("unexpected message: %q", msg)
	}

	// Missing systemctl.
	_, err = checkPoweroffPermissionWith(
		ctx,
		func(bin string) (string, error) {
			if bin == "systemctl" {
				return "", exec.ErrNotFound
			}
			return "/usr/bin/" + bin, nil
		},
		func(context.Context, string, ...string) ([]byte, error) { return nil, nil },
	)
	if err == nil || !strings.Contains(err.Error(), "systemctl") {
		t.Fatalf("expected systemctl error, got %v", err)
	}

	// Failing loginctl.
	msg, err = checkPoweroffPermissionWith(
		ctx,
		func(bin string) (string, error) { return "/usr/bin/" + bin, nil },
		func(context.Context, string, ...string) ([]byte, error) {
			return []byte("Failed to connect to bus"), errors.New("exit status 1")
		},
	)
	if err == nil || !strings.Contains(err.Error(), "loginctl") {
		t.Fatalf("expected loginctl error, got %v", err)
	}
	if !strings.Contains(msg, "systemctl at /usr/bin/systemctl") {
		t.Fatalf("expected partial systemctl info, got %q", msg)
	}
}

func TestUpdateOptionsConcurrent(t *testing.T) {
	g := newTestGuard(Options{Enabled: true, GracePeriod: time.Hour}, nil, &testRecorder{})
	defer g.Close()
	ctx := context.Background()
	if result := g.Handle(ctx, Request{Force: true}); !result.Accepted {
		t.Fatalf("initial countdown = %+v", result)
	}
	g.UpdateOptions(Options{Enabled: false})
	if state := g.State(); state.CountdownActive || state.WhenIdleArmed {
		t.Fatalf("disabled guard still armed: %+v", state)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 100 {
			watch := []string{"example"}
			g.UpdateOptions(Options{Enabled: i%2 == 0, WatchProcesses: watch, GracePeriod: time.Hour})
			watch[0] = "modified after update"
		}
	})
	wg.Go(func() {
		for range 100 {
			g.CheckActivity(ctx, "", 0)
			g.TickWhenIdle(ctx)
			g.State()
		}
	})
	wg.Wait()
	if got := g.options().WatchProcesses[0]; got != "example" {
		t.Fatalf("guard retained caller-owned process list: %s", got)
	}
}

func TestAuthorizedAgentShutdownRespectsCancellationGeneration(t *testing.T) {
	ctx := context.Background()
	g := newTestGuard(Options{Enabled: true}, func(context.Context, string) ([]string, error) {
		return []string{"busy task"}, nil
	}, newTestRecorder())
	t.Cleanup(g.Close)
	gen := g.CancelGen()
	req := Request{WhenIdle: true, FromTask: "task", Source: "agent:task", ExpectedCancelGen: &gen}
	if res := g.Handle(ctx, req); res.Accepted {
		t.Fatalf("unauthorized agent accepted: %+v", res)
	}
	req.AuthorizedAgent = true
	if res := g.Handle(ctx, req); !res.ArmedWhenIdle {
		t.Fatalf("authorized agent denied: %+v", res)
	}
	g.Handle(ctx, Request{Cancel: true})
	if got := g.CancelGen(); got != gen+1 {
		t.Fatalf("cancel generation = %d, want %d", got, gen+1)
	}
	if res := g.Handle(ctx, req); res.Accepted || g.State().WhenIdleArmed {
		t.Fatalf("stale intent rearmed shutdown: %+v", res)
	}
}

func TestCountdownDoesNotWaitForNotifier(t *testing.T) {
	notified, release := make(chan struct{}), make(chan struct{})
	rec := newTestRecorder()
	g := newTestGuard(Options{Enabled: true, GracePeriod: 20 * time.Millisecond}, nil, rec)
	g.notifier = func(ctx context.Context, plain, html string) {
		if strings.Contains(plain, "will power off") {
			close(notified)
			<-release
		}
	}
	defer g.Close()
	defer close(release)
	if res := g.Handle(context.Background(), Request{Force: true}); !res.Accepted {
		t.Fatalf("request = %+v", res)
	}
	select {
	case <-notified:
	case <-time.After(time.Second):
		t.Fatal("countdown notification did not start")
	}
	deadline := time.Now().Add(time.Second)
	for rec.poweroffCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if rec.poweroffCount() != 1 {
		t.Fatal("slow notifier delayed poweroff")
	}
}

func TestCountdownAbortsForWorkDuringPreShutdownHook(t *testing.T) {
	rec := newTestRecorder()
	checking := make(chan struct{})
	release := make(chan struct{})
	g := newTestGuard(Options{Enabled: true, GracePeriod: time.Millisecond, PreShutdownCheckCmd: "check"}, nil, rec)
	defer g.Close()
	var mu sync.Mutex
	var busy bool
	g.activeTasks = func(context.Context, string) ([]string, error) {
		mu.Lock()
		defer mu.Unlock()
		if busy {
			return []string{"hook-task"}, nil
		}
		return nil, nil
	}
	calls := 0
	g.cmdRunner = func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if args[1] == "check" {
			calls++
			if calls == 2 {
				close(checking)
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
		} else {
			rec.recordCmd(name, args...)
		}
		return nil, nil
	}
	if res := g.Handle(t.Context(), Request{Source: "test"}); !res.Accepted {
		t.Fatalf("countdown failed: %+v", res)
	}
	select {
	case <-checking:
	case <-time.After(2 * time.Second):
		t.Fatal("final hook did not start")
	}
	mu.Lock()
	busy = true
	mu.Unlock()
	close(release)
	deadline := time.After(2 * time.Second)
	for {
		select {
		case <-rec.poweroffCh:
			t.Fatal("poweroff ran after work arrived during the final hook")
		case msg := <-rec.notifyCh:
			if strings.Contains(msg.plain, "aborted") && strings.Contains(msg.plain, "hook-task") {
				return
			}
		case <-deadline:
			t.Fatal("countdown did not report the activity")
		}
	}
}
