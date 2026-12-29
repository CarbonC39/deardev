package power

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestVerifiedSingleProcessExclusion(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	writeFakeProcEntry(t, root, 10, 1, "codex")
	if err := os.WriteFile(filepath.Join(root, "10", "status"), []byte("Name:\tcodex\nUid:\t1000\t2000\t2000\t2000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	agent := VerifiedProcess{PID: 10, StartTime: 100, UID: 1000, Comm: "codex"}
	g := newTestGuard(Options{WatchProcesses: []string{"codex", "nvim", "pi"}}, nil, newTestRecorder())
	g.selfPID = 200
	g.procReader = func(ctx context.Context) ([]procEntry, error) { return readProcFS(ctx, root) }
	g.SetSingleExcludedProcs(func(context.Context) ([]VerifiedProcess, error) {
		return []VerifiedProcess{agent}, nil
	})
	for _, tc := range []struct {
		name string
		p    VerifiedProcess
		idle bool
	}{
		{"exact match", agent, true},
		{"optional comm", VerifiedProcess{PID: 10, StartTime: 100, UID: 1000}, true},
		{"reused PID", VerifiedProcess{PID: 10, StartTime: 101, UID: 1000}, false},
		{"unknown starttime", VerifiedProcess{PID: 10, UID: 1000}, false},
		{"effective UID", VerifiedProcess{PID: 10, StartTime: 100, UID: 2000}, false},
		{"unknown UID", VerifiedProcess{PID: 10, StartTime: 100, UID: -1}, false},
		{"changed comm", VerifiedProcess{PID: 10, StartTime: 100, UID: 1000, Comm: "pi"}, false},
		{"different PID", VerifiedProcess{PID: 11, StartTime: 100, UID: 1000}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agent = tc.p
			if got := g.CheckActivity(ctx, "", 0); got.Idle != tc.idle {
				t.Fatalf("idle = %v, want %v (%v)", got.Idle, tc.idle, got.Reasons)
			}
		})
	}

	agent = VerifiedProcess{PID: 10, StartTime: 100, UID: 1000, Comm: "codex"}
	writeFakeProcEntry(t, root, 1, 0, "nvim")
	writeFakeProcEntry(t, root, 11, 10, "pi")
	want := []string{"watched process running: nvim (pid 1)", "watched process running: pi (pid 11)"}
	if got := g.CheckActivity(ctx, "", 0); got.Idle || !slices.Equal(got.Reasons, want) {
		t.Fatalf("expected the parent and child to block shutdown, got %+v", got)
	}

	if err := os.Remove(filepath.Join(root, "10", "status")); err != nil {
		t.Fatal(err)
	}
	if got := g.CheckActivity(ctx, "", 0); !slices.Contains(got.Reasons, "watched process running: codex (pid 10)") {
		t.Fatalf("a process with an unreadable UID did not block shutdown: %+v", got)
	}
}

func TestVerifiedExclusionPreservesOtherChecks(t *testing.T) {
	g := newTestGuard(Options{
		WatchProcesses: []string{"pi"}, CheckSSH: true, CheckDesktopIdle: true,
		PreShutdownCheckCmd: "check-work",
	}, func(context.Context, string) ([]string, error) {
		return []string{"pending task"}, nil
	}, newTestRecorder())
	g.selfPID = 200
	g.procReader = func(context.Context) ([]procEntry, error) {
		return []procEntry{{pid: 42, startTime: 100, uid: 1000, comm: "pi"}}, nil
	}
	g.SetSingleExcludedProcs(func(context.Context) ([]VerifiedProcess, error) {
		return []VerifiedProcess{{PID: 42, StartTime: 100, UID: 1000, Comm: "pi"}}, nil
	})
	g.cmdRunner = func(_ context.Context, name string, args ...string) ([]byte, error) {
		switch {
		case name == "sh":
			return []byte("custom check blocked"), errors.New("exit status 1")
		case args[0] == "list-sessions":
			return []byte("ssh\ndesktop\n"), nil
		case args[1] == "ssh":
			return []byte("State=active\nRemote=yes\nName=alice\n"), nil
		default:
			return []byte("State=active\nRemote=no\nType=wayland\nIdleHint=no\n"), nil
		}
	}
	report := g.CheckActivity(context.Background(), "", 0)
	want := []string{"1 active task: pending task", "active SSH session: alice (session ssh)",
		"desktop session active", "pre-shutdown hook rejected: custom check blocked"}
	if report.Idle || !slices.Equal(report.Reasons, want) {
		t.Fatalf("activity report = %+v, want %v", report, want)
	}
}

func TestVerifiedExclusionRecheckedAtCountdownExpiry(t *testing.T) {
	for _, lateChild := range []bool{true, false} {
		name := "exemption revoked"
		if lateChild {
			name = "new watched child"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			rec := newTestRecorder()
			g := newTestGuard(Options{
				Enabled: true, GracePeriod: 100 * time.Millisecond, WatchProcesses: []string{"opencode", "codex"},
			}, nil, rec)
			t.Cleanup(g.Close)
			g.selfPID = 200
			var late atomic.Bool
			var calls atomic.Int32
			g.SetSingleExcludedProcs(func(context.Context) ([]VerifiedProcess, error) {
				calls.Add(1)
				if late.Load() && !lateChild {
					return nil, nil
				}
				return []VerifiedProcess{{PID: 42, StartTime: 100, UID: 1000, Comm: "opencode"}}, nil
			})
			g.procReader = func(context.Context) ([]procEntry, error) {
				procs := []procEntry{{pid: 42, startTime: 100, uid: 1000, comm: "opencode"}}
				if late.Load() && lateChild {
					procs = append(procs, procEntry{pid: 43, ppid: 42, comm: "codex"})
				}
				return procs, nil
			}
			if res := g.Handle(ctx, Request{WhenIdle: true}); !res.Accepted || !g.State().CountdownActive {
				t.Fatalf("expected countdown with the verified process exempted: %+v", res)
			}
			late.Store(true)
			timeout := time.After(3 * time.Second)
			for {
				select {
				case msg := <-rec.notifyCh:
					if strings.Contains(msg.plain, "aborted") {
						if calls.Load() != 2 || rec.poweroffCount() != 0 {
							t.Fatalf("checks = %d, poweroff calls = %d", calls.Load(), rec.poweroffCount())
						}
						return
					}
				case <-timeout:
					t.Fatalf("missing abort message: %+v", rec.allNotifications())
				}
			}
		})
	}
}

func TestCancelDoesNotReuseAnActivityCheckForNewArm(t *testing.T) {
	ctx := context.Background()
	rec := newTestRecorder()
	g := newTestGuard(Options{Enabled: true, GracePeriod: time.Hour}, nil, rec)
	t.Cleanup(g.Close)
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	g.SetSingleExcludedProcs(func(context.Context) ([]VerifiedProcess, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
			return nil, nil
		}
		return nil, errors.New("new activity check blocked")
	})
	gen := g.CancelGen()
	result := make(chan Result, 1)
	go func() { result <- g.Handle(ctx, Request{WhenIdle: true, ExpectedCancelGen: &gen}) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("initial activity check did not call the exemption callback")
	}
	g.Handle(ctx, Request{Cancel: true})
	rearmed := g.Handle(ctx, Request{WhenIdle: true})
	close(release)
	old := <-result
	if old.Accepted || !rearmed.Busy || g.State().CountdownActive {
		t.Fatalf("old request = %+v, new request = %+v, guard = %+v", old, rearmed, g.State())
	}
}
