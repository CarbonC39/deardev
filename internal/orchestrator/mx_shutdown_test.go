package orchestrator

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func standalonePowerConfig(allow bool, grace time.Duration) *config.Config {
	disabled := false
	return &config.Config{Power: config.PowerConfig{
		AllowAgentShutdown: allow, GracePeriod: config.Duration(grace), PoweroffCmd: "true",
		CheckSSH: &disabled, CheckDesktopIdle: &disabled, NotifyDesktop: &disabled,
	}}
}

func connectForShutdown(t *testing.T, o *Orchestrator, pid int, auto bool) store.MXConnection {
	t.Helper()
	ctx := context.Background()
	resp, err := o.MX(ctx, ipc.MXRequest{Action: "connect", Agent: "opencode", PID: pid,
		AutoShutdown: auto, SessionKey: "opencode:private-session"})
	must(t, err)
	if resp.Warning != "" {
		t.Fatal(resp.Warning)
	}
	c, err := o.store.GetMXConnection(ctx, o.matrix.RoomID(), resp.ConnectionID)
	must(t, err)
	// Guard tests seed a verified identity independently of IPC. Separate
	// tests cover whether IPC is allowed to establish that identity.
	if p, _ := readMXProcess(pid); power.MatchesVerifiedProcess(verifiedMXProcess(p), []string{"opencode"}) {
		must(t, o.store.UpdateMXConnectionStatus(ctx, c.ID, store.MXStatusUpdate{Process: &p}))
		c, err = o.store.GetMXConnection(ctx, o.matrix.RoomID(), c.ID)
		must(t, err)
		if auto && !o.armMXShutdown(c, mxShutdownIntent{cancelGen: o.power.CancelGen(), authorizedAgent: true}).Accepted {
			t.Fatal("failed to arm verified connection")
		}
	}
	c.ShutdownToken = resp.ShutdownToken
	return c
}

func runMXShutdownCommand(t *testing.T, o *Orchestrator, event, thread, body string) {
	t.Helper()
	must(t, o.handleMatrixMessage(context.Background(), matrix.IncomingMessage{
		Sender: mxTestUser, EventID: event, ThreadRootID: thread, IsCommand: true, Body: body,
	}))
}

func reportMXState(t *testing.T, o *Orchestrator, c store.MXConnection, state string) *ipc.MXConnectionSummary {
	t.Helper()
	if c.AgentPID != 0 && state != "" {
		must(t, o.store.UpdateMXConnectionStatus(t.Context(), c.ID, store.MXStatusUpdate{State: state}))
		state = ""
	}
	res, err := o.MX(context.Background(), ipc.MXRequest{Action: "status", ConnectionID: c.ID, State: state})
	must(t, err)
	return res.Connection
}

func runMXDone(t *testing.T, o *Orchestrator, c store.MXConnection) *ipc.MXResponse {
	t.Helper()
	res, err := o.MX(context.Background(), ipc.MXRequest{Action: "done", ConnectionID: c.ID, Message: "Finished."})
	must(t, err)
	return res
}

func startTestAgent(t *testing.T) int {
	t.Helper()
	testBinary, err := os.Executable()
	must(t, err)
	bin := filepath.Join(t.TempDir(), "opencode")
	must(t, os.Symlink(testBinary, bin))
	cmd := exec.Command(bin, "-test.run=^TestStandaloneAgentProcessFixture$")
	cmd.Env = append(os.Environ(), "DEARDEV_TEST_AGENT_PROCESS=1")
	stdin, err := cmd.StdinPipe()
	must(t, err)
	must(t, cmd.Start())
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return cmd.Process.Pid
}

func TestStandaloneAgentProcessFixture(t *testing.T) {
	if os.Getenv("DEARDEV_TEST_AGENT_PROCESS") != "1" {
		return
	}
	_, err := io.Copy(io.Discard, os.Stdin)
	must(t, err)
}

func TestStandaloneShutdownAuthorization(t *testing.T) {
	ctx := context.Background()
	t.Run("agent shutdown disabled", func(t *testing.T) {
		mx, rec := recordMatrix(t)
		o := workflowOrchestrator(t, standalonePowerConfig(false, time.Hour), nil, mx)
		c := connectForShutdown(t, o, 0, false)
		res, err := o.Shutdown(ctx, ipc.ShutdownRequest{FromConnection: c.ID})
		must(t, err)
		if res.Accepted || !res.Busy || !strings.Contains(res.Message, "disabled") {
			t.Fatalf("agent shutdown was not denied: %+v", res)
		}
		before := len(rec.snapshot())
		_, err = o.MX(ctx, ipc.MXRequest{Action: "connect", AutoShutdown: true})
		if !errors.Is(err, ipc.ErrBadRequest) || !strings.Contains(err.Error(), "disabled") || len(rec.snapshot()) != before {
			t.Fatalf("auto-shutdown connect did not fail before creating a thread: %v", err)
		}
	})
	t.Run("connection token required", func(t *testing.T) {
		mx, _ := recordMatrix(t)
		o := workflowOrchestrator(t, standalonePowerConfig(true, time.Hour), nil, mx)
		c := connectForShutdown(t, o, 0, false)
		for _, target := range []string{"c1", c.SessionKey, strings.Repeat("ab", ipc.MXConnectionIDBytes)} {
			_, err := o.Shutdown(ctx, ipc.ShutdownRequest{FromConnection: target, Source: c.ID, CallerPID: os.Getpid()})
			if !errors.Is(err, ipc.ErrUnauthorized) {
				t.Fatalf("shutdown accepted invalid connection credentials: %v", err)
			}
		}
		for _, req := range []ipc.ShutdownRequest{
			{Force: true}, {Cancel: true}, {DryRun: true}, {WhenIdle: true}, {AfterTask: "3"},
			{AfterConnection: "c1"}, {FromTask: "3"}, {TaskToken: "managed"},
		} {
			req.FromConnection = c.ID
			if _, err := o.Shutdown(ctx, req); !errors.Is(err, ipc.ErrBadRequest) {
				t.Fatalf("shutdown did not reject conflicting options: %v", err)
			}
		}
		res, err := o.Shutdown(ctx, ipc.ShutdownRequest{FromConnection: c.ID, ConnectionToken: c.ShutdownToken, Source: "untrusted-source"})
		must(t, err)
		if !res.Accepted || !reportMXState(t, o, c, "").AutoShutdown || o.power.State().WhenIdleArmed {
			t.Fatalf("valid credentials failed to arm the connection: %+v", res)
		}
		runMXDone(t, o, c)
		if state := o.power.State(); !state.CountdownActive || state.CountdownSource != "agent:connection c1" {
			t.Fatalf("expected the agent request to start a countdown: %+v", state)
		}
	})
}

func TestMatrixStandaloneShutdownAfterDone(t *testing.T) {
	for _, command := range []string{"!shutdown", "!shutdown after", "!shutdown after c1", "main room", "IPC after connection"} {
		t.Run(command, func(t *testing.T) {
			mx, rec := recordMatrix(t)
			cfg := standalonePowerConfig(false, time.Hour)
			cfg.Power.WatchProcesses = []string{"opencode"}
			pid := startTestAgent(t)
			o := workflowOrchestrator(t, cfg, nil, mx)
			c := connectForShutdown(t, o, pid, false)
			reportMXState(t, o, c, "running")
			switch command {
			case "main room":
				runMXShutdownCommand(t, o, "$arm", "", "!shutdown after c1")
			case "IPC after connection":
				res, err := o.Shutdown(context.Background(), ipc.ShutdownRequest{AfterConnection: "c1"})
				must(t, err)
				if !res.Accepted {
					t.Fatalf("after connection request rejected: %+v", res)
				}
			default:
				runMXShutdownCommand(t, o, "$arm", c.ThreadID, command)
			}
			if !reportMXState(t, o, c, "idle").AutoShutdown || o.power.State().WhenIdleArmed {
				t.Fatal("shutdown must stay attached to the connection through adapter idle")
			}
			runMXDone(t, o, c)
			rec.requireActiveReactions(t, c.ThreadID, "✅")
			if state := o.power.State(); !state.WhenIdleArmed || !state.CountdownActive {
				t.Fatalf("mx done did not start the countdown: %+v", state)
			}
			procs, err := o.singleExcludedProcs(context.Background())
			must(t, err)
			if len(procs) != 1 || procs[0].PID != pid ||
				procs[0].UID != os.Getuid() || procs[0].StartTime != uint64(c.AgentProcStartTime) || procs[0].Comm != c.AgentProcComm {
				t.Fatalf("verified agent did not receive a single-process exemption: %+v", procs)
			}
			runMXShutdownCommand(t, o, "$cancel", c.ThreadID, "!shutdown cancel")
			procs, err = o.singleExcludedProcs(context.Background())
			must(t, err)
			if len(procs) != 0 || o.power.State().WhenIdleArmed || o.power.State().CountdownActive {
				t.Fatalf("cancellation from the completed connection failed: %+v", o.power.State())
			}
			o.shutdownMu.Lock()
			left := len(o.doneExcludedProcs)
			o.shutdownMu.Unlock()
			if left != 0 {
				t.Fatal("cancellation retained verified PID exemptions")
			}
		})
	}
}

func TestStandaloneShutdownWithSharedAgentProcess(t *testing.T) {
	ctx := context.Background()
	mx, _ := recordMatrix(t)
	pid := startTestAgent(t)
	o := workflowOrchestrator(t, standalonePowerConfig(true, time.Hour), nil, mx)
	first := connectForShutdown(t, o, pid, true)
	second := connectForShutdown(t, o, pid, false)
	reportMXState(t, o, second, "running")
	runMXDone(t, o, first)
	if state := o.power.State(); !state.WhenIdleArmed || state.CountdownActive {
		t.Fatalf("expected running c2 to block countdown: %+v", state)
	}
	requireBlocked := func(reason string) {
		t.Helper()
		procs, err := o.singleExcludedProcs(ctx)
		must(t, err)
		report := o.power.CheckActivity(ctx, "", 0)
		if len(procs) != 0 || report.Idle || !strings.Contains(strings.Join(report.Reasons, " "), "connection c2") {
			t.Fatalf("c2 %s must block shutdown and the shared PID exemption: procs=%+v report=%+v", reason, procs, report)
		}
	}
	requireBlocked("running")
	reportMXState(t, o, second, "waiting")
	requireBlocked("waiting")
	reportMXState(t, o, second, "idle")
	o.mxWaiters.Store("$active-question", &mxWaiter{connectionID: second.ID, ctx: ctx, expiresAt: second.ExpiresAt})
	requireBlocked("asking")
	o.mxWaiters.Delete("$active-question")
	must(t, o.handleMatrixMessage(ctx, matrix.IncomingMessage{
		Sender: mxTestUser, EventID: "$queued", ThreadRootID: second.ThreadID, Body: "More work",
	}))
	requireBlocked("with unread work")
	inbox, err := o.MX(ctx, ipc.MXRequest{Action: "inbox", ConnectionID: second.ID})
	must(t, err)
	if len(inbox.Items) != 1 {
		t.Fatalf("expected to claim one inbox message: %+v", inbox)
	}
	requireBlocked("processing")
	_, err = o.store.MarkMXProcessingDoneUpTo(ctx, second.ID, inbox.Items[0].Seq)
	must(t, err)
	reportMXState(t, o, second, "idle")
	procs, err := o.singleExcludedProcs(ctx)
	must(t, err)
	if len(procs) != 1 || procs[0].PID != pid {
		t.Fatalf("expected exemption once c2's work is finished: %+v", procs)
	}
}

func TestStandaloneShutdownOmitsUnrecognizedProcess(t *testing.T) {
	mx, _ := recordMatrix(t)
	o := workflowOrchestrator(t, standalonePowerConfig(true, time.Hour), nil, mx)
	c := connectForShutdown(t, o, os.Getpid(), true)
	if c.AgentProcStartTime != 0 {
		t.Fatal("unrecognized process was accepted as an agent")
	}
	runMXDone(t, o, c)
	procs, err := o.singleExcludedProcs(context.Background())
	must(t, err)
	if len(procs) != 0 {
		t.Fatalf("an unrelated process received an exemption: %+v", procs)
	}
}

func TestStandaloneShutdownWaitsForLateConnectionAtGraceExpiry(t *testing.T) {
	mx, rec := recordMatrix(t)
	pid := startTestAgent(t)
	o := workflowOrchestrator(t, standalonePowerConfig(true, 800*time.Millisecond), nil, mx)
	first := connectForShutdown(t, o, pid, true)
	runMXDone(t, o, first)
	if !o.power.State().CountdownActive {
		t.Fatal("expected countdown after c1 completed")
	}
	second := connectForShutdown(t, o, pid, false)
	reportMXState(t, o, second, "running")
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if slices.ContainsFunc(rec.snapshot(), func(event matrixEvent) bool {
			return strings.Contains(event.Body, "poweroff aborted") && strings.Contains(event.Body, "connection c2")
		}) {
			if state := o.power.State(); !state.WhenIdleArmed || state.CountdownActive {
				t.Fatalf("unexpected guard state after abort: %+v", state)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("countdown did not abort for c2: %+v", o.power.State())
}

func TestStandaloneShutdownDisarmsWithoutCompletion(t *testing.T) {
	for _, action := range []string{"disconnect", "cancel", "unread", "prune", "restart"} {
		t.Run(action, func(t *testing.T) {
			ctx := context.Background()
			mx, rec := recordMatrix(t)
			cfg := standalonePowerConfig(true, time.Hour)
			o := workflowOrchestrator(t, cfg, nil, mx)
			c := connectForShutdown(t, o, 0, true)
			switch action {
			case "disconnect":
				_, err := o.MX(ctx, ipc.MXRequest{Action: "disconnect", ConnectionID: c.ID})
				must(t, err)
				rec.requireActiveReactions(t, c.ThreadID, "🔒")
			case "cancel":
				runMXShutdownCommand(t, o, "$cancel", c.ThreadID, "!shutdown cancel")
				if reportMXState(t, o, c, "").AutoShutdown {
					t.Fatal("cancel retained the shutdown intent")
				}
				runMXDone(t, o, c)
			case "unread":
				must(t, o.handleMatrixMessage(ctx, matrix.IncomingMessage{
					Sender: mxTestUser, EventID: "$unread", ThreadRootID: c.ThreadID, Body: "Unread work",
				}))
				res := runMXDone(t, o, c)
				if !strings.Contains(res.Warning, "1 unread message") {
					t.Fatalf("missing unread warning: %+v", res)
				}
				rec.requireActiveReactions(t, c.ThreadID, "✅")
			case "prune":
				must(t, o.pruneMX(ctx, c.ExpiresAt.Add(time.Second)))
				_, err := o.MX(ctx, ipc.MXRequest{Action: "done", ConnectionID: c.ID, Message: "Done"})
				if !errors.Is(err, ipc.ErrNotFound) {
					t.Fatalf("expected a pruned connection to reject mx done: %v", err)
				}
			case "restart":
				var err error
				o, err = New(Options{Config: cfg, Store: o.store, Matrix: mx})
				must(t, err)
				t.Cleanup(o.power.Close)
				t.Cleanup(o.wg.Wait)
				if reportMXState(t, o, c, "").AutoShutdown {
					t.Fatal("daemon restart restored an in-memory intent")
				}
				runMXDone(t, o, c)
			}
			o.shutdownMu.Lock()
			left := len(o.mxShutdownIntents) + len(o.doneExcludedProcs)
			o.shutdownMu.Unlock()
			if left != 0 || o.power.State().WhenIdleArmed || o.power.State().CountdownActive {
				t.Fatalf("%s left pending standalone shutdown state: %+v", action, o.power.State())
			}
		})
	}
}

func TestShutdownCancelWhileMXDoneIsSending(t *testing.T) {
	sending, release := make(chan struct{}), make(chan struct{})
	const completion = "Completion in flight"
	mx, _ := recordMatrixWithHook(t, func(req *http.Request, event matrixEvent) {
		if strings.Contains(event.Body, completion) {
			close(sending)
			select {
			case <-release:
			case <-req.Context().Done():
			}
		}
	})
	o := workflowOrchestrator(t, standalonePowerConfig(true, time.Hour), nil, mx)
	c := connectForShutdown(t, o, startTestAgent(t), true)
	done := make(chan error, 1)
	go func() {
		_, err := o.MX(context.Background(), ipc.MXRequest{Action: "done", ConnectionID: c.ID, Message: completion})
		done <- err
	}()
	func() {
		defer close(release)
		select {
		case <-sending:
		case err := <-done:
			t.Fatalf("mx done returned before sending the completion message: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for the completion message")
		}
		runMXShutdownCommand(t, o, "$cancel", "", "!shutdown cancel")
	}()
	must(t, <-done)
	o.shutdownMu.Lock()
	left := len(o.mxShutdownIntents) + len(o.doneExcludedProcs)
	o.shutdownMu.Unlock()
	if left != 0 || o.power.State().WhenIdleArmed || o.power.State().CountdownActive {
		t.Fatalf("mx done revived a cancelled shutdown: %+v", o.power.State())
	}
}

func TestShutdownCancelBetweenMXCloseAndGuardRequest(t *testing.T) {
	ctx := context.Background()
	mx, _ := recordMatrix(t)
	o := workflowOrchestrator(t, standalonePowerConfig(true, time.Hour), nil, mx)
	c := connectForShutdown(t, o, startTestAgent(t), true)
	must(t, o.lockMX(ctx))
	_, _, pending, err := o.mxAction(ctx, ipc.MXRequest{Action: "done", ConnectionID: c.ID, Message: "Done"})
	o.unlockMX()
	must(t, err)
	if pending == nil {
		t.Fatal("mx done did not prepare a shutdown request")
	}
	runMXShutdownCommand(t, o, "$cancel", "", "!shutdown cancel")
	res := o.power.Handle(ctx, *pending)
	o.shutdownMu.Lock()
	left := len(o.doneExcludedProcs)
	o.shutdownMu.Unlock()
	if res.Accepted || left != 0 || o.power.State().WhenIdleArmed || o.power.State().CountdownActive {
		t.Fatalf("pending mx done request revived a cancelled shutdown: %+v", res)
	}
}

func TestMainRoomBareShutdownCountsStandaloneWork(t *testing.T) {
	mx, _ := recordMatrix(t)
	o := workflowOrchestrator(t, standalonePowerConfig(false, time.Hour), nil, mx)
	c := connectForShutdown(t, o, 0, false)
	reportMXState(t, o, c, "running")
	runMXShutdownCommand(t, o, "$shutdown", "", "!shutdown")
	if state := o.power.State(); !state.WhenIdleArmed || state.CountdownActive {
		t.Fatalf("expected main-room shutdown to wait for active standalone work: %+v", state)
	}
	if reportMXState(t, o, c, "").AutoShutdown {
		t.Fatal("a global idle request created a connection-specific intent")
	}
}
