package orchestrator

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

type mxShutdownIntent struct {
	cancelGen       uint64
	authorizedAgent bool
	source          string
	expiresAt       time.Time
	process         store.MXProcessIdentity
}

type verifiedProcKey struct {
	pid       int
	startTime int64
	uid       int
}

type doneExcludedProc struct {
	process   power.VerifiedProcess
	cancelGen uint64
}

func mxProcKey(c store.MXConnection) verifiedProcKey {
	return verifiedProcKey{pid: c.AgentPID, startTime: c.AgentProcStartTime, uid: c.AgentProcUID}
}

func (o *Orchestrator) hasActiveMXAsk(id string) bool {
	waiting := false
	now := time.Now()
	o.mxWaiters.Range(func(_, value any) bool {
		w := value.(*mxWaiter)
		waiting = w.connectionID == id && w.ctx.Err() == nil &&
			(w.expiresAt.IsZero() || now.Before(w.expiresAt))
		return !waiting
	})
	return waiting
}

func (o *Orchestrator) activeMXWork(ctx context.Context) ([]store.MXConnection, error) {
	if o.matrix == nil {
		return nil, nil
	}
	connections, err := o.store.ListActiveMXConnections(ctx, o.matrix.RoomID())
	if err != nil {
		return nil, err
	}
	active := connections[:0]
	for _, c := range connections {
		if o.mxHasPendingWork(c) || ((c.AgentState == "running" || c.AgentState == "waiting") && !isMXProcessStale(c)) {
			active = append(active, c)
		}
	}
	return active, nil
}

func (o *Orchestrator) mxHasPendingWork(c store.MXConnection) bool {
	return c.UnreadCount > 0 || c.HasProcessing || o.hasActiveMXAsk(c.ID)
}

func (o *Orchestrator) singleExcludedProcs(ctx context.Context) ([]power.VerifiedProcess, error) {
	o.shutdownMu.Lock()
	defer o.shutdownMu.Unlock()
	state := o.power.State()
	if len(o.doneExcludedProcs) == 0 || (!state.WhenIdleArmed && !state.CountdownActive) {
		return nil, nil
	}
	active, err := o.store.ListActiveMXConnections(ctx, o.matrix.RoomID())
	if err != nil {
		return nil, err
	}
	busy := make(map[verifiedProcKey]bool, len(active))
	for _, c := range active {
		if c.AgentState != "idle" || o.mxHasPendingWork(c) {
			busy[mxProcKey(c)] = true
		}
	}
	gen := o.power.CancelGen()
	knownAgents := runner.DriverNames()
	var procs []power.VerifiedProcess
	for key, done := range o.doneExcludedProcs {
		p := done.process
		if done.cancelGen != gen || p.UID != os.Getuid() || !power.MatchesVerifiedProcess(p, knownAgents) {
			delete(o.doneExcludedProcs, key)
		} else if !busy[key] {
			procs = append(procs, p)
		}
	}
	return procs, nil
}

// armMXShutdown is called with mxGate held so close, expiry cleanup, and arming
// cannot race. When both locks are needed, mxGate precedes shutdownMu.
func (o *Orchestrator) armMXShutdown(c store.MXConnection, intent mxShutdownIntent) *ipc.ShutdownResponse {
	o.shutdownMu.Lock()
	defer o.shutdownMu.Unlock()
	switch {
	case !config.BoolVal(o.cfg.Power.Enabled, true):
		return &ipc.ShutdownResponse{Message: "Power guard is disabled."}
	case !time.Now().Before(c.ExpiresAt) || isMXProcessStale(c):
		return &ipc.ShutdownResponse{Message: "This connection has expired or its agent process has exited."}
	case o.power.CancelGen() != intent.cancelGen:
		return &ipc.ShutdownResponse{Message: "Shutdown request was cancelled."}
	}
	intent.expiresAt = c.ExpiresAt
	p := mxRecordedProcess(c)
	if p.UID == os.Getuid() && power.MatchesVerifiedProcess(verifiedMXProcess(p), []string{c.Agent}) {
		intent.process = p
	}
	o.mxShutdownIntents[c.ID] = intent
	return &ipc.ShutdownResponse{Accepted: true, ArmedWhenIdle: true,
		Message: fmt.Sprintf("Armed shutdown after connection c%d completes via mx done.", c.ShortID)}
}

func (o *Orchestrator) shutdownAfterMX(ctx context.Context, target, token string, fromAgent bool, source string) (*ipc.ShutdownResponse, error) {
	if fromAgent && !o.cfg.Power.AllowAgentShutdown {
		return &ipc.ShutdownResponse{Busy: true, Message: "Shutdown denied. Agent-initiated shutdown is disabled."}, nil
	}
	if o.matrix == nil {
		return nil, fmt.Errorf("%w: Matrix is not configured", ipc.ErrBadRequest)
	}
	gen := o.power.CancelGen()
	if err := o.lockMX(ctx); err != nil {
		return nil, err
	}
	defer o.unlockMX()
	var c store.MXConnection
	var err error
	if fromAgent {
		if !ipc.ValidMXConnectionID(target) || !ipc.ValidMXConnectionID(token) {
			return nil, ipc.ErrUnauthorized
		}
		c, err = o.store.GetMXConnection(ctx, o.matrix.RoomID(), target)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ipc.ErrUnauthorized
		}
		if err == nil {
			var valid bool
			valid, err = o.store.VerifyMXShutdownToken(ctx, c.ID, token)
			if err == nil && !valid {
				return nil, ipc.ErrUnauthorized
			}
		}
		source = fmt.Sprintf("agent:connection c%d", c.ShortID)
	} else {
		id, ok := parseMXShortID(target)
		if !ok {
			return nil, fmt.Errorf("%w: a connection short ID is required (for example c1)", ipc.ErrBadRequest)
		}
		c, err = o.store.GetMXConnectionByShortID(ctx, o.matrix.RoomID(), id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: connection c%d has closed or expired", ipc.ErrNotFound, id)
		}
	}
	if err != nil {
		return nil, err
	}
	return o.armMXShutdown(c, mxShutdownIntent{cancelGen: gen, authorizedAgent: fromAgent, source: source}), nil
}

func (o *Orchestrator) expireMXShutdownIntents(now time.Time) {
	o.shutdownMu.Lock()
	defer o.shutdownMu.Unlock()
	for id, intent := range o.mxShutdownIntents {
		if !now.Before(intent.expiresAt) {
			delete(o.mxShutdownIntents, id)
		}
	}
}

func (o *Orchestrator) mxDone(ctx context.Context, c store.MXConnection, resp *ipc.MXResponse) (*power.Request, error) {
	// The caller holds mxGate, which prevents routing new messages during
	// close. The store counts unread messages before deleting the inbox.
	o.shutdownMu.Lock()
	intent, armed := o.mxShutdownIntents[c.ID]
	o.shutdownMu.Unlock()
	armed = armed && time.Now().Before(c.ExpiresAt)
	unread, err := o.mxClose(ctx, c, "✅")
	if err != nil {
		return nil, err
	}
	resp.UndeliveredCount = unread
	if !armed {
		return nil, nil
	}
	if unread > 0 {
		noun := "messages"
		if unread == 1 {
			noun = "message"
		}
		resp.Warning = fmt.Sprintf("Automatic shutdown for connection c%d was skipped because it closed with %d unread %s.", c.ShortID, unread, noun)
		o.logger.Print(resp.Warning)
		return nil, nil
	}
	o.shutdownMu.Lock()
	defer o.shutdownMu.Unlock()
	if intent.cancelGen != o.power.CancelGen() {
		return nil, nil
	}
	if p := verifiedMXProcess(intent.process); intent.process == mxRecordedProcess(c) &&
		p.UID == os.Getuid() && power.MatchesVerifiedProcess(p, []string{c.Agent}) {
		o.doneExcludedProcs[mxProcKey(c)] = doneExcludedProc{process: p, cancelGen: intent.cancelGen}
	}
	return &power.Request{WhenIdle: true, AuthorizedAgent: intent.authorizedAgent,
		ExpectedCancelGen: &intent.cancelGen, Source: intent.source}, nil
}

func (o *Orchestrator) pruneMX(ctx context.Context, cutoff time.Time) error {
	if err := o.lockMX(ctx); err != nil {
		return err
	}
	defer o.unlockMX()
	_, closures, err := o.store.PruneMXWithStatus(ctx, cutoff)
	if err != nil {
		return err
	}
	for _, closed := range closures {
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reactionTimeout)
		o.finishMXClose(saveCtx, closed.Connection, closed.Targets, closed.Unread)
		cancel()
	}
	return nil
}
