package orchestrator

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func parseMXShortID(target string) (int64, bool) {
	target = strings.ToLower(strings.TrimPrefix(target, "#"))
	digits, ok := strings.CutPrefix(target, "c")
	if !ok || digits == "" || strings.Trim(digits, "0123456789") != "" {
		return 0, false
	}
	id, err := strconv.ParseInt(digits, 10, 64)
	return id, err == nil && id > 0
}

func (o *Orchestrator) mxSummary(c store.MXConnection) *ipc.MXConnectionSummary {
	agent := c.Agent
	if !ipc.ValidMXAgent(agent) {
		if c.Mode == "codex" || c.Mode == "codex-resume" {
			agent = "codex"
		} else {
			agent = ipc.MXAgentForSessionKey(c.SessionKey)
		}
	}
	o.shutdownMu.Lock()
	intent, armed := o.mxShutdownIntents[c.ID]
	armed = armed && time.Now().Before(intent.expiresAt) && o.power.CancelGen() == intent.cancelGen
	o.shutdownMu.Unlock()
	return &ipc.MXConnectionSummary{
		ShortID: c.ShortID, Tag: fmt.Sprintf("c%d", c.ShortID),
		Agent: agent, Mode: c.Mode, Title: mxStatusText(c, c.Title, 80),
		State: c.AgentState, StateDetail: mxStatusText(c, c.StateDetail, 160), StateUpdatedAt: c.StateUpdatedAt,
		WatcherAttached: o.hasMXWatcher(c.ID), UnreadCount: c.UnreadCount, WaitingAsk: o.hasActiveMXAsk(c.ID),
		AutoShutdown: armed,
		StaleProcess: isMXProcessStale(c), ExpiresAt: c.ExpiresAt,
	}
}

func mxStatusText(c store.MXConnection, text string, limit int) string {
	for _, secret := range []string{c.ID, c.ShutdownToken, c.SessionKey, c.Directory} {
		if secret != "" {
			text = strings.ReplaceAll(text, secret, "[redacted]")
		}
	}
	line := []rune(strings.Join(strings.Fields(text), " "))
	if len(line) > limit {
		return string(line[:limit-1]) + "…"
	}
	return string(line)
}

func (o *Orchestrator) mxStatus(ctx context.Context, c store.MXConnection, req ipc.MXRequest) (*ipc.MXResponse, error) {
	agent := c.Agent
	if !ipc.ValidMXAgent(agent) {
		agent = ipc.MXAgentForSessionKey(c.SessionKey)
	}
	if agent == "standalone" && req.Agent != "" {
		agent = req.Agent
	}
	var process *store.MXProcessIdentity
	if req.PID != 0 || req.State != "" || req.Agent != "" {
		process = ownedMXProcess(ctx, req.PID, agent)
	}
	// A session key can locate a connection, but cannot change which live
	// process owns it or report that process idle.
	recorded := mxRecordedProcess(c)
	if recorded.PID != 0 && !isMXProcessStale(c) &&
		(req.State != "" || req.PID != 0 || req.Agent != "") &&
		(process == nil || *process != recorded) {
		return nil, ipc.ErrUnauthorized
	}
	update := store.MXStatusUpdate{
		State: req.State, Detail: mxStatusText(c, req.Detail, 160),
		DetailSet: req.DetailSet || req.Detail != "", Process: process,
	}
	if req.Agent != "" && agent == req.Agent {
		update.Agent = agent
	}
	activity := update.State == "running" || update.State == "waiting" || update.State == "unknown" ||
		(process != nil && *process != mxRecordedProcess(c))
	if activity {
		defer o.power.BeginActivity()()
	}
	if update.State != "" || update.DetailSet || update.Agent != "" || update.Process != nil {
		if err := o.store.UpdateMXConnectionStatus(ctx, c.ID, update); err != nil {
			return nil, err
		}
		if activity {
			o.power.NotifyActivity()
		}
		if process != nil && *process != mxRecordedProcess(c) {
			o.shutdownMu.Lock()
			if intent, armed := o.mxShutdownIntents[c.ID]; armed {
				intent.process = store.MXProcessIdentity{}
				o.mxShutdownIntents[c.ID] = intent
			}
			o.shutdownMu.Unlock()
		}
		var err error
		c, err = o.resolveMXConnection(ctx, c.RoomID, c.ID, "", false)
		if err != nil {
			return nil, err
		}
	}
	if req.State == "idle" && req.UpToSeq > 0 {
		targets, err := o.store.MarkMXProcessingDoneUpTo(ctx, c.ID, req.UpToSeq)
		if err != nil {
			return nil, err
		}
		for _, target := range targets {
			o.reconcileReaction(ctx, target)
		}
	}
	return &ipc.MXResponse{Connection: o.mxSummary(c)}, nil
}
