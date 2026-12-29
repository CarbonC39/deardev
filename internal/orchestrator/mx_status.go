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
	for _, secret := range []string{c.ID, c.SessionKey, c.Directory} {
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
	update := store.MXStatusUpdate{
		State: req.State, Detail: mxStatusText(c, req.Detail, 160),
		DetailSet: req.DetailSet || req.Detail != "", Agent: req.Agent, Process: verifyMXProcess(req.PID),
	}
	if update.State != "" || update.DetailSet || update.Agent != "" || update.Process != nil {
		if err := o.store.UpdateMXConnectionStatus(ctx, c.ID, update); err != nil {
			return nil, err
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
