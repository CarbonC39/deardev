package orchestrator

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

const mxRef = "independent"

type mxWaiter struct {
	eventID      string
	connectionID string
	expiresAt    time.Time
	ctx          context.Context
	answer       chan string
}

func (o *Orchestrator) subscribeMX(connectionID string, watcher bool) (chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	o.mxSubMu.Lock()
	if o.mxSubs == nil {
		o.mxSubs = make(map[string]map[chan struct{}]bool)
	}
	if o.mxSubs[connectionID] == nil {
		o.mxSubs[connectionID] = make(map[chan struct{}]bool)
	}
	o.mxSubs[connectionID][ch] = watcher
	o.mxSubMu.Unlock()
	return ch, func() {
		o.mxSubMu.Lock()
		if subs := o.mxSubs[connectionID]; subs != nil {
			delete(subs, ch)
			if len(subs) == 0 {
				delete(o.mxSubs, connectionID)
			}
		}
		o.mxSubMu.Unlock()
	}
}

func (o *Orchestrator) notifyMXSubscribers(connectionID string) {
	o.mxSubMu.Lock()
	subs := o.mxSubs[connectionID]
	for ch := range subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	o.mxSubMu.Unlock()
}

func (o *Orchestrator) hasMXSubscribers(connectionID string) bool {
	o.mxSubMu.Lock()
	defer o.mxSubMu.Unlock()
	return len(o.mxSubs[connectionID]) > 0
}

func (o *Orchestrator) hasMXWatcher(connectionID string) bool {
	o.mxSubMu.Lock()
	defer o.mxSubMu.Unlock()
	for _, watcher := range o.mxSubs[connectionID] {
		if watcher {
			return true
		}
	}
	return false
}

func toIPCMXMessages(connectionID string, items []store.MXMessage) ([]ipc.MXMessage, []string) {
	if len(items) == 0 {
		return nil, nil
	}
	out := make([]ipc.MXMessage, len(items))
	bodies := make([]string, len(items))
	for i, item := range items {
		out[i] = ipc.MXMessage{
			ConnectionID: connectionID,
			Seq:          item.Seq,
			EventID:      item.EventID,
			Sender:       item.Sender,
			Body:         item.Body,
			ReceivedAt:   item.ReceivedAt,
		}
		bodies[i] = item.Body
	}
	return out, bodies
}

func (o *Orchestrator) MX(ctx context.Context, req ipc.MXRequest) (*ipc.MXResponse, error) {
	if o.matrix == nil {
		return nil, errors.New("Matrix is not configured")
	}
	req.ConnectionID = strings.TrimSpace(req.ConnectionID)
	req.SessionKey = strings.TrimSpace(req.SessionKey)
	req.Message = strings.TrimSpace(req.Message)
	switch req.Action {
	case "connect":
		if req.ConnectionID != "" {
			return nil, fmt.Errorf("%w: connect creates a new connection", ipc.ErrBadRequest)
		}
		if req.Agent != "" && !ipc.ValidMXAgent(req.Agent) {
			return nil, fmt.Errorf("%w: unknown Matrix agent", ipc.ErrBadRequest)
		}
	case "inbox", "disconnect", "status":
		if req.ConnectionID == "" && req.SessionKey == "" {
			return nil, fmt.Errorf("%w: connection ID or session key is required", ipc.ErrBadRequest)
		}
		if req.Action == "status" {
			switch {
			case req.State != "" && !ipc.ValidMXState(req.State):
				return nil, fmt.Errorf("%w: state must be running, idle, waiting, or unknown", ipc.ErrBadRequest)
			case req.Agent != "" && !ipc.ValidMXAgent(req.Agent):
				return nil, fmt.Errorf("%w: unknown Matrix agent", ipc.ErrBadRequest)
			case req.UpToSeq < 0 || (req.UpToSeq > 0 && req.State != "idle"):
				return nil, fmt.Errorf("%w: a positive up_to_seq requires idle state", ipc.ErrBadRequest)
			}
		}
		if req.Action == "inbox" {
			if req.AckSeq < 0 || req.AfterSeq < 0 {
				return nil, fmt.Errorf("%w: sequence number must be non-negative", ipc.ErrBadRequest)
			}
			if req.Ack && req.AckSeq <= 0 {
				return nil, fmt.Errorf("%w: ack_seq must be positive", ipc.ErrBadRequest)
			}
			if (req.Ack || req.AckSeq > 0) && (req.Peek || req.Wait || req.AfterSeq > 0) {
				return nil, fmt.Errorf("%w: ack cannot be combined with peek, wait, or after_seq", ipc.ErrBadRequest)
			}
			if req.Exact && !req.Ack && req.AckSeq <= 0 {
				return nil, fmt.Errorf("%w: exact requires ack", ipc.ErrBadRequest)
			}
			if req.AfterSeq > 0 && !req.Peek {
				return nil, fmt.Errorf("%w: after_seq requires peek", ipc.ErrBadRequest)
			}
			if req.Timeout < 0 {
				return nil, fmt.Errorf("%w: timeout must be positive", ipc.ErrBadRequest)
			}
		}
	case "send", "ask", "done":
		if req.Message == "" {
			return nil, fmt.Errorf("%w: message is required", ipc.ErrBadRequest)
		}
	default:
		return nil, fmt.Errorf("%w: unknown Matrix action %q", ipc.ErrBadRequest, req.Action)
	}
	if req.Action == "inbox" && req.Wait {
		return o.mxWaitInbox(ctx, req)
	}
	if req.Action == "ask" {
		if req.Timeout < 0 {
			return nil, fmt.Errorf("%w: timeout must be positive", ipc.ErrBadRequest)
		}
		if req.Timeout == 0 {
			req.Timeout = 30 * time.Minute
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}

	// Serialize outbound event registration with inbound routing so that
	// even a reply arriving before the Matrix send response can be matched.
	if err := o.lockMX(ctx); err != nil {
		return nil, err
	}
	resp, waiter, err := o.mxAction(ctx, req)
	o.unlockMX()
	if waiter == nil {
		return resp, err
	}
	defer o.mxWaiters.Delete(waiter.eventID)
	if !waiter.expiresAt.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, waiter.expiresAt)
		defer cancel()
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case answer, ok := <-waiter.answer:
		if !ok {
			return nil, fmt.Errorf("%w: Matrix connection closed", ipc.ErrNotFound)
		}
		return &ipc.MXResponse{Answer: answer}, nil
	}
}

// MXWatch streams unread standalone Matrix messages as they arrive.
func (o *Orchestrator) MXWatch(ctx context.Context, req ipc.MXRequest, onReady func(), emit func(ipc.MXMessage) error) error {
	if o.matrix == nil {
		return errors.New("Matrix is not configured")
	}
	req.ConnectionID = strings.TrimSpace(req.ConnectionID)
	req.SessionKey = strings.TrimSpace(req.SessionKey)
	if req.ConnectionID == "" && req.SessionKey == "" {
		return fmt.Errorf("%w: connection ID or session key is required", ipc.ErrBadRequest)
	}
	if req.AfterSeq < 0 {
		return fmt.Errorf("%w: after_seq must be non-negative", ipc.ErrBadRequest)
	}
	if req.Timeout < 0 {
		return fmt.Errorf("%w: timeout must be positive", ipc.ErrBadRequest)
	}
	if req.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}

	roomID := o.matrix.RoomID()
	if err := o.lockMX(ctx); err != nil {
		return err
	}
	c, err := o.resolveMXConnection(ctx, roomID, req.ConnectionID, req.SessionKey, false)
	if err != nil {
		o.unlockMX()
		return err
	}
	subCh, unsub := o.subscribeMX(c.ID, true)
	o.unlockMX()
	defer unsub()

	if onReady != nil {
		onReady()
	}

	cursor := req.AfterSeq
	for {
		if err := o.lockMX(ctx); err != nil {
			return nil
		}
		current, err := o.store.GetMXConnection(ctx, roomID, c.ID)
		if err != nil {
			o.unlockMX()
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			return err
		}
		items, err := o.store.PeekMXInbox(ctx, c.ID, cursor)
		o.unlockMX()
		if err != nil {
			return err
		}
		ipcItems, _ := toIPCMXMessages(c.ID, items)
		for _, item := range ipcItems {
			if err := emit(item); err != nil {
				return err
			}
			cursor = item.Seq
			if req.AutoAck {
				ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				_, ackErr := o.mxAck(ackCtx, c.ID, item.Seq, true)
				cancel()
				if ackErr != nil {
					return ackErr
				}
			}
		}

		remaining := time.Until(current.ExpiresAt)
		if remaining <= 0 {
			return nil
		}
		timer := time.NewTimer(remaining)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
			return nil
		case <-subCh:
			timer.Stop()
		}
	}
}

func (o *Orchestrator) mxWaitInbox(ctx context.Context, req ipc.MXRequest) (*ipc.MXResponse, error) {
	timeout := req.Timeout
	if timeout == 0 {
		timeout = 30 * time.Minute
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	roomID := o.matrix.RoomID()
	if err := o.lockMX(waitCtx); err != nil {
		return nil, err
	}
	c, err := o.resolveMXConnection(waitCtx, roomID, req.ConnectionID, req.SessionKey, false)
	if err != nil {
		o.unlockMX()
		return nil, err
	}
	subCh, unsub := o.subscribeMX(c.ID, false)
	defer unsub()

	readItems := func() ([]store.MXMessage, error) {
		if req.Peek {
			return o.store.PeekMXInbox(waitCtx, c.ID, req.AfterSeq)
		}
		return o.mxPop(waitCtx, c.ID)
	}

	items, err := readItems()
	o.unlockMX()
	if err != nil {
		return nil, err
	}
	if len(items) > 0 {
		ipcItems, bodies := toIPCMXMessages(c.ID, items)
		return &ipc.MXResponse{ConnectionID: c.ID, SessionKey: c.SessionKey, Mode: c.Mode, Messages: bodies, Items: ipcItems}, nil
	}

	for {
		remaining := time.Until(c.ExpiresAt)
		if remaining <= 0 {
			return nil, fmt.Errorf("%w: Matrix connection is closed or expired", ipc.ErrNotFound)
		}
		timer := time.NewTimer(remaining)
		select {
		case <-waitCtx.Done():
			timer.Stop()
			return nil, waitCtx.Err()
		case <-timer.C:
			return nil, fmt.Errorf("%w: Matrix connection is closed or expired", ipc.ErrNotFound)
		case <-subCh:
			timer.Stop()
		}

		if err := o.lockMX(waitCtx); err != nil {
			return nil, err
		}
		current, err := o.store.GetMXConnection(waitCtx, roomID, c.ID)
		if err != nil {
			o.unlockMX()
			if errors.Is(err, sql.ErrNoRows) {
				return nil, fmt.Errorf("%w: Matrix connection is closed or expired", ipc.ErrNotFound)
			}
			return nil, err
		}
		c = current
		items, err = readItems()
		o.unlockMX()
		if err != nil {
			return nil, err
		}
		if len(items) > 0 {
			ipcItems, bodies := toIPCMXMessages(c.ID, items)
			return &ipc.MXResponse{ConnectionID: c.ID, SessionKey: c.SessionKey, Mode: c.Mode, Messages: bodies, Items: ipcItems}, nil
		}
	}
}

func (o *Orchestrator) resolveMXConnection(ctx context.Context, roomID, connectionID, sessionKey string, allowMissingAuto bool) (store.MXConnection, error) {
	if connectionID != "" {
		c, err := o.store.GetMXConnection(ctx, roomID, connectionID)
		if errors.Is(err, sql.ErrNoRows) {
			return store.MXConnection{}, fmt.Errorf("%w: Matrix connection is closed, expired, or unknown", ipc.ErrNotFound)
		}
		return c, err
	}
	if sessionKey != "" {
		c, err := o.store.GetMXConnectionBySessionKey(ctx, roomID, sessionKey)
		if errors.Is(err, sql.ErrNoRows) {
			if allowMissingAuto {
				return store.MXConnection{}, nil
			}
			return store.MXConnection{}, fmt.Errorf("%w: no active Matrix connection for this session", ipc.ErrNotFound)
		}
		return c, err
	}
	return store.MXConnection{}, nil
}

func (o *Orchestrator) lockMX(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case o.mxGate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			o.unlockMX()
			return err
		}
		return nil
	}
}

func (o *Orchestrator) unlockMX() {
	<-o.mxGate
}

func (o *Orchestrator) mxAction(ctx context.Context, req ipc.MXRequest) (*ipc.MXResponse, *mxWaiter, error) {
	roomID := o.matrix.RoomID()
	if req.Action == "connect" {
		resp, err := o.mxConnect(ctx, req)
		return resp, nil, err
	}
	allowMissingAuto := req.AutoSessionKey && (req.Action == "send" || req.Action == "ask" || req.Action == "done")
	c, err := o.resolveMXConnection(ctx, roomID, req.ConnectionID, req.SessionKey, allowMissingAuto)
	if err != nil {
		return nil, nil, err
	}
	resp := &ipc.MXResponse{ConnectionID: c.ID, SessionKey: c.SessionKey, Mode: c.Mode}
	switch req.Action {
	case "status":
		status, err := o.mxStatus(ctx, c, req)
		return status, nil, err
	case "inbox":
		if req.Ack || req.AckSeq > 0 {
			resp.Acked, err = o.mxAck(ctx, c.ID, req.AckSeq, req.Exact)
			return resp, nil, err
		}
		var items []store.MXMessage
		if req.Peek {
			items, err = o.store.PeekMXInbox(ctx, c.ID, req.AfterSeq)
		} else {
			items, err = o.mxPop(ctx, c.ID)
		}
		resp.Items, resp.Messages = toIPCMXMessages(c.ID, items)
		return resp, nil, err
	case "disconnect":
		return resp, nil, o.mxClose(ctx, c, "🔒")
	}

	plain, htmlBody := req.Message, matrix.RenderMarkdownHTML(req.Message)
	var mentions []string
	if req.Action == "ask" || req.Action == "done" {
		mentions = o.primaryMentionUsers()
		if len(mentions) != 0 {
			mention, pill := matrix.FormatMention(mentions[0])
			plain = mention + "\n\n" + plain
			htmlBody = "<p>" + pill + "</p>" + htmlBody
		}
	}
	if req.Action == "ask" {
		hint := "💬 Reply directly or in a thread to answer."
		if c.ThreadID != "" {
			hint = "💬 Reply in this thread to answer."
		}
		plain += "\n\n" + hint
		htmlBody += "<p><em>" + matrix.EscapeHTML(hint) + "</em></p>"
	}
	sendCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	eventID, err := o.matrix.SendInThreadMention(sendCtx, c.ThreadID, "", plain, htmlBody, mentions)
	cancel()
	if err != nil {
		return nil, nil, err
	}
	if eventID == "" {
		return nil, nil, errors.New("Matrix returned no event ID")
	}

	// Finish local bookkeeping once Matrix has accepted the message.
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := o.store.SaveMatrixRef(saveCtx, roomID, eventID, mxRef, c.ID); err != nil {
		return nil, nil, err
	}
	if req.Action == "done" && c.ID != "" {
		return resp, nil, o.mxClose(saveCtx, c, "✅")
	}
	if req.Action != "ask" {
		return resp, nil, nil
	}
	if c.ID != "" {
		if err := o.store.UpdateMXConnectionStatus(saveCtx, c.ID, store.MXStatusUpdate{State: "waiting"}); err != nil {
			return nil, nil, err
		}
		targets, err := o.store.FinishMXProcessing(saveCtx, c.ID)
		if err != nil {
			return nil, nil, err
		}
		for _, target := range targets {
			o.reconcileReaction(saveCtx, target)
		}
	}
	waiter := &mxWaiter{eventID: eventID, connectionID: c.ID, expiresAt: c.ExpiresAt, ctx: ctx, answer: make(chan string, 1)}
	o.mxWaiters.Store(eventID, waiter)
	return nil, waiter, nil
}

func (o *Orchestrator) mxConnect(ctx context.Context, req ipc.MXRequest) (*ipc.MXResponse, error) {
	c := store.MXConnection{
		RoomID: o.matrix.RoomID(), Mode: "inbox", SessionKey: req.SessionKey, Agent: req.Agent, AgentProcUID: -1,
	}
	if !ipc.ValidMXAgent(c.Agent) {
		c.Agent = ipc.MXAgentForSessionKey(c.SessionKey)
	}
	if p := verifyMXProcess(req.PID); p != nil {
		c.AgentPID, c.AgentProcStartTime, c.AgentProcUID, c.AgentProcComm = p.PID, p.StartTime, p.UID, p.Comm
	}
	useCodexQueue := req.Agent == "codex" && (req.SessionID != "" || req.Directory != "")
	if req.Resume && !useCodexQueue {
		return nil, fmt.Errorf("%w: resume is only supported with codex connections", ipc.ErrBadRequest)
	}
	if useCodexQueue {
		sid := strings.TrimSpace(req.SessionID)
		dir := req.Directory
		if sid == "" || strings.HasPrefix(sid, "-") || strings.ContainsRune(sid, 0) || !filepath.IsAbs(dir) || strings.ContainsRune(dir, 0) {
			return nil, fmt.Errorf("%w: Codex requires a valid session ID and an absolute directory", ipc.ErrBadRequest)
		}
		r, err := o.runners.Get("codex")
		codex, ok := r.(*runner.CodexRunner)
		if err != nil || !ok {
			return nil, fmt.Errorf("%w: codex runner is not configured", ipc.ErrBadRequest)
		}
		if err := codex.CheckAvailable(); err != nil {
			return nil, fmt.Errorf("%w: %v", ipc.ErrBadRequest, err)
		}
		mode := "codex"
		if req.Resume {
			mode = "codex-resume"
		}
		c.Mode, c.SessionID, c.Directory = mode, sid, filepath.Clean(dir)
		if c.SessionKey == "" {
			c.SessionKey = "codex:" + sid
		}
	}
	var token [24]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, err
	}
	c.ID = hex.EncodeToString(token[:])
	c.Title = mxStatusText(c, req.Message, 80)
	plain := "🔗 Inbox connected (24h)\nReply in this thread. Messages are saved to the inbox."
	htmlBody := "🔗 " + matrix.FormatBold("Inbox connected (24h)") + "<br><em>Reply in this thread. Messages are saved to the inbox.</em>"
	if c.Mode == "codex" || c.Mode == "codex-resume" {
		plain = "🔗 Codex connected (24h)\nReply in this thread to queue a message. If queueing fails, messages fall back to the inbox."
		htmlBody = "🔗 " + matrix.FormatBold("Codex connected (24h)") + "<br><em>Reply in this thread to queue a message. If queueing fails, messages fall back to the inbox.</em>"
	}
	if req.Message != "" {
		plain += "\n\n" + req.Message
		htmlBody += matrix.RenderMarkdownHTML(req.Message)
	}
	sendCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	root, err := o.matrix.SendHTML(sendCtx, plain, htmlBody)
	cancel()
	if err != nil {
		return nil, err
	}
	if root == "" {
		return nil, errors.New("Matrix returned no thread ID")
	}
	c.ThreadID, c.ExpiresAt = root, time.Now().Add(24*time.Hour)
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := o.store.CreateMXConnection(saveCtx, c); err != nil {
		return nil, err
	}
	return &ipc.MXResponse{ConnectionID: c.ID, SessionKey: c.SessionKey, Mode: c.Mode}, nil
}

func (o *Orchestrator) mxAck(ctx context.Context, id string, seq int64, exact bool) (int64, error) {
	var after, n int64
	var err error
	if exact {
		after = seq - 1
		n, err = o.store.AckMXMessage(ctx, id, seq)
	} else {
		n, err = o.store.AckMXInbox(ctx, id, seq)
	}
	if err != nil || n == 0 {
		return n, err
	}
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reactionTimeout)
	defer cancel()
	targets, err := o.store.MXReceivedByState(saveCtx, id, store.MXProcessing, after, seq)
	if err != nil {
		o.logger.Printf("read consumed Matrix messages for %s: %v", id, err)
	}
	for _, target := range targets {
		o.reconcileReaction(ctx, target)
	}
	return n, nil
}

func (o *Orchestrator) mxPop(ctx context.Context, id string) ([]store.MXMessage, error) {
	items, err := o.store.PopMXInboxItems(ctx, id)
	if err == nil {
		for _, item := range items {
			o.reconcileReaction(ctx, item.EventID)
		}
	}
	return items, err
}

func (o *Orchestrator) mxClose(ctx context.Context, c store.MXConnection, emoji string) error {
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reactionTimeout)
	defer cancel()
	targets, err := o.store.CloseMXConnectionWithStatus(saveCtx, c, emoji)
	if err != nil {
		return err
	}
	for _, target := range targets {
		o.reconcileReaction(ctx, target)
	}
	id := c.ID
	o.mxWaiters.Range(func(eventID, value any) bool {
		waiter := value.(*mxWaiter)
		if waiter.connectionID == id {
			close(waiter.answer)
			o.mxWaiters.Delete(eventID)
		}
		return true
	})
	o.notifyMXSubscribers(id)
	return nil
}

// routeMX claims independent conversations before the task command dispatcher.
func (o *Orchestrator) routeMX(ctx context.Context, msg matrix.IncomingMessage) (bool, error) {
	if o.matrix == nil || (msg.ThreadRootID == "" && msg.ReplyToEventID == "") {
		return false, nil
	}
	if err := o.lockMX(ctx); err != nil {
		return true, err
	}
	handled, root, reaction, notice, err := o.receiveMX(ctx, msg)
	o.unlockMX()
	if err != nil {
		return handled, fmt.Errorf("route independent Matrix event %s: %w", msg.EventID, err)
	}
	if reaction != "" && msg.EventID != "" {
		reactCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		o.react(reactCtx, msg.EventID, reaction)
		cancel()
	}
	if notice != "" {
		sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		eventID, err := o.matrix.SendInThread(sendCtx, root, msg.EventID, notice, "")
		if err != nil {
			o.logger.Printf("send independent Matrix notice for %s: %v", msg.EventID, err)
		} else if eventID != "" {
			roomID := o.matrix.RoomID()
			ref, err := o.mxRelationRef(sendCtx, roomID, msg.EventID)
			if err == nil && ref != nil && ref.Kind == mxRef {
				err = o.store.SaveMatrixRef(sendCtx, roomID, eventID, mxRef, ref.Target)
			}
			if err != nil {
				o.logger.Printf("save independent Matrix notice reference: %v", err)
			}
		}
	}
	return handled, nil
}

func (o *Orchestrator) receiveMX(ctx context.Context, msg matrix.IncomingMessage) (handled bool, root, reaction, notice string, err error) {
	roomID := o.matrix.RoomID()
	thread, err := o.mxRelationRef(ctx, roomID, msg.ThreadRootID)
	if err != nil {
		return true, "", "", "", err
	}
	reply, err := o.mxRelationRef(ctx, roomID, msg.ReplyToEventID)
	if err != nil {
		return true, "", "", "", err
	}
	ref := thread
	if ref == nil || ref.Kind != mxRef {
		ref = reply
	}
	if ref == nil || ref.Kind != mxRef {
		return false, "", "", "", nil
	}
	if msg.EventID == "" || !slices.Contains(o.matrix.AllowedUsers(), msg.Sender) {
		return true, "", "", "", nil
	}

	root = ref.EventID
	if msg.ThreadRootID != "" {
		root = msg.ThreadRootID
	}
	reject := func(emoji, text string) (bool, string, string, string, error) {
		_, claimed, err := o.store.RecordMXEvent(ctx, roomID, msg.EventID, ref.Target, msg.Sender, "")
		if err != nil || !claimed {
			return true, "", "", "", err
		}
		return true, root, emoji, text, nil
	}
	if thread != nil && reply != nil && (thread.Kind != reply.Kind || thread.Target != reply.Target ||
		(thread.Target == "" && thread.EventID != reply.EventID)) {
		return reject("❌", "The thread and reply point to different conversations.")
	}

	var c store.MXConnection
	if ref.Target != "" {
		c, err = o.store.GetMXConnection(ctx, roomID, ref.Target)
		if errors.Is(err, sql.ErrNoRows) {
			canonical, err := o.store.GetMXThreadRoot(ctx, roomID, ref.Target)
			if err == nil {
				root = canonical
			} else if !errors.Is(err, sql.ErrNoRows) {
				return true, "", "", "", err
			}
			return reject("❌", "Message not delivered. This connection has closed or expired.")
		}
		if err != nil {
			return true, "", "", "", err
		}
		root = c.ThreadID
		if msg.ThreadRootID != "" && msg.ThreadRootID != root {
			return reject("❌", "The thread and reply point to different conversations.")
		}
	}
	if msg.UnsupportedReason != "" {
		return reject("⚠️", msg.UnsupportedReason)
	}
	if msg.Stale {
		return reject("❌", "This message arrived while deardev was offline. Please resend it if still needed.")
	}
	if msg.IsCommand || strings.HasPrefix(strings.TrimSpace(msg.Body), "!") {
		_, claimed, err := o.store.RecordMXEvent(ctx, roomID, msg.EventID, ref.Target, msg.Sender, "")
		if err != nil || !claimed {
			return true, "", "", "", err
		}
		if c.ID == "" {
			return true, root, "❌", "Commands require a standalone connection. Send !help in the main room.", nil
		}
		reaction, notice, err = o.handleMXThreadCommand(ctx, c, msg)
		return true, root, reaction, notice, err
	}
	if strings.TrimSpace(msg.Body) == "" {
		return reject("❌", "Please send a text message.")
	}
	if w := o.matchMXWaiter(c.ID, root, msg); w != nil {
		_, claimed, err := o.store.RecordMXEvent(ctx, roomID, msg.EventID, c.ID, msg.Sender, "")
		if claimed {
			if c.ID != "" {
				if err := o.store.UpdateMXConnectionStatus(ctx, c.ID, store.MXStatusUpdate{State: "running"}); err != nil {
					o.logger.Printf("update Matrix connection after answer: %v", err)
				}
			}
			w.answer <- msg.Body
			o.mxWaiters.Delete(w.eventID)
			return true, "", "", "", err
		}
		return true, "", "", "", err
	}
	if c.ID == "" {
		_, claimed, err := o.store.RecordMXEvent(ctx, roomID, msg.EventID, "", msg.Sender, "")
		if !claimed || err != nil {
			return true, "", "", "", err
		}
		return true, root, "❌", "This question has already been answered or timed out.", nil
	}
	seq, claimed, err := o.store.RecordMXEvent(ctx, roomID, msg.EventID, c.ID, msg.Sender, msg.Body)
	if !claimed {
		return true, "", "", "", err
	}
	o.reconcileReaction(ctx, msg.EventID)
	if (c.Mode == "codex" || c.Mode == "codex-resume") && o.mxInject(ctx, c, msg.Body) {
		ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reactionTimeout)
		defer cancel()
		_, err := o.mxAck(ackCtx, c.ID, seq, true)
		return true, root, "", "", err
	}
	o.notifyMXSubscribers(c.ID)
	return true, root, "", "", nil
}

func (o *Orchestrator) matchMXWaiter(connectionID, root string, msg matrix.IncomingMessage) *mxWaiter {
	// 1. Exact match by explicit reply target (or thread root for one-off asks).
	if msg.ReplyToEventID != "" {
		if value, ok := o.mxWaiters.Load(msg.ReplyToEventID); ok {
			w := value.(*mxWaiter)
			if w.connectionID == connectionID && w.ctx.Err() == nil {
				return w
			}
		}
	}
	if connectionID == "" && msg.ThreadRootID != "" {
		if value, ok := o.mxWaiters.Load(msg.ThreadRootID); ok {
			w := value.(*mxWaiter)
			if w.connectionID == "" && w.ctx.Err() == nil {
				return w
			}
		}
	}
	// 2. Inside a connected thread, a plain thread reply (or fallback reply / root reply)
	// answers the sole active ask, while explicit replies to unrelated messages do not hijack it.
	if connectionID == "" || (msg.ThreadRootID != "" && msg.ThreadRootID != root) {
		return nil
	}
	if msg.ReplyToEventID != "" && !msg.ReplyIsFallback && msg.ReplyToEventID != root {
		return nil
	}
	var sole *mxWaiter
	count := 0
	o.mxWaiters.Range(func(_, value any) bool {
		w := value.(*mxWaiter)
		if w.connectionID == connectionID && w.ctx.Err() == nil {
			sole = w
			count++
			return count <= 1
		}
		return true
	})
	if count == 1 {
		return sole
	}
	return nil
}

func (o *Orchestrator) mxInject(ctx context.Context, c store.MXConnection, message string) bool {
	r, err := o.runners.Get("codex")
	codex, ok := r.(*runner.CodexRunner)
	if err != nil || !ok {
		return false
	}
	ctx = childenv.WithSecrets(ctx, o.cfg.Forgejo.TokenEnv, o.cfg.Matrix.AccessTokenEnv,
		"DEARDEV_TASK_ID", "DEARDEV_TASK_TOKEN", "DEARDEV_SOCKET")
	injectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var injectErr error
	if c.Mode == "codex-resume" {
		injectErr = codex.InjectResume(injectCtx, c.SessionID, c.Directory, message)
	} else {
		injectErr = codex.Inject(injectCtx, c.SessionID, c.Directory, message)
	}
	if injectErr != nil {
		o.logger.Printf("queue independent Matrix message for Codex: %v", injectErr)
		return false
	}
	saveCtx, saveCancel := context.WithTimeout(context.WithoutCancel(ctx), reactionTimeout)
	defer saveCancel()
	if err := o.store.UpdateMXConnectionStatus(saveCtx, c.ID, store.MXStatusUpdate{State: "running", Agent: "codex"}); err != nil {
		o.logger.Printf("update Codex Matrix connection status: %v", err)
	}
	return true
}
