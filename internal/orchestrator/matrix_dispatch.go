package orchestrator

import (
	"context"
	"errors"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func (o *Orchestrator) notifyMatrix(ctx context.Context, plain, htmlBody string) {
	o.notifyMatrixRef(ctx, plain, htmlBody, "", "")
}

func (o *Orchestrator) notifyMatrixRef(ctx context.Context, plain, htmlBody, kind, target string) {
	if o.matrix == nil {
		return
	}
	sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	var eventID string
	var err error
	if strings.TrimSpace(htmlBody) != "" {
		eventID, err = o.matrix.SendHTML(sendCtx, plain, htmlBody)
	} else {
		eventID, err = o.matrix.SendText(sendCtx, plain)
	}
	if err != nil {
		o.logger.Printf("matrix notify failed: %v", err)
	} else if eventID != "" && kind != "" && target != "" {
		if err := o.store.SaveMatrixRef(sendCtx, o.matrix.RoomID(), eventID, kind, target); err != nil {
			o.logger.Printf("save matrix reply reference: %v", err)
		}
	}
}

// =============================================================================
// Forgejo Polling Loop (Trigger Label + Native PR Request Changes)
// =============================================================================

func (o *Orchestrator) runMatrixLoop(ctx context.Context) {
	messages := make(chan matrix.IncomingMessage, 32)
	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-messages:
				if ctx.Err() != nil {
					return
				}
				func() {
					defer func() {
						if r := recover(); r != nil {
							o.logger.Printf("panic handling matrix message %s: %v", msg.EventID, r)
						}
					}()
					cmdCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
					defer cancel()
					o.HandleMatrixMessage(cmdCtx, msg)
				}()
			}
		}
	}()
	backoffs := []time.Duration{1 * time.Second, 2 * time.Second, 5 * time.Second, 15 * time.Second, 30 * time.Second}
	attempt := 0

	for {
		if ctx.Err() != nil {
			return
		}
		if userID, err := o.matrix.WhoAmI(ctx); err != nil {
			o.logger.Printf("matrix whoami failed (retry %d): %v", attempt+1, err)
		} else {
			o.logger.Printf("matrix connected as %s", userID)
		}

		since, _, _ := o.store.GetKV(ctx, kvMatrixNextBatch)
		startedAt := time.Now()
		err := o.matrix.RunSyncLoopWithStaleReplies(ctx, since, func(nextBatch string) {
			_ = o.store.SetKV(context.Background(), kvMatrixNextBatch, nextBatch)
		}, func(_ context.Context, msg matrix.IncomingMessage) {
			select {
			case messages <- msg:
			case <-ctx.Done():
			}
		})

		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return
		}
		if time.Since(startedAt) > time.Minute {
			attempt = 0
		}
		delay := backoffs[len(backoffs)-1]
		if attempt < len(backoffs) {
			delay = backoffs[attempt]
		}
		attempt++
		o.logger.Printf("matrix sync loop exited: %v; reconnecting in %s", err, delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// HandleMatrixMessage routes commands and conversational messages from the Matrix sync loop.
func (o *Orchestrator) HandleMatrixMessage(ctx context.Context, msg matrix.IncomingMessage) {
	if o.routeMX(ctx, msg) {
		return
	}
	task, issue, err := o.matrixContext(ctx, msg)
	reply := func(plain, html string) {
		if task != nil {
			if err := o.sendTaskMessage(ctx, task, msg.EventID, plain, html); err != nil {
				o.logger.Printf("reply to Matrix task %s: %v", task.ID, err)
			}
		} else {
			o.notifyMatrix(ctx, plain, html)
		}
	}
	reportError := func(err error) {
		o.react(ctx, msg.EventID, "❌")
		reply("❌ "+err.Error(), "❌ "+matrix.EscapeHTML(err.Error()))
	}
	if err != nil {
		if msg.Stale {
			return
		}
		reportError(err)
		return
	}
	if msg.UnsupportedReason != "" {
		if task == nil {
			return
		}
		if msg.Stale && msg.EventID != "" {
			claimed, claimErr := o.store.ClaimKV(ctx, "matrix:stale_ev:"+msg.EventID, task.ID)
			if claimErr != nil || !claimed {
				return
			}
		}
		o.react(ctx, msg.EventID, "⚠️")
		reply("⚠️ "+msg.UnsupportedReason, "⚠️ "+matrix.EscapeHTML(msg.UnsupportedReason))
		return
	}
	if msg.Stale {
		if task == nil || msg.IsCommand {
			return
		}
		if msg.EventID != "" {
			claimed, claimErr := o.store.ClaimKV(ctx, "matrix:stale_ev:"+msg.EventID, task.ID)
			if claimErr != nil || !claimed {
				return
			}
		}
		if task.Status != store.StatusWaiting {
			o.react(ctx, msg.EventID, "❌")
			reply("Message arrived while deardev was offline and was not delivered; please resend if still needed.", "")
			return
		}
		action, err := o.AppendTask(ctx, task.ID, ipc.SupplementRequest{Content: msg.Body})
		if err != nil {
			reportError(err)
			return
		}
		o.react(ctx, msg.EventID, deliveryReaction(action))
		return
	}
	if !msg.IsCommand {
		if task == nil {
			return
		}
		action, err := o.AppendTask(ctx, task.ID, ipc.SupplementRequest{Content: msg.Body})
		if err != nil {
			reportError(err)
			return
		}
		o.react(ctx, msg.EventID, deliveryReaction(action))
		return
	}
	cmd, ok := matrix.ParseCommandInContext(msg.Body, task != nil, issue != "")
	if !ok {
		return
	}
	if err := o.applyMatrixContext(ctx, &cmd, task, issue); err != nil {
		reportError(err)
		return
	}

	inTaskContext := task != nil
	var action *ipc.ActionResponse
	var reaction string
	switch cmd.Kind {
	case matrix.CmdHelp:
		plain, html := matrix.HelpText()
		reply(plain, html)
	case matrix.CmdUnknown:
		reaction = "❌"
		reply("⚠️ "+cmd.Error+"\nSend !help to see available commands.",
			"⚠️ "+matrix.EscapeHTML(cmd.Error)+"<br>Send "+matrix.FormatCode("!help")+" to see available commands.")
	case matrix.CmdStatus:
		var status *ipc.StatusResponse
		status, err = o.Status(ctx)
		if err == nil {
			reply(formatStatusMessage(status))
		}
	case matrix.CmdIssue:
		err = o.handleMatrixIssue(ctx, msg, cmd, task)
	case matrix.CmdRun:
		var target forgejo.ParsedTarget
		target, err = forgejo.ParseIssueTarget(cmd.Target)
		if err == nil {
			_, err = o.RunTask(ctx, ipc.RunTaskRequest{
				Repo: target.Repo, IssueNumber: target.IssueNumber, Agent: cmd.Agent,
				Model: cmd.Model, Note: target.NoteWithCommentFocus(cmd.Note), AutoShutdown: cmd.AutoShutdown,
			})
		}
		reaction = "🚀"
	case matrix.CmdNew:
		_, err = o.NewTask(ctx, ipc.NewTaskRequest{
			Repo: cmd.Target, Goal: cmd.Note, Agent: cmd.Agent, Model: cmd.Model, AutoShutdown: cmd.AutoShutdown,
		})
		reaction = "🚀"
	case matrix.CmdTask:
		var det *ipc.TaskDetailResponse
		det, err = o.TaskDetail(ctx, cmd.Target)
		if err == nil {
			task = det.Task
			reply(formatTaskDetailMessage(det))
		}
	case matrix.CmdLogs:
		var logs *ipc.LogsResponse
		logs, err = o.TaskLogs(ctx, cmd.Target, cmd.Lines)
		if err == nil {
			task, err = o.resolveTask(ctx, logs.TaskID)
		}
		if err == nil {
			body := strings.Join(logs.Lines, "\n")
			if body == "" {
				body = "(empty log)"
			}
			header := "📜 Logs · " + taskTag(task)
			reply(header+"\n"+body, matrix.FormatBold(header)+matrix.FormatPre(body))
		}
	case matrix.CmdSteer:
		active := task != nil && o.tracker.hasActiveExecution(task.ID)
		if task == nil && cmd.Target != "" {
			if resolved, rerr := o.resolveTask(ctx, cmd.Target); rerr == nil {
				active = o.tracker.hasActiveExecution(resolved.ID)
			}
		}
		reaction = wakeReaction(active)
		action, err = o.SteerTask(ctx, cmd.Target, cmd.Note)
	case matrix.CmdFresh:
		reaction = "🚀"
		action, err = o.FreshTask(ctx, cmd.Target, ipc.FreshRequest{Agent: cmd.Agent, Model: cmd.Model, Note: cmd.Note})
	case matrix.CmdStop:
		reaction = "🛑"
		action, err = o.StopTask(ctx, cmd.Target)
	case matrix.CmdClean:
		reaction = "🧹"
		action, err = o.CleanupTask(ctx, cmd.Target)
	case matrix.CmdShutdown:
		req := ipc.ShutdownRequest{
			WhenIdle: cmd.ShutdownWhenIdle, Cancel: cmd.ShutdownCancel, Force: cmd.ShutdownForce,
			AfterTask: cmd.Target, Source: "matrix:" + msg.Sender,
		}
		if req.AfterTask == "" && !req.Cancel && !cmd.ShutdownNow && !req.Force && !req.WhenIdle {
			active, _ := o.store.ListOpenTasks(ctx)
			req.WhenIdle = len(active) > 0
		}
		var resp *ipc.ShutdownResponse
		resp, err = o.Shutdown(ctx, req)
		if err == nil {
			reply("⏻ "+resp.Message, "⏻ "+matrix.EscapeHTML(resp.Message))
		}
	}
	if err != nil {
		reportError(err)
		return
	}
	if reaction != "" {
		o.react(ctx, msg.EventID, reaction)
	}
	// Inside a task thread, control commands (!steer/!fresh/!stop) rely on emoji
	// reactions to keep the thread quiet; !clean and main-room calls still reply.
	quietControl := inTaskContext && (cmd.Kind == matrix.CmdSteer || cmd.Kind == matrix.CmdFresh || cmd.Kind == matrix.CmdStop)
	if action != nil && !quietControl {
		if task == nil {
			task, _ = o.store.GetTask(ctx, action.TaskID)
		}
		reply(action.Message, "")
	}
}

func deliveryReaction(action *ipc.ActionResponse) string {
	if action != nil {
		switch action.Delivery {
		case "live":
			return "👀"
		case "queued":
			return "📥"
		case "resumed":
			return "🚀"
		}
	}
	return "🚀"
}

func wakeReaction(active bool) string {
	if active {
		return "👀"
	}
	return "🚀"
}

func (o *Orchestrator) react(ctx context.Context, eventID, reaction string) {
	if o.matrix == nil || eventID == "" {
		return
	}
	if _, err := o.matrix.SendReaction(ctx, eventID, reaction); err != nil {
		o.logger.Printf("react to Matrix event %s: %v", eventID, err)
	}
}
