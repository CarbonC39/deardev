package orchestrator

import (
	"context"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"errors"
	"fmt"
	"strings"
	"time"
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
		err := o.matrix.RunSyncLoop(ctx, since, func(nextBatch string) {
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

// HandleMatrixMessage parses and executes a single Matrix ops command.
func (o *Orchestrator) HandleMatrixMessage(ctx context.Context, msg matrix.IncomingMessage) {
	ref, err := o.matrixReplyRef(ctx, msg.ReplyToEventID)
	if err != nil {
		o.notifyMatrix(ctx, "❌ Reply lookup failed: "+err.Error(), "")
		return
	}
	cmd, ok := matrix.ParseCommandWithReply(msg.Body, ref != nil && (ref.Kind == "task" || ref.Kind == "issue"))
	if !ok {
		return
	}

	if err := o.applyMatrixReply(ctx, &cmd, ref); err != nil {
		o.notifyMatrix(ctx, "❌ "+err.Error(), "")
		return
	}
	switch cmd.Kind {
	case matrix.CmdIssue:
		if err := o.handleMatrixIssue(ctx, msg, cmd); err != nil {
			o.notifyMatrix(ctx, "❌ Issue: "+err.Error(), "")
		}
	case matrix.CmdRepo:
		if err := o.handleMatrixRepo(ctx, msg, cmd, ref); err != nil {
			o.notifyMatrix(ctx, "❌ Repo: "+err.Error(), "")
		}
	case matrix.CmdTemplate:
		reply, err := o.handleMatrixTemplate(ctx, cmd)
		if err != nil {
			reply = "❌ Template: " + err.Error()
		}
		o.notifyMatrix(ctx, reply, matrix.FormatPre(reply))
	case matrix.CmdConfig:
		reply, err := o.handleMatrixConfig(ctx, cmd)
		if err != nil {
			reply = "❌ Config: " + err.Error()
		}
		o.notifyMatrix(ctx, reply, matrix.FormatPre(reply))

	case matrix.CmdHelp:
		plain, html := matrix.HelpText()
		o.notifyMatrix(ctx, plain, html)

	case matrix.CmdUnknown:
		errText := cmd.Error
		if errText == "" {
			errText = "Unknown command. Send !help to see available commands."
		}
		o.notifyMatrix(ctx, "⚠️ "+errText, "⚠️ "+matrix.EscapeHTML(errText))

	case matrix.CmdStatus:
		st, err := o.Status(ctx)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Status failed: "+err.Error(), "")
			return
		}
		plain, html := formatStatusMessage(st)
		o.notifyMatrix(ctx, plain, html)

	case matrix.CmdTask:
		det, err := o.TaskDetail(ctx, cmd.Target)
		if err != nil {
			o.notifyMatrix(ctx, fmt.Sprintf("❌ Task %s: %v", cmd.Target, err), "")
			return
		}
		plain, html := formatTaskDetailMessage(det)
		o.notifyMatrixRef(ctx, plain, html, "task", det.Task.ID)

	case matrix.CmdLogs:
		logsResp, err := o.TaskLogs(ctx, cmd.Target, cmd.Lines)
		if err != nil {
			o.notifyMatrix(ctx, fmt.Sprintf("❌ Logs for %s: %v", cmd.Target, err), "")
			return
		}
		body := strings.Join(logsResp.Lines, "\n")
		if strings.TrimSpace(body) == "" {
			body = "(log is empty)"
		}
		plain := fmt.Sprintf("Logs for %s (last %d lines):\n%s", logsResp.TaskID, len(logsResp.Lines), body)
		html := fmt.Sprintf("%s (last %d lines):%s", matrix.FormatBold("Logs for "+logsResp.TaskID), len(logsResp.Lines), matrix.FormatPre(body))
		o.notifyMatrixRef(ctx, plain, html, "task", logsResp.TaskID)

	case matrix.CmdRun:
		ctx := o.pinRuntime(ctx)
		parsed, err := forgejo.ParseIssueTarget(cmd.Target)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Invalid target: "+err.Error(), "")
			return
		}
		resp, err := o.runTask(ctx, ipc.RunTaskRequest{
			Repo:         parsed.Repo,
			IssueNumber:  parsed.IssueNumber,
			CommentID:    parsed.CommentID,
			Agent:        cmd.Agent,
			Model:        cmd.Model,
			Template:     cmd.Template,
			Note:         cmd.Note,
			AllComments:  cmd.AllComments,
			AutoShutdown: cmd.AutoShutdown,
		}, dispatchOptions{matrix: true, allowTitleOnly: ref != nil && ref.Kind == "issue" && ref.Target == cmd.Target})
		if err != nil {
			o.notifyMatrix(ctx, "❌ Run failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "📥 "+resp.Message, "📥 "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdRework:
		resp, err := o.ReworkTask(ctx, cmd.Target, ipc.ReworkRequest{
			Fresh: cmd.Fresh,
			Agent: cmd.Agent,
			Model: cmd.Model,
			Note:  cmd.Note,
		})
		if err != nil {
			o.notifyMatrix(ctx, "❌ Rework failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "🔁 "+resp.Message, "🔁 "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdAppend:
		resp, err := o.AppendTask(ctx, cmd.Target, ipc.SupplementRequest{
			Content:   cmd.Note,
			AfterTurn: cmd.AfterTurn,
		})
		if err != nil {
			o.notifyMatrix(ctx, "❌ Append failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "➕ "+resp.Message, "➕ "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdSteer:
		resp, err := o.SteerTask(ctx, cmd.Target, cmd.Note)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Steer failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "🧭 "+resp.Message, "🧭 "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdStop:
		resp, err := o.StopTask(ctx, cmd.Target)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Stop failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "🛑 "+resp.Message, "🛑 "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdCleanup:
		resp, err := o.CleanupTask(ctx, cmd.Target)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Cleanup failed: "+err.Error(), "")
			return
		}
		o.notifyMatrixRef(ctx, "🧹 "+resp.Message, "🧹 "+matrix.EscapeHTML(resp.Message), "task", resp.TaskID)

	case matrix.CmdShutdown:
		req := ipc.ShutdownRequest{
			WhenIdle:  cmd.ShutdownWhenIdle,
			Cancel:    cmd.ShutdownCancel,
			Force:     cmd.ShutdownForce,
			AfterTask: cmd.Target,
			Source:    "matrix:" + msg.Sender,
		}
		if req.AfterTask == "" && !cmd.ShutdownCancel && !cmd.ShutdownNow && !cmd.ShutdownForce && !cmd.ShutdownWhenIdle {
			active, _ := o.store.ListActiveTasks(ctx)
			if len(active) > 0 {
				req.WhenIdle = true
			}
		}
		resp, err := o.Shutdown(ctx, req)
		if err != nil {
			o.notifyMatrix(ctx, "❌ Shutdown error: "+err.Error(), "")
			return
		}
		icon := "⏻ "
		if resp.Busy && !resp.ArmedWhenIdle {
			icon = "⏸️ "
		}
		o.notifyMatrix(ctx, icon+resp.Message, icon+matrix.EscapeHTML(resp.Message))
	}
}

// =============================================================================
// ipc.Handler Implementation (Shared by Local CLI and Matrix Bot)
// =============================================================================
