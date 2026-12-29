package orchestrator

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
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
			if config.BoolVal(o.cfg.Matrix.RegisterCommands, true) {
				if err := o.registerMatrixCommands(ctx, userID); err != nil {
					o.logger.Printf("Matrix command registration failed: %v", err)
				}
			}
		}

		since, _, err := o.store.GetKV(ctx, kvMatrixNextBatch)
		if err == nil && since != "" {
			o.matrixStarting.Store(false)
		}
		startedAt := time.Now()
		if err == nil {
			err = o.matrix.RunSyncLoopWithHandoff(ctx, since, func(nextBatch string) error {
				saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				if err := o.store.SetKV(saveCtx, kvMatrixNextBatch, nextBatch); err != nil {
					return err
				}
				o.matrixStarting.Store(false)
				return nil
			}, func(evCtx context.Context, msg matrix.IncomingMessage) error {
				if err := evCtx.Err(); err != nil {
					return err
				}
				cmdCtx, cancel := context.WithTimeout(evCtx, 3*time.Minute)
				defer cancel()
				if err := o.handleMatrixMessage(cmdCtx, msg); err != nil {
					return err
				}
				return cmdCtx.Err()
			})
		}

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
	if err := o.handleMatrixMessage(ctx, msg); err != nil {
		o.logger.Printf("handle Matrix event %s: %v", msg.EventID, err)
	}
}

type matrixCommandContextKey struct{}

func matrixCommandKey(ctx context.Context) string {
	key, _ := ctx.Value(matrixCommandContextKey{}).(string)
	return key
}

func matrixCommandReply(ctx context.Context) context.Context {
	if key := matrixCommandKey(ctx); key != "" {
		return matrix.WithSendTransaction(ctx, "deardev-command-"+base64.RawURLEncoding.EncodeToString([]byte(key)))
	}
	return ctx
}

func (o *Orchestrator) handleMatrixMessage(ctx context.Context, msg matrix.IncomingMessage) error {
	if !msg.IsCommand || o.matrix == nil || msg.EventID == "" {
		return o.dispatchMatrixMessage(ctx, msg)
	}
	o.matrixCommandMu.Lock()
	defer o.matrixCommandMu.Unlock()
	key := "matrix:command:" + o.matrix.RoomID() + "\x00" + msg.EventID
	_, completed, err := o.store.GetKV(ctx, key+":complete")
	if err != nil || completed {
		return err
	}
	ctx = context.WithValue(ctx, matrixCommandContextKey{}, key)
	effect, _, err := o.store.GetKV(ctx, key)
	if err != nil {
		return err
	}
	if effect == "closed" {
		if err := o.sendCommandReaction(ctx, msg.EventID, "🔒"); err != nil {
			return err
		}
	} else if err := o.dispatchMatrixMessage(ctx, msg); err != nil {
		return err
	}
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return o.store.SetKV(saveCtx, key+":complete", "1")
}

func (o *Orchestrator) dispatchMatrixMessage(ctx context.Context, msg matrix.IncomingMessage) (dispatchErr error) {
	if msg.PollVote != nil {
		return o.handlePollVote(ctx, msg)
	}
	if handled, err := o.routeMX(ctx, msg); handled || err != nil {
		return err
	}
	task, issue, err := o.matrixContext(ctx, msg)
	reply := func(plain, html string) {
		sendCtx := matrixCommandReply(ctx)
		if task != nil {
			dispatchErr = o.sendTaskMessage(sendCtx, task, msg.EventID, plain, html)
		} else if o.matrix != nil {
			_, dispatchErr = o.matrix.SendInThread(sendCtx, "", "", plain, html)
		}
	}

	reportError := func(err error) {
		o.react(ctx, msg.EventID, "❌")
		reply("❌ "+err.Error(), "❌ "+matrix.EscapeHTML(err.Error()))
	}
	if err != nil {
		return err
	}
	if task != nil && !msg.IsCommand && msg.UnsupportedReason == "" && msg.EventID != "" && o.matrix != nil {
		if err := o.store.SaveMatrixRef(ctx, o.matrix.RoomID(), msg.EventID, "task", task.ID); err != nil {
			return err
		}
	}
	if msg.UnsupportedReason != "" {
		if task == nil {
			return dispatchErr
		}
		if msg.Stale && msg.EventID != "" {
			claimed, claimErr := o.store.ClaimKV(ctx, "matrix:stale_ev:"+msg.EventID, task.ID)
			if claimErr != nil {
				return claimErr
			}
			if !claimed {
				return dispatchErr
			}
		}
		o.react(ctx, msg.EventID, "⚠️")
		reply("⚠️ "+msg.UnsupportedReason, "⚠️ "+matrix.EscapeHTML(msg.UnsupportedReason))
		return dispatchErr
	}
	if msg.Stale {
		if msg.IsCommand {
			return o.sendCommandReaction(ctx, msg.EventID, "❌")
		}
		if task == nil {
			return dispatchErr
		}
		if msg.EventID != "" {
			claimed, claimErr := o.store.ClaimKV(ctx, "matrix:stale_ev:"+msg.EventID, task.ID)
			if claimErr != nil {
				return claimErr
			}
			if !claimed {
				return dispatchErr
			}
		}
		if task.Status != store.StatusWaiting {
			o.react(ctx, msg.EventID, "❌")
			reply("Message arrived while deardev was offline and was not delivered; please resend if still needed.", "")
			return dispatchErr
		}
		if handled, err := o.handleTaskPollText(ctx, task, msg); handled || err != nil {
			return err
		}
		if _, err := o.AppendTask(withMatrixSource(ctx, msg.EventID), task.ID, ipc.SupplementRequest{Content: msg.Body}); err != nil {
			reportError(err)
		}
		return dispatchErr
	}
	if !msg.IsCommand {
		if task == nil {
			return dispatchErr
		}
		if handled, err := o.handleTaskPollText(ctx, task, msg); handled || err != nil {
			return err
		}
		if _, err := o.AppendTask(withMatrixSource(ctx, msg.EventID), task.ID, ipc.SupplementRequest{Content: msg.Body}); err != nil {
			reportError(err)
		}
		return dispatchErr
	}
	cmd, ok := msg.CommandInContext(task != nil, issue != "")
	if !ok {
		return dispatchErr
	}
	if task == nil && o.matrix != nil && (cmd.Kind == matrix.CmdTask || cmd.Kind == matrix.CmdDisconnect) {
		if id, ok := parseMXShortID(cmd.Target); ok {
			if err := o.handleMainRoomMXCommand(ctx, id, cmd.Kind, msg.EventID); err != nil {
				if !errors.Is(err, ipc.ErrNotFound) {
					return err
				}
				reportError(err)
			}
			return dispatchErr
		}
	}

	if err := o.applyMatrixContext(ctx, &cmd, task, issue); err != nil {
		reportError(err)
		return dispatchErr
	}

	inTaskContext := task != nil
	var action *ipc.ActionResponse
	var reaction string
	if key := matrixCommandKey(ctx); key != "" {
		taskID, applied, err := o.store.GetKV(ctx, key)
		if err != nil {
			return err
		}
		if applied {
			if (cmd.Kind == matrix.CmdFresh || cmd.Kind == matrix.CmdSteer) && !inTaskContext {
				task, err = o.store.GetTask(ctx, taskID)
				if err != nil {
					return err
				}
				if cmd.Kind == matrix.CmdSteer {
					reply(fmt.Sprintf("Resuming %s with steer instruction", taskTag(task)), "")
				} else {
					reply(fmt.Sprintf("Queued %s with %s", taskTag(task), task.Agent), "")
				}
			}
			return dispatchErr
		}
	}
	sourceCtx := withMatrixSource(ctx, msg.EventID)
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
		if errors.Is(err, errMatrixIssueReply) {
			return err
		}
	case matrix.CmdRun:
		var target forgejo.ParsedTarget
		target, err = forgejo.ParseIssueTarget(cmd.Target)
		if err == nil {
			_, err = o.RunTask(sourceCtx, ipc.RunTaskRequest{
				Repo: target.Repo, IssueNumber: target.IssueNumber, Agent: cmd.Agent,
				Model: cmd.Model, Note: target.NoteWithCommentFocus(cmd.Note), AutoShutdown: cmd.AutoShutdown,
			})
		}
	case matrix.CmdNew:
		_, err = o.NewTask(sourceCtx, ipc.NewTaskRequest{
			Repo: cmd.Target, Goal: cmd.Note, Agent: cmd.Agent, Model: cmd.Model, AutoShutdown: cmd.AutoShutdown,
		})
	case matrix.CmdTask:
		var det *ipc.TaskDetailResponse
		det, err = o.TaskDetail(ctx, cmd.Target)
		if err == nil {
			task = det.Task
			reply(formatTaskDetailMessage(det))
		}
	case matrix.CmdDisconnect:
		err = errors.New("use !disconnect <cN> in the main room to close a standalone connection")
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
		action, err = o.executeMatrixControl(ctx, false, func() (*ipc.ActionResponse, error) {
			return o.SteerTask(sourceCtx, cmd.Target, cmd.Note)
		})
	case matrix.CmdFresh:
		action, err = o.FreshTask(sourceCtx, cmd.Target, ipc.FreshRequest{Agent: cmd.Agent, Model: cmd.Model, Note: cmd.Note})
	case matrix.CmdStop:
		reaction = "🛑"
		action, err = o.executeMatrixControl(ctx, true, func() (*ipc.ActionResponse, error) {
			return o.StopTask(ctx, cmd.Target)
		})
	case matrix.CmdClean:
		reaction = "🧹"
		action, err = o.executeMatrixControl(ctx, false, func() (*ipc.ActionResponse, error) {
			return o.CleanupTask(ctx, cmd.Target)
		})
	case matrix.CmdShutdown:
		if cmd.ShutdownAfter && cmd.Target == "" {
			reportError(errors.New("usage: !shutdown after <task-id or connection short ID>"))
			return dispatchErr
		}
		req := ipc.ShutdownRequest{
			WhenIdle: cmd.ShutdownWhenIdle, Cancel: cmd.ShutdownCancel, Force: cmd.ShutdownForce,
			AfterTask: cmd.Target, Source: "matrix:" + msg.Sender,
		}
		if req.AfterTask == "" && !req.Cancel && !cmd.ShutdownNow && !req.Force && !req.WhenIdle {
			active, err := o.activeTaskDescriptions(ctx, "")
			if err != nil {
				reportError(err)
				return dispatchErr
			}
			req.WhenIdle = len(active) > 0
		}
		var resp *ipc.ShutdownResponse
		resp, err = o.executeMatrixShutdown(ctx, func() (*ipc.ShutdownResponse, error) { return o.Shutdown(ctx, req) })
		if err == nil {
			reply("⏻ "+resp.Message, "⏻ "+matrix.EscapeHTML(resp.Message))
		}
	}
	if err != nil {
		reportError(err)
		return dispatchErr
	}
	if reaction != "" {
		if err := o.sendCommandReaction(ctx, msg.EventID, reaction); err != nil {
			return err
		}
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
	return dispatchErr
}

func (o *Orchestrator) handleMainRoomMXCommand(ctx context.Context, id int64, kind matrix.CommandKind, eventID string) error {
	if err := o.lockMX(ctx); err != nil {
		return err
	}
	defer o.unlockMX()
	c, err := o.store.GetMXConnectionByShortID(ctx, o.matrix.RoomID(), id)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: connection c%d is closed, expired, or unknown", ipc.ErrNotFound, id)
	}
	if err != nil {
		return err
	}
	if kind == matrix.CmdDisconnect {
		if _, err := o.mxClose(ctx, c, "🔒"); err != nil {
			return err
		}
		return o.sendCommandReaction(ctx, eventID, "🔒")
	}
	plain, html := formatMXConnectionDetail(o.mxSummary(c))
	_, err = o.matrix.SendInThread(matrixCommandReply(ctx), "", "", plain, html)
	return err
}

// A stop signal must not be replayed against a later turn. Other controls
// have durable or idempotent local effects and can retry before receiving a result.
func (o *Orchestrator) executeMatrixControl(ctx context.Context, stop bool, apply func() (*ipc.ActionResponse, error)) (*ipc.ActionResponse, error) {
	key := matrixCommandKey(ctx)
	if key == "" {
		return apply()
	}
	key += ":action"
	raw, found, err := o.store.GetKV(ctx, key)
	if err != nil {
		return nil, err
	}
	if found {
		if raw == "pending" {
			return nil, errors.New("The previous stop command was interrupted. Check task status before retrying.")
		}
		var action *ipc.ActionResponse
		err := json.Unmarshal([]byte(raw), &action)
		return action, err
	}
	if stop {
		if err := o.store.SetKV(ctx, key, "pending"); err != nil {
			return nil, err
		}
	}
	action, err := apply()
	if err != nil {
		return nil, err
	}
	rawResult, err := json.Marshal(action)
	if err != nil {
		return nil, err
	}
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return action, o.store.SetKV(saveCtx, key, string(rawResult))
}

// A power request is deliberately at-most-once. After a crash an uncertain
// shutdown must be requested again explicitly.
func (o *Orchestrator) executeMatrixShutdown(ctx context.Context, apply func() (*ipc.ShutdownResponse, error)) (*ipc.ShutdownResponse, error) {
	key := matrixCommandKey(ctx)
	if key == "" {
		return apply()
	}
	key += ":power"
	result, found, err := o.store.GetKV(ctx, key)
	if err != nil {
		return nil, err
	}
	if found {
		var response ipc.ShutdownResponse
		return &response, json.Unmarshal([]byte(result), &response)
	}
	uncertain, err := json.Marshal(ipc.ShutdownResponse{Message: "The previous shutdown request was interrupted. Check status before requesting shutdown again."})
	if err != nil {
		return nil, err
	}
	if err := o.store.SetKV(ctx, key, string(uncertain)); err != nil {
		return nil, err
	}
	resp, err := apply()
	if err != nil {
		return nil, err
	}
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	resultJSON, err := json.Marshal(resp)
	if err != nil {
		return nil, err
	}
	return resp, o.store.SetKV(saveCtx, key, string(resultJSON))
}

func (o *Orchestrator) sendCommandReaction(ctx context.Context, eventID, emoji string) error {
	if o.matrix == nil || eventID == "" {
		return nil
	}
	txn := "deardev-command-reaction-" + base64.RawURLEncoding.EncodeToString([]byte(eventID+emoji))
	_, err := o.matrix.SendReactionWithTransaction(ctx, eventID, emoji, txn)
	return err
}

func (o *Orchestrator) react(ctx context.Context, eventID, reaction string) {
	if o.matrix == nil || eventID == "" {
		return
	}
	if _, err := o.matrix.SendReaction(ctx, eventID, reaction); err != nil {
		o.logger.Printf("react to Matrix event %s: %v", eventID, err)
	}
}

func (o *Orchestrator) registerMatrixCommands(ctx context.Context, userID string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	key := "matrix:command_state_keys:" + o.matrix.RoomID() + ":" + userID
	var previous []string
	raw, found, err := o.store.GetKV(ctx, key)
	if err != nil {
		return err
	}
	if found {
		if err := json.Unmarshal([]byte(raw), &previous); err != nil {
			return fmt.Errorf("decode registered Matrix command keys: %w", err)
		}
	}
	var repos []string
	for _, repo := range o.cfg.Repos {
		repos = append(repos, repo.Name, repo.Alias)
	}
	registered, syncErr := o.matrix.SyncBotCommands(ctx, matrix.BotCommands(repos), previous)
	value, err := json.Marshal(registered)
	if err != nil {
		return errors.Join(syncErr, err)
	}
	if raw != string(value) {
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err = o.store.SetKV(saveCtx, key, string(value))
	}
	return errors.Join(syncErr, err)
}
