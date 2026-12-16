package orchestrator

import (
	"context"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

func (o *Orchestrator) matrixRoomID() string {
	if o.matrix != nil {
		return o.matrix.RoomID()
	}
	return o.state.Load().Config.Matrix.RoomID
}

func (o *Orchestrator) matrixReplyRef(ctx context.Context, eventID string) (*store.MatrixRef, error) {
	if eventID == "" {
		return nil, nil
	}
	ref, err := o.store.GetMatrixRef(ctx, o.matrixRoomID(), eventID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return ref, err
}

func (o *Orchestrator) applyMatrixReply(ctx context.Context, cmd *matrix.Command, ref *store.MatrixRef) error {
	switch cmd.Kind {
	case matrix.CmdLogs, matrix.CmdTask, matrix.CmdAppend, matrix.CmdSteer, matrix.CmdRework, matrix.CmdStop, matrix.CmdCleanup:
		if ref == nil || ref.Kind != "task" {
			if cmd.Target == "" {
				return errors.New("provide a task ID or reply to a task message")
			}
			return nil
		}
		if cmd.Target != "" {
			t, err := o.resolveTask(ctx, cmd.Target)
			if err != nil || t.ID != ref.Target {
				return fmt.Errorf("task %q conflicts with replied task %s", cmd.Target, ref.Target)
			}
		}
		cmd.Target = ref.Target
	case matrix.CmdRun:
		if cmd.Target == "" {
			if ref == nil || ref.Kind != "issue" {
				return errors.New("provide an issue target or reply to an issue card")
			}
			cmd.Target = ref.Target
		}
	}
	return nil
}

func (o *Orchestrator) handleMatrixIssue(ctx context.Context, msg matrix.IncomingMessage, cmd matrix.Command) error {
	if msg.EventID == "" {
		return errors.New("missing Matrix event ID")
	}
	key := "matrix:issue_ev:" + msg.EventID
	if status, found, err := o.store.GetKV(ctx, key); err != nil {
		return err
	} else if found && !strings.HasPrefix(status, "failed:") {
		return fmt.Errorf("event already handled (%s)", status)
	}
	if o.forgejo == nil {
		return errors.New("Forgejo client is not configured")
	}
	ctx = o.pinRuntime(ctx)
	repoCfg, ok := o.runtime(ctx).Config.ResolveRepo(cmd.Target)
	if !ok {
		return fmt.Errorf("unknown or ambiguous repository %q", cmd.Target)
	}
	owner, repo, ok := splitOwnerRepo(repoCfg.Name)
	if !ok {
		return fmt.Errorf("invalid repository name %q", repoCfg.Name)
	}
	claimed, err := o.store.ClaimKV(ctx, key, "pending")
	if err != nil {
		return err
	}
	if !claimed {
		status, _, err := o.store.GetKV(ctx, key)
		if err != nil {
			return err
		}
		if !strings.HasPrefix(status, "failed:") {
			return fmt.Errorf("event already handled (%s)", status)
		}
		if err := o.store.SetKV(ctx, key, "pending"); err != nil {
			return err
		}
	}
	issue, err := o.forgejo.CreateIssue(ctx, owner, repo, cmd.Title, cmd.Note, nil)
	if err != nil {
		var apiErr *forgejo.APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode >= 400 && apiErr.StatusCode < 500 {
			_ = o.store.SetKV(context.WithoutCancel(ctx), key, fmt.Sprintf("failed:%d", apiErr.StatusCode))
			return err
		}
		return fmt.Errorf("creation pending confirmation: %w", err)
	}
	target := fmt.Sprintf("%s#%d", repoCfg.Name, issue.Number)
	if err := o.store.SetKV(context.WithoutCancel(ctx), key, "created:"+target); err != nil {
		return fmt.Errorf("created %s but could not record the result: %w", target, err)
	}
	var plain, html strings.Builder
	fmt.Fprintf(&plain, "📌 Created %s: %s", target, cmd.Title)
	fmt.Fprintf(&html, "📌 <strong>Created</strong> <code>%s</code>: %s", matrix.EscapeHTML(target), matrix.EscapeHTML(cmd.Title))
	if issue.HTMLURL != "" {
		fmt.Fprintf(&plain, "\n%s", issue.HTMLURL)
		fmt.Fprintf(&html, "<br>%s", matrix.FormatLink(issue.HTMLURL, issue.HTMLURL))
	}
	if cmd.RunIssue {
		resp, err := o.runTask(ctx, ipc.RunTaskRequest{Repo: repoCfg.Name, IssueNumber: issue.Number}, dispatchOptions{allowTitleOnly: true})
		if err == nil {
			saveErr := o.store.SetKV(context.WithoutCancel(ctx), key, "dispatched:"+target)
			plain.WriteString("\n📥 " + resp.Message)
			html.WriteString("<br>📥 " + matrix.EscapeHTML(resp.Message))
			o.notifyMatrixRef(ctx, plain.String(), html.String(), "task", resp.TaskID)
			return saveErr
		}
		plain.WriteString("\n⚠️ Dispatch failed: " + err.Error())
		html.WriteString("<br>⚠️ Dispatch failed: " + matrix.EscapeHTML(err.Error()))
	}
	plain.WriteString("\nReply `!run [-- 附言]` to dispatch.")
	html.WriteString("<br>Reply <code>!run [-- 附言]</code> to dispatch.")
	o.notifyMatrixRef(ctx, plain.String(), html.String(), "issue", target)
	return nil
}
