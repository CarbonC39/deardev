package orchestrator

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func (o *Orchestrator) ensureTaskThread(ctx context.Context, t *store.Task) error {
	if o.matrix == nil || t.MatrixThreadID != "" {
		return nil
	}
	o.threadMu.Lock()
	defer o.threadMu.Unlock()
	latest, err := o.store.GetTask(ctx, t.ID)
	if err != nil {
		return err
	}
	if latest.MatrixThreadID != "" {
		t.MatrixThreadID = latest.MatrixThreadID
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	heading := "📋 Task " + taskTag(t)
	summary := truncateString(strings.TrimSpace(t.IssueTitle), 140)
	agentMeta := t.Agent
	if t.Model != "" {
		agentMeta += " / " + t.Model
	}
	var plain, html strings.Builder
	plain.WriteString(heading)
	html.WriteString(matrix.FormatBold(heading))
	if summary != "" {
		fmt.Fprintf(&plain, "\n%s", summary)
		html.WriteString("<br>" + matrix.EscapeHTML(summary))
	}
	metaPlain := t.Repo
	metaHTML := matrix.FormatCode(t.Repo)
	if agentMeta != "" {
		metaPlain += " · " + agentMeta
		metaHTML += " · " + matrix.FormatCode(agentMeta)
	}
	if t.Branch != "" {
		metaPlain += " · " + t.Branch
		metaHTML += " · " + matrix.FormatCode(t.Branch)
	}
	fmt.Fprintf(&plain, "\n%s", metaPlain)
	html.WriteString("<br>" + metaHTML)
	if t.IssueURL != "" {
		label := fmt.Sprintf("Issue #%d", t.IssueNumber)
		fmt.Fprintf(&plain, "\n🔗 %s: %s", label, t.IssueURL)
		html.WriteString("<br>🔗 " + matrix.FormatLink(t.IssueURL, label))
	}
	const hint = "💬 Open this thread to follow progress and reply directly"
	plain.WriteString("\n" + hint)
	html.WriteString("<br><em>" + matrix.EscapeHTML(hint) + "</em>")
	event, err := o.matrix.SendHTML(ctx, plain.String(), html.String())
	if err != nil {
		return err
	}
	if event == "" {
		return errors.New("Matrix returned an empty task card event ID")
	}
	ctx, persistCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer persistCancel()
	o.taskMu.Lock()
	err = o.store.SetTaskMatrixThread(ctx, t.ID, event)
	o.taskMu.Unlock()
	if err != nil {
		return err
	}
	t.MatrixThreadID = event
	return o.store.SaveMatrixRef(ctx, o.matrix.RoomID(), event, "task", t.ID)
}

func (o *Orchestrator) sendTaskMessage(ctx context.Context, t *store.Task, replyTo, plain, html string) error {
	return o.sendTaskMentionMessage(ctx, t, replyTo, plain, html, nil)
}

func (o *Orchestrator) sendTaskMentionMessage(ctx context.Context, t *store.Task, replyTo, plain, html string, mentions []string) error {
	if o.matrix == nil {
		return nil
	}
	if err := o.ensureTaskThread(ctx, t); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	event, err := o.matrix.SendInThreadMention(ctx, t.MatrixThreadID, replyTo, plain, html, mentions)
	if err == nil && event != "" {
		if refErr := o.store.SaveMatrixRef(ctx, o.matrix.RoomID(), event, "task", t.ID); refErr != nil {
			o.logger.Printf("save Matrix reply reference for %s: %v", t.ID, refErr)
		}
	}
	return err
}

func (o *Orchestrator) notifyTask(ctx context.Context, t *store.Task, plain, html string) {
	if err := o.sendTaskMessage(context.WithoutCancel(ctx), t, "", plain, html); err != nil {
		o.logger.Printf("send Matrix message for %s: %v", t.ID, err)
	}
}

func (o *Orchestrator) notifyTaskMention(ctx context.Context, t *store.Task, plain, html string) {
	if err := o.sendTaskMentionMessage(context.WithoutCancel(ctx), t, "", plain, html, o.primaryMentionUsers()); err != nil {
		o.logger.Printf("send Matrix message for %s: %v", t.ID, err)
	}
}

func (o *Orchestrator) matrixContext(ctx context.Context, msg matrix.IncomingMessage) (*store.Task, string, error) {
	var t *store.Task
	if msg.ThreadRootID != "" {
		var err error
		t, err = o.store.GetTaskByMatrixThread(ctx, msg.ThreadRootID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, "", err
		}
	}
	if msg.ReplyToEventID == "" || o.matrix == nil {
		return t, "", nil
	}
	ref, err := o.store.GetMatrixRef(ctx, o.matrix.RoomID(), msg.ReplyToEventID)
	if errors.Is(err, sql.ErrNoRows) {
		return t, "", nil
	}
	if err != nil {
		return t, "", err
	}
	if ref.Kind == "issue" {
		return t, ref.Target, nil
	}
	if t == nil && ref.Kind == "task" {
		t, err = o.store.GetTask(ctx, ref.Target)
		return t, "", err
	}
	return t, "", nil
}

func (o *Orchestrator) applyMatrixContext(ctx context.Context, cmd *matrix.Command, t *store.Task, issue string) error {
	switch cmd.Kind {
	case matrix.CmdLogs, matrix.CmdTask, matrix.CmdSteer, matrix.CmdFresh, matrix.CmdStop, matrix.CmdClean:
		if t == nil {
			return nil
		}
		if cmd.Target != "" {
			target, err := o.resolveTask(ctx, cmd.Target)
			if err != nil || target.ID != t.ID {
				return fmt.Errorf("task %q differs from the task in this thread", cmd.Target)
			}
		}
		cmd.Target = t.ID
	case matrix.CmdRun:
		if cmd.Target == "" {
			cmd.Target = issue
		}
	}
	return nil
}

var errMatrixIssueReply = errors.New("send Matrix issue reply")

func (o *Orchestrator) handleMatrixIssue(ctx context.Context, msg matrix.IncomingMessage, cmd matrix.Command, task *store.Task) error {
	if msg.EventID == "" {
		return errors.New("missing Matrix event ID")
	}
	key := "matrix:issue_ev:" + o.matrix.RoomID() + "\x00" + msg.EventID
	status, found, err := o.store.GetKV(ctx, key)
	if err != nil {
		return err
	}
	if !found {
		// Keep receipts written by versions that only supported one ops room.
		status, _, err = o.store.GetKV(ctx, "matrix:issue_ev:"+msg.EventID)
		if err != nil {
			return err
		}
	}
	if strings.HasPrefix(status, "dispatched:") {
		return nil
	}
	if status == "pending" {
		return errors.New("Issue creation is pending confirmation. Check Forgejo before retrying.")
	}
	var target, issueURL string
	if created, ok := strings.CutPrefix(status, "created:"); ok {
		target, issueURL, _ = strings.Cut(created, "\n")
	} else {
		target, issueURL, err = o.createMatrixIssue(ctx, cmd, key, found)
		if err != nil {
			return err
		}
	}

	var plain, html strings.Builder
	fmt.Fprintf(&plain, "📌 Created %s: %s", target, cmd.Title)
	fmt.Fprintf(&html, "📌 <strong>Created</strong> <code>%s</code>: %s", matrix.EscapeHTML(target), matrix.EscapeHTML(cmd.Title))
	if issueURL != "" {
		fmt.Fprintf(&plain, "\n🔗 %s", issueURL)
		fmt.Fprintf(&html, "<br>🔗 %s", matrix.FormatLink(issueURL, issueURL))
	}
	if cmd.RunIssue {
		if commandKey := matrixCommandKey(ctx); commandKey != "" {
			if _, applied, err := o.store.GetKV(ctx, commandKey); err != nil || applied {
				return err
			}
		}
		parsed, err := forgejo.ParseIssueTarget(target)
		if err != nil {
			return err
		}
		_, err = o.RunTask(withMatrixSource(ctx, msg.EventID), ipc.RunTaskRequest{Repo: parsed.Repo, IssueNumber: parsed.IssueNumber})
		if err == nil {
			return o.store.SetKV(context.WithoutCancel(ctx), key, "dispatched:"+target)
		}
		plain.WriteString("\n⚠️ Auto-start failed: " + err.Error())
		html.WriteString("<br>⚠️ Auto-start failed: " + matrix.EscapeHTML(err.Error()))
	}
	plain.WriteString("\nReply with !run to start an agent.")
	html.WriteString("<br>Reply with <code>!run</code> to start an agent.")
	var thread string
	if task != nil {
		thread = task.MatrixThreadID
	}
	eventID, err := o.matrix.SendInThread(matrixCommandReply(ctx), thread, msg.EventID, plain.String(), html.String())
	if err == nil {
		err = o.store.SaveMatrixRef(ctx, o.matrix.RoomID(), eventID, "issue", target)
	}
	if err != nil {
		return errors.Join(errMatrixIssueReply, err)
	}
	return nil
}

func (o *Orchestrator) createMatrixIssue(ctx context.Context, cmd matrix.Command, key string, retry bool) (string, string, error) {
	if o.forgejo == nil {
		return "", "", errors.New("Forgejo client is not configured")
	}
	repoCfg, err := o.resolveRepo(ctx, cmd.Target, false)
	repoName := strings.TrimSpace(cmd.Target)
	switch {
	case err == nil:
		repoName = repoCfg.Name
	case errors.Is(err, errRepoNotFound):
		owner, repo, ok := safeOwnerRepo(repoName)
		if !ok {
			return "", "", err
		}
		info, err := o.forgejo.GetRepo(ctx, owner, repo)
		if err != nil {
			return "", "", fmt.Errorf("look up repository %s: %w", repoName, err)
		}
		if info.FullName != "" {
			if _, _, ok := safeOwnerRepo(info.FullName); !ok {
				return "", "", fmt.Errorf("Forgejo returned an invalid repository name %q", info.FullName)
			}
			repoName = info.FullName
		}
	default:
		return "", "", err
	}
	owner, repo, ok := splitOwnerRepo(repoName)
	if !ok {
		return "", "", fmt.Errorf("invalid repository name %q", repoName)
	}
	if retry {
		if err := o.store.SetKV(ctx, key, "pending"); err != nil {
			return "", "", err
		}
	} else {
		claimed, err := o.store.ClaimKV(ctx, key, "pending")
		if err != nil {
			return "", "", err
		}
		if !claimed {
			return "", "", errors.New("Issue creation is pending confirmation. Check Forgejo before retrying.")
		}
	}
	issue, err := o.forgejo.CreateIssue(ctx, owner, repo, cmd.Title, cmd.Note, nil)
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err != nil {
		var apiErr *forgejo.APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode >= 400 && apiErr.StatusCode < 500 {
			return "", "", errors.Join(err, o.store.SetKV(saveCtx, key, fmt.Sprintf("failed:%d", apiErr.StatusCode)))
		}
		return "", "", fmt.Errorf("creation pending confirmation: %w", err)
	}
	target := fmt.Sprintf("%s#%d", repoName, issue.Number)
	if err := o.store.SetKV(saveCtx, key, "created:"+target+"\n"+issue.HTMLURL); err != nil {
		return "", "", fmt.Errorf("created %s but could not record the result: %w", target, err)
	}
	return target, issue.HTMLURL, nil
}
