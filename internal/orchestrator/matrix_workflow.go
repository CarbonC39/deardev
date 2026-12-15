package orchestrator

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"forge.lomia.uk/CarbonC/deardev/internal/config"
	"forge.lomia.uk/CarbonC/deardev/internal/forgejo"
	"forge.lomia.uk/CarbonC/deardev/internal/ipc"
	"forge.lomia.uk/CarbonC/deardev/internal/matrix"
	"forge.lomia.uk/CarbonC/deardev/internal/store"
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

type mergedPRState struct {
	PRNumber      int    `json:"pr_number"`
	SyncDone      bool   `json:"sync_done"`
	SyncResult    string `json:"sync_result,omitempty"`
	CleanupDone   bool   `json:"cleanup_done"`
	CleanupResult string `json:"cleanup_result,omitempty"`
	Notified      bool   `json:"notified"`
	Attempts      int    `json:"attempts"`
}

const maxMergedPRAttempts = 5

func (o *Orchestrator) handleMergedPR(ctx context.Context, repo config.RepoConfig, t *store.Task, pr *forgejo.PullRequest) {
	number := strconv.Itoa(t.PRNumber)
	mergedKey := kvPRMergedPref + t.ID
	stateKey := mergedKey + ":state"
	if doneNum, ok, err := o.store.GetKV(ctx, mergedKey); err != nil {
		o.logger.Printf("read merged PR marker for %s: %v", t.ID, err)
		return
	} else if ok && doneNum == number {
		return
	}
	var st mergedPRState
	if raw, ok, err := o.store.GetKV(ctx, stateKey); err == nil && ok {
		var parsed mergedPRState
		if json.Unmarshal([]byte(raw), &parsed) == nil && parsed.PRNumber == t.PRNumber {
			st = parsed
		}
	}
	if st.PRNumber != t.PRNumber {
		st = mergedPRState{PRNumber: t.PRNumber}
	}
	st.Attempts++

	cfg := o.runtime(ctx).Config.Forgejo
	if !st.SyncDone {
		if cfg.AutoSyncMerged == nil || *cfg.AutoSyncMerged {
			base := pr.Base.Ref
			if base == "" {
				base = t.BaseBranch
			}
			if base == "" {
				base = repo.DefaultBase
			}
			switch {
			case repo.LocalPath == "":
				st.SyncResult = "skipped (no local repo)"
				st.SyncDone = true
			case base == "":
				st.SyncResult = "skipped (no base branch)"
				st.SyncDone = true
			default:
				res, err := o.worktree.SyncMergedBase(ctx, repo.LocalPath, base)
				if err != nil {
					o.logger.Printf("sync merged base for %s: %v", t.ID, err)
					st.SyncResult = "failed (see daemon log)"
				} else {
					st.SyncResult = res
					st.SyncDone = true
				}
			}
		} else {
			st.SyncResult = "disabled"
			st.SyncDone = true
		}
	}

	if !st.CleanupDone {
		if cfg.AutoCleanupMerged == nil || *cfg.AutoCleanupMerged {
			res, done := o.cleanupMergedWorktree(ctx, t)
			st.CleanupResult = res
			st.CleanupDone = done
		} else {
			st.CleanupResult = "disabled"
			st.CleanupDone = true
		}
	}

	finished := (st.SyncDone && st.CleanupDone) || st.Attempts >= maxMergedPRAttempts
	if finished {
		claimed, err := o.store.MarkPRMerged(context.WithoutCancel(ctx), mergedKey, kvPRClosedPref+t.ID, number)
		if err != nil {
			o.logger.Printf("record merged PR for %s: %v", t.ID, err)
			return
		}
		if !claimed {
			return
		}
		tag := taskTag(t)
		plain := fmt.Sprintf("✅ [%s] PR #%d merged · sync: %s · worktree: %s", tag, t.PRNumber, st.SyncResult, st.CleanupResult)
		prHTML := fmt.Sprintf("PR #%d", t.PRNumber)
		if t.PRURL != "" {
			prHTML = matrix.FormatLink(t.PRURL, prHTML)
		}
		html := fmt.Sprintf("✅ <strong>[%s]</strong> %s merged · sync: %s · worktree: %s",
			matrix.EscapeHTML(tag), prHTML, matrix.EscapeHTML(st.SyncResult), matrix.EscapeHTML(st.CleanupResult))
		o.notifyMatrixRef(ctx, plain, html, "task", t.ID)
		return
	}

	if data, err := json.Marshal(st); err == nil {
		if err := o.store.SetKV(context.WithoutCancel(ctx), stateKey, string(data)); err != nil {
			o.logger.Printf("save merged PR retry state for %s: %v", t.ID, err)
		}
	}
}

func (o *Orchestrator) cleanupMergedWorktree(ctx context.Context, t *store.Task) (string, bool) {
	if t.WorktreePath == "" {
		return "skipped (no worktree)", true
	}
	if o.isTaskBusy(ctx, t.ID) || !o.reserveCleaning(ctx, t.ID) {
		return "skipped (task busy)", false
	}
	defer o.releaseCleaning(t.ID)
	current, err := o.store.GetTask(ctx, t.ID)
	if err != nil || current.PRNumber != t.PRNumber || current.Status != store.StatusReview {
		return "skipped (task changed)", true
	}
	repo, ok := o.runtime(ctx).Config.ResolveRepo(t.Repo)
	if !ok || repo.LocalPath == "" {
		return "skipped (no local repo)", true
	}
	if _, err := os.Lstat(current.WorktreePath); errors.Is(err, os.ErrNotExist) {
		return "skipped (worktree missing)", true
	} else if err != nil {
		return "skipped (cannot inspect worktree)", false
	}
	uncommitted, ignored, err := o.worktree.HasProtectedChanges(ctx, current.WorktreePath)
	if err != nil {
		return "skipped (cannot inspect worktree)", false
	}
	if uncommitted {
		return "skipped (uncommitted changes)", true
	}
	if ignored {
		return "skipped (ignored files present)", true
	}
	if err := o.worktree.RemoveWorktree(ctx, repo.LocalPath, current.WorktreePath); err != nil {
		o.logger.Printf("remove merged worktree for %s: %v", t.ID, err)
		return "failed (see daemon log)", false
	}
	current.Status = store.StatusCleaned
	if err := o.store.UpsertTask(context.WithoutCancel(ctx), current); err != nil {
		o.logger.Printf("record cleaned worktree for %s: %v", t.ID, err)
		return "removed (status update failed)", true
	}
	return "removed", true
}
