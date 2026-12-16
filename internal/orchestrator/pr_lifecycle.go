package orchestrator

import (
	"context"
	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

func (o *Orchestrator) checkPRCapability(ctx context.Context, owner, repo string) error {
	key := strings.ToLower(owner + "/" + repo)
	o.prCapabilityMu.Lock()
	cached := time.Now().Before(o.prCapabilityUntil[key])
	o.prCapabilityMu.Unlock()
	if cached {
		return nil
	}
	if err := o.forgejo.CheckPRCapability(ctx, owner, repo); err != nil {
		return err
	}
	o.prCapabilityMu.Lock()
	defer o.prCapabilityMu.Unlock()
	if o.prCapabilityUntil == nil {
		o.prCapabilityUntil = make(map[string]time.Time)
	}
	now := time.Now()
	for name, until := range o.prCapabilityUntil {
		if !now.Before(until) {
			delete(o.prCapabilityUntil, name)
		}
	}
	o.prCapabilityUntil[key] = now.Add(5 * time.Minute)
	return nil
}

func (o *Orchestrator) ensurePR(ctx context.Context, owner, repo string, t *store.Task, ahead int) error {

	// Always push when the branch has commits ahead of base (even if a PR already exists from an earlier turn).
	if ahead > 0 {
		if err := o.worktree.PushBranch(ctx, t.WorktreePath, t.Branch); err != nil {
			return fmt.Errorf("push branch %s: %w", t.Branch, err)
		}
	}

	// Look for an open PR matching this branch and base.
	pr, err := o.forgejo.FindOpenPRByHeadBranch(ctx, owner, repo, t.Branch, t.BaseBranch)
	if err != nil {
		return fmt.Errorf("lookup open PR for %s: %w", t.Branch, err)
	}
	if pr != nil {
		t.PRNumber = pr.Number
		t.PRURL = pr.HTMLURL
		o.seedLastReviewIDIfUnset(ctx, owner, repo, t.ID, pr.Number)
		return nil
	}

	if ahead <= 0 {
		return nil
	}

	prTitle := t.IssueTitle
	if strings.TrimSpace(prTitle) == "" {
		prTitle = fmt.Sprintf("Resolve #%d", t.IssueNumber)
	}
	var body strings.Builder
	fmt.Fprintf(&body, "Closes #%d\n", t.IssueNumber)
	if strings.TrimSpace(t.LastSummary) != "" {
		body.WriteString("\n## Summary\n\n")
		body.WriteString(t.LastSummary)
		body.WriteByte('\n')
	}

	created, err := o.forgejo.CreatePR(ctx, owner, repo, prTitle, body.String(), t.Branch, t.BaseBranch)
	if err != nil {
		return fmt.Errorf("create PR for %s: %w", t.Branch, err)
	}
	t.PRNumber = created.Number
	t.PRURL = created.HTMLURL
	o.seedLastReviewIDIfUnset(ctx, owner, repo, t.ID, created.Number)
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
	raw, ok, err := o.store.GetKV(ctx, stateKey)
	if err != nil {
		o.logger.Printf("read merged PR retry state for %s: %v", t.ID, err)
		return
	}
	if ok {
		if err := json.Unmarshal([]byte(raw), &st); err != nil {
			o.logger.Printf("decode merged PR retry state for %s: %v", t.ID, err)
			return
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

	data, err := json.Marshal(st)
	if err != nil {
		o.logger.Printf("encode merged PR retry state for %s: %v", t.ID, err)
		return
	}
	if err := o.store.SetKV(context.WithoutCancel(ctx), stateKey, string(data)); err != nil {
		o.logger.Printf("save merged PR retry state for %s: %v", t.ID, err)
	}
}

func (o *Orchestrator) cleanupMergedWorktree(ctx context.Context, t *store.Task) (string, bool) {
	if !o.tracker.ReserveClean(t.ID) {
		return "skipped (task busy)", false
	}
	defer o.tracker.release(t.ID)
	current, err := o.store.GetTask(ctx, t.ID)
	if err != nil {
		o.logger.Printf("read task %s for merged cleanup: %v", t.ID, err)
		return "failed (see daemon log)", false
	}
	if current.PRNumber != t.PRNumber || (current.Status != store.StatusReview && current.Status != store.StatusCleaned) {
		return "skipped (task changed)", true
	}
	if current.Status != store.StatusCleaned && current.WorktreePath != "" {
		if _, err := os.Lstat(current.WorktreePath); err == nil {
			repo, ok := o.runtime(ctx).Config.ResolveRepo(t.Repo)
			if !ok || repo.LocalPath == "" {
				return "skipped (no local repo)", true
			}
			uncommitted, ignored, err := o.worktree.HasProtectedChanges(ctx, current.WorktreePath)
			if err != nil {
				o.logger.Printf("inspect merged worktree for %s: %v", t.ID, err)
				return "failed (see daemon log)", false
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
		} else if !errors.Is(err, os.ErrNotExist) {
			o.logger.Printf("inspect merged worktree path for %s: %v", t.ID, err)
			return "failed (see daemon log)", false
		}
	}

	if err := removeTaskArtifacts(o.runtime(ctx).Config.DataDir, t.ID, true); err != nil {
		o.logger.Printf("remove merged task documents for %s: %v", t.ID, err)
		return "failed (see daemon log)", false
	}
	current.Status = store.StatusCleaned
	if err := o.store.UpsertTask(context.WithoutCancel(ctx), current); err != nil {
		o.logger.Printf("record cleaned worktree for %s: %v", t.ID, err)
		return "removed (status update failed)", false
	}
	return "removed", true
}
