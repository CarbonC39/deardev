package orchestrator

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

const (
	kvLabelInitPref  = "forgejo:label_init:"
	kvLabelSeenPref  = "forgejo:label_seen:"
	kvLastReviewPref = "forgejo:last_review:"
	kvPRMergedPref   = "forgejo:pr_merged:"
)

func (o *Orchestrator) runForgejoLoop(ctx context.Context) {
	interval := o.cfg.Forgejo.PollInterval.Std()
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		o.PollForgejoOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// PollForgejoOnce routes configured label events and review and merge events for all tasks.
func (o *Orchestrator) PollForgejoOnce(ctx context.Context) {
	if o.forgejo == nil {
		return
	}
	o.pollMu.Lock()
	defer o.pollMu.Unlock()
	for _, repoCfg := range o.cfg.Repos {
		if ctx.Err() != nil {
			return
		}
		owner, repo, ok := splitOwnerRepo(repoCfg.Name)
		if !ok {
			continue
		}
		if label := o.cfg.Forgejo.TriggerLabel; label != "" {
			if err := o.pollTriggerLabelForRepo(ctx, repoCfg, owner, repo, label); err != nil {
				o.logger.Printf("poll %s label %q: %v", repoCfg.Name, label, err)
			}
		}
	}
	tasks, err := o.store.ListAllPollableTasks(ctx)
	if err != nil {
		o.logger.Printf("list pollable tasks: %v", err)
		return
	}
	for _, t := range tasks {
		if ctx.Err() != nil {
			return
		}
		owner, repo, ok := splitOwnerRepo(t.Repo)
		if !ok {
			continue
		}
		if err := o.pollTaskPR(ctx, owner, repo, t); err != nil {
			o.logger.Printf("poll PR for %s: %v", t.ID, err)
		}
	}
}

func (o *Orchestrator) allowedForgejoAuthor(name string) bool {
	allowed := o.cfg.Forgejo.AllowedAuthors
	return len(allowed) == 0 || isAllowedUser(name, allowed)
}

func (o *Orchestrator) pollTriggerLabelForRepo(ctx context.Context, repoCfg config.RepoConfig, owner, repo, label string) error {
	suffix := repoCfg.Name + ":" + strings.ToLower(label)
	initKey, key := kvLabelInitPref+suffix, kvLabelSeenPref+suffix
	if err := o.store.MigrateLabelKeys(ctx, "forgejo:label_migrated:"+repoCfg.Name,
		kvLabelInitPref+repoCfg.Name, kvLabelSeenPref+repoCfg.Name, initKey, key); err != nil {
		return err
	}
	issues, err := o.forgejo.ListOpenIssuesByLabel(ctx, owner, repo, label)
	if err != nil {
		return err
	}
	raw, found, err := o.store.GetKV(ctx, key)
	if err != nil {
		return err
	}
	_, initialized, err := o.store.GetKV(ctx, initKey)
	if err != nil {
		return err
	}
	baseline := !initialized && !found
	var seen []int
	if found {
		if err := json.Unmarshal([]byte(raw), &seen); err != nil {
			return fmt.Errorf("decode label history: %w", err)
		}
		if seen == nil {
			return errors.New("label history must be a JSON array")
		}
	}
	next := make([]int, 0, len(issues))
	for _, issue := range issues {
		if issue.PullRequest != nil || issue.Number <= 0 {
			continue
		}
		if baseline || slices.Contains(seen, issue.Number) {
			next = append(next, issue.Number)
			continue
		}
		if !o.allowedForgejoAuthor(issue.User.Username) {
			continue
		}
		t, err := o.store.GetTaskByRepoIssue(ctx, repoCfg.Name, issue.Number)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if t != nil && o.tracker.busy(t.ID) {
			if o.tracker.hasActiveExecution(t.ID) {
				next = append(next, issue.Number)
			}
			continue
		}
		_, err = o.RunTask(ctx, ipc.RunTaskRequest{Repo: repoCfg.Name, IssueNumber: issue.Number})
		if err != nil {
			o.logger.Printf("dispatch labeled issue %s#%d: %v", repoCfg.Name, issue.Number, err)
			continue
		}
		next = append(next, issue.Number)
	}
	slices.Sort(next)
	next = slices.Compact(next)
	if found && slices.Equal(seen, next) {
		return nil
	}
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	if err := o.store.SetKV(ctx, key, string(data)); err != nil {
		return err
	}
	if baseline {
		return o.store.SetKV(ctx, initKey, "1")
	}
	return nil
}

// discoverTaskPR associates an open PR with the task and leaves its reviews for polling.
func (o *Orchestrator) discoverTaskPR(ctx context.Context, t *store.Task) bool {
	if t.PRNumber != 0 {
		return true
	}
	owner, repo, ok := splitOwnerRepo(t.Repo)
	if !ok || o.forgejo == nil || t.Branch == "" {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pr, err := o.forgejo.FindOpenPRByHeadBranch(ctx, owner, repo, t.Branch, t.BaseBranch)
	if err != nil {
		o.logger.Printf("discover PR for %s: %v", t.ID, err)
		return false
	}
	if pr == nil || pr.Number <= 0 {
		return false
	}
	o.taskMu.Lock()
	defer o.taskMu.Unlock()
	current, err := o.store.GetTask(ctx, t.ID)
	if err != nil {
		o.logger.Printf("load task %s for PR discovery: %v", t.ID, err)
		return false
	}
	if current.Status == store.StatusCleaned || current.Branch != t.Branch {
		return false
	}
	if current.PRNumber == 0 {
		current.PRNumber, current.PRURL = pr.Number, pr.HTMLURL
		if err := o.store.UpsertTaskAndSetKV(ctx, current, kvLastReviewPref+t.ID, "0"); err != nil {
			o.logger.Printf("save PR for %s: %v", t.ID, err)
			return false
		}
	}
	t.PRNumber, t.PRURL = current.PRNumber, current.PRURL
	return true
}

func (o *Orchestrator) pollTaskPR(ctx context.Context, owner, repo string, t *store.Task) error {
	if !o.discoverTaskPR(ctx, t) {
		return nil
	}

	number := strconv.Itoa(t.PRNumber)
	merged, _, err := o.store.GetKV(ctx, kvPRMergedPref+t.ID)
	if err != nil {
		return err
	}
	if merged == number {
		return o.maybeCleanupMerged(ctx, t)
	}
	pr, err := o.forgejo.GetPR(ctx, owner, repo, t.PRNumber)
	if err != nil {
		return err
	}
	if pr.Merged {
		if o.matrix != nil {
			label := fmt.Sprintf("PR #%d", t.PRNumber)
			plain, html := "✅ "+label+" merged", "✅ "+matrix.FormatBold(label)+" merged"
			if t.PRURL != "" {
				plain += "\n" + t.PRURL
				html = "✅ " + matrix.FormatLink(t.PRURL, label) + " merged"
			}
			if err := o.sendTaskMessage(ctx, t, "", plain, html); err != nil {
				return err
			}
		}
		if err := o.store.SetKV(context.WithoutCancel(ctx), kvPRMergedPref+t.ID, number); err != nil {
			return err
		}
		if config.BoolVal(o.cfg.Forgejo.AutoSyncMerged, true) {
			repoCfg, err := o.resolveRepo(ctx, t.Repo, false)
			if err != nil {
				o.logger.Printf("resolve repository to sync merged base for %s: %v", t.ID, err)
				return o.maybeCleanupMerged(ctx, t)
			}
			base := pr.Base.Ref
			if base == "" {
				base = t.BaseBranch
			}
			if base == "" {
				base = repoBaseBranch(repoCfg)
			}
			if _, err := o.worktree.SyncMergedBase(ctx, repoCfg.LocalPath, base); err != nil {
				o.logger.Printf("sync merged base for %s: %v", t.ID, err)
			}
		}
		return o.maybeCleanupMerged(ctx, t)
	}
	if !strings.EqualFold(pr.State, "open") {
		return nil
	}
	key := kvLastReviewPref + t.ID
	raw, found, err := o.store.GetKV(ctx, key)
	if err != nil {
		return err
	}
	var lastID int64
	if found {
		lastID, err = strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return fmt.Errorf("decode review cursor: %w", err)
		}
	}
	reviews, err := o.forgejo.ListPRReviews(ctx, owner, repo, t.PRNumber)
	if err != nil {
		return err
	}
	maxSeenID := lastID
	latest := make(map[string]forgejo.PRReview)
	for _, review := range reviews {
		if review.ID <= lastID {
			continue
		}
		maxSeenID = max(maxSeenID, review.ID)
		if !o.allowedForgejoAuthor(review.User.Username) {
			continue
		}
		switch strings.ToUpper(review.State) {
		case "REQUEST_CHANGES", "APPROVED", "DISMISSED":
			reviewer := strings.ToLower(review.User.Username)
			if review.ID > latest[reviewer].ID {
				latest[reviewer] = review
			}
		}
	}
	var requested forgejo.PRReview
	for _, review := range latest {
		if strings.EqualFold(review.State, "REQUEST_CHANGES") && review.ID > requested.ID {
			requested = review
		}
	}
	if requested.ID != 0 {
		prompt := runner.BuildReviewEventPrompt(t.PRNumber, t.PRURL, requested.User.Username)
		if _, err := o.AppendTask(ctx, t.ID, ipc.SupplementRequest{Content: prompt, AfterTurn: true}); err != nil {
			return err
		}
	}
	if maxSeenID > lastID {
		if err := o.store.SetKV(context.WithoutCancel(ctx), key, strconv.FormatInt(maxSeenID, 10)); err != nil {
			return err
		}
	}
	if requested.ID != 0 {
		o.notifyTask(ctx, t, fmt.Sprintf("🔁 %s requested changes on PR #%d.", requested.User.Username, t.PRNumber), "")
	}
	return nil
}

func (o *Orchestrator) maybeCleanupMerged(ctx context.Context, t *store.Task) error {
	if !config.BoolVal(o.cfg.Forgejo.AutoCleanupMerged, true) || t.Status != store.StatusIdle {
		return nil
	}
	if !o.tracker.ReserveClean(t.ID) {
		return nil
	}
	defer o.tracker.release(t.ID)
	current, err := o.store.GetTask(ctx, t.ID)
	if err != nil {
		return err
	}
	if current.PRNumber != t.PRNumber || current.Status != store.StatusIdle {
		return nil
	}
	if current.WorktreePath != "" {
		if dirty, err := o.worktreeDirty(ctx, current.WorktreePath, true); err != nil || dirty {
			return err
		}
		repo, err := o.resolveRepo(ctx, current.Repo, false)
		if err != nil {
			return err
		}
		if err := o.worktree.RemoveWorktree(ctx, repo.LocalPath, current.WorktreePath); err != nil {
			return err
		}
	}
	now := time.Now().UTC()
	current.Status, current.FinishedAt = store.StatusCleaned, &now
	return o.persistTask(ctx, current)
}
