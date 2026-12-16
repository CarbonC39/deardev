package orchestrator

import (
	"context"
	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

func (o *Orchestrator) runForgejoLoop(ctx context.Context) {
	for ctx.Err() == nil {
		interval := o.state.Load().Config.Forgejo.PollInterval.Std()
		var tick <-chan time.Time
		var timer *time.Timer
		if interval > 0 {
			o.PollForgejoOnce(ctx)
			timer = time.NewTimer(interval)
			tick = timer.C
		}
		select {
		case <-ctx.Done():
		case <-tick:
		case <-o.cfgChangedCh:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

// PollForgejoOnce runs a single polling pass over configured repositories for
// trigger labels and native PR Request Changes reviews. Exported for testing.
func (o *Orchestrator) PollForgejoOnce(ctx context.Context) {
	ctx = o.pinRuntime(ctx)
	state := o.runtime(ctx)
	if o.forgejo == nil || ctx.Err() != nil {
		return
	}
	triggerLabels := state.Config.TriggerLabels()
	for _, repoCfg := range state.Config.Repos {
		if ctx.Err() != nil {
			return
		}
		owner, repo, ok := splitOwnerRepo(repoCfg.Name)
		if !ok {
			continue
		}

		for _, lbl := range triggerLabels {
			o.pollTriggerLabelForRepo(ctx, repoCfg, owner, repo, lbl)
		}

		o.pollPRReviewsForRepo(ctx, repoCfg, owner, repo)
	}
}

func (o *Orchestrator) pollTriggerLabelForRepo(ctx context.Context, repoCfg config.RepoConfig, owner, repo, triggerLabel string) {
	state := o.runtime(ctx)
	labelKeySuffix := repoCfg.Name + ":" + strings.ToLower(triggerLabel)
	key := "label-scan:" + labelKeySuffix
	if !o.beginPollAttempt(key, "") {
		return
	}
	issues, err := o.forgejo.ListOpenIssuesByLabel(ctx, owner, repo, triggerLabel)
	if err != nil {
		o.reportPollResult(ctx, key, err)
		return
	}

	currentSet := make(map[int]struct{}, len(issues))
	var openIssues []forgejo.Issue
	for _, iss := range issues {
		if iss.PullRequest != nil {
			continue
		}
		currentSet[iss.Number] = struct{}{}
		openIssues = append(openIssues, iss)
	}

	initKey := kvLabelInitPref + labelKeySuffix
	seenKey := kvLabelSeenPref + labelKeySuffix
	if strings.EqualFold(triggerLabel, state.Config.Forgejo.TriggerLabel) {
		if err := o.store.MigrateLabelKeys(ctx, "forgejo:label_migrated:"+repoCfg.Name, kvLabelInitPref+repoCfg.Name, kvLabelSeenPref+repoCfg.Name, initKey, seenKey); err != nil {
			o.reportPollResult(ctx, key, err)
			return
		}
	}
	var prevSet map[int]struct{}
	var initialized bool
	err = o.store.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		var err error
		prevSet, err = loadIntSetKV(ctx, tx, seenKey)
		if err != nil {
			return err
		}
		var value string
		err = tx.QueryRowContext(ctx, "SELECT value FROM kv WHERE key = ?", initKey).Scan(&value)
		initialized = err == nil
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if !initialized {
			if err := writePollKV(ctx, tx, initKey, "1"); err != nil {
				return err
			}
			return saveIntSetKV(ctx, tx, seenKey, currentSet)
		}
		nextSeen := make(map[int]struct{}, len(prevSet))
		for num := range prevSet {
			if _, present := currentSet[num]; present {
				nextSeen[num] = struct{}{}
			}
		}
		if len(nextSeen) == len(prevSet) {
			return nil
		}
		return saveIntSetKV(ctx, tx, seenKey, nextSeen)
	})
	o.reportPollResult(ctx, key, err)
	if err != nil {
		return
	}
	if !initialized {
		if len(currentSet) > 0 {
			nums := formatIssueNumbers(currentSet)
			msg := fmt.Sprintf("Initial sync for %s: skipped %d pre-existing %q-labeled issue(s) (%s). Re-apply the label or use !run to dispatch.",
				repoCfg.Name, len(currentSet), triggerLabel, nums)
			o.logger.Print(msg)
			o.notifyMatrix(ctx, "ℹ️ "+msg, "ℹ️ "+matrix.EscapeHTML(msg))
		}
		return
	}

	prefix := "label:" + labelKeySuffix + "#"
	o.pollFailureMu.Lock()
	for key := range o.pollFailures {
		if suffix, ok := strings.CutPrefix(key, prefix); ok {
			number, _ := strconv.Atoi(suffix)
			if _, present := currentSet[number]; !present && !o.pollFailures[key].inFlight {
				delete(o.pollFailures, key)
			}
		}
	}
	o.pollFailureMu.Unlock()
	templateOverride, _ := state.Config.LabelTemplateFor(triggerLabel)

	for _, iss := range openIssues {
		if _, alreadySeen := prevSet[iss.Number]; alreadySeen {
			continue
		}
		existing, err := o.store.GetTaskByRepoIssue(ctx, repoCfg.Name, iss.Number)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			o.logger.Printf("look up issue task: %v", err)
			continue
		}
		if existing != nil {
			if o.tracker.hasActiveExecution(existing.ID) {
				o.addLabelSeen(ctx, seenKey, iss.Number)
				continue
			}
			if o.tracker.busy(existing.ID) {
				continue
			}
		}
		key := prefix + strconv.Itoa(iss.Number)
		version := fmt.Sprintf("%s\x00%s\x00%s", iss.UpdatedAt, iss.Title, iss.Body)
		if !o.beginPollAttempt(key, version) {
			continue
		}
		authorized, err := o.isAuthorizedForIssue(ctx, owner, repo, iss)
		if err != nil || !authorized {
			o.reportPollResult(ctx, key, err)
			continue
		}
		issueCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		_, err = o.RunTask(issueCtx, ipc.RunTaskRequest{
			Repo:         repoCfg.Name,
			IssueNumber:  iss.Number,
			Template:     templateOverride,
			AutoShutdown: repoCfg.AutoShutdown,
		})
		cancel()
		reason, notify := o.finishPollAttempt(key, err)
		if err != nil {
			o.logger.Printf("auto-dispatch %s#%d (label %q) failed: %v", repoCfg.Name, iss.Number, triggerLabel, err)
			if notify {
				msg := fmt.Sprintf("⚠️ Could not dispatch %s#%d: %s", repoCfg.Name, iss.Number, reason)
				o.notifyMatrix(ctx, msg, matrix.EscapeHTML(msg))
			}
			continue
		}
		o.addLabelSeen(ctx, seenKey, iss.Number)
	}
}

func (o *Orchestrator) reportPollResult(ctx context.Context, key string, err error) {
	reason, notify := o.finishPollAttempt(key, err)
	if err != nil {
		o.logger.Printf("Forgejo poll %s: %v", key, err)
	}
	if notify {
		msg := fmt.Sprintf("⚠️ Forgejo poll %s failed: %s", key, reason)
		o.notifyMatrix(ctx, msg, matrix.EscapeHTML(msg))
	}
}
func (o *Orchestrator) addLabelSeen(ctx context.Context, key string, num int) {
	o.changeLabelSeen(ctx, key, num, true)
}
func (o *Orchestrator) removeLabelSeen(ctx context.Context, key string, num int) {
	o.changeLabelSeen(ctx, key, num, false)
}
func (o *Orchestrator) changeLabelSeen(ctx context.Context, key string, num int, add bool) {
	err := o.store.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		set, err := loadIntSetKV(ctx, tx, key)
		if err != nil {
			return err
		}
		if add {
			set[num] = struct{}{}
		} else {
			delete(set, num)
		}
		return saveIntSetKV(ctx, tx, key, set)
	})
	// Always attempt the mutation, including when finalization removes a label.
	failureKey := "label-history:" + key
	if o.beginPollAttempt(failureKey, "") {
		o.reportPollResult(ctx, failureKey, err)
	} else if err != nil {
		o.logger.Printf("mutate %s: %v", key, err)
	} else {
		o.clearPollFailure(failureKey)
	}
}

func loadIntSetKV(ctx context.Context, tx *sql.Tx, key string) (map[int]struct{}, error) {
	set := make(map[int]struct{})
	var raw string
	if err := tx.QueryRowContext(ctx, "SELECT value FROM kv WHERE key = ?", key).Scan(&raw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return set, nil
		}
		return nil, fmt.Errorf("load label history %q: %w", key, err)
	}
	var nums []int
	if err := json.Unmarshal([]byte(raw), &nums); err != nil {
		return nil, fmt.Errorf("decode label history %q: %w", key, err)
	}
	if nums == nil {
		return nil, fmt.Errorf("label history %q must be a JSON array", key)
	}
	for _, n := range nums {
		set[n] = struct{}{}
	}
	return set, nil
}

func saveIntSetKV(ctx context.Context, tx *sql.Tx, key string, set map[int]struct{}) error {
	nums := make([]int, 0, len(set))
	for n := range set {
		nums = append(nums, n)
	}
	sort.Ints(nums)
	raw, err := json.Marshal(nums)
	if err != nil {
		return err
	}
	return writePollKV(ctx, tx, key, string(raw))
}

func writePollKV(ctx context.Context, tx *sql.Tx, key, value string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO kv(key,value,updated_at) VALUES(?,?,?)
 ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at`, key, value, time.Now().UTC().Format(time.RFC3339Nano))
	return err
}

func formatIssueNumbers(set map[int]struct{}) string {
	nums := make([]int, 0, len(set))
	for n := range set {
		nums = append(nums, n)
	}
	sort.Ints(nums)
	parts := make([]string, len(nums))
	for i, n := range nums {
		parts[i] = fmt.Sprintf("#%d", n)
	}
	return strings.Join(parts, ", ")
}

func (o *Orchestrator) isAuthorizedForIssue(ctx context.Context, owner, repo string, iss forgejo.Issue) (bool, error) {
	state := o.runtime(ctx)
	if len(state.Config.Forgejo.AllowedAuthors) == 0 {
		return true, nil
	}
	if isAllowedUser(iss.User.Username, state.Config.Forgejo.AllowedAuthors) {
		return true, nil
	}
	comments, err := o.forgejo.ListIssueComments(ctx, owner, repo, iss.Number)
	if err != nil {
		return false, err
	}
	for _, c := range comments {
		reactions, err := o.forgejo.ListCommentReactions(ctx, owner, repo, c.ID)
		if err != nil {
			return false, err
		}
		if o.forgejo.HasReactionByAllowedUser(reactions, state.Config.Forgejo.SolutionReaction, state.Config.Forgejo.AllowedAuthors) {
			return true, nil
		}
	}
	return false, nil
}

func (o *Orchestrator) pollPRReviewsForRepo(ctx context.Context, repoCfg config.RepoConfig, owner, repo string) {
	state := o.runtime(ctx)
	key := "review-list:" + repoCfg.Name
	if !o.beginPollAttempt(key, "") {
		return
	}
	tasks, err := o.store.ListReviewTasksByRepo(ctx, repoCfg.Name)
	o.reportPollResult(ctx, key, err)
	if err != nil {
		return
	}
	for _, t := range tasks {
		if ctx.Err() != nil {
			return
		}
		key := "review-scan:" + t.ID
		if !o.beginPollAttempt(key, strconv.Itoa(t.PRNumber)) {
			continue
		}
		reviews, lastID, err := o.pollReviewInputs(ctx, repoCfg, owner, repo, t)
		o.reportPollResult(ctx, key, err)
		if err != nil || len(reviews) == 0 {
			continue
		}

		maxSeenID := lastID

		// Evaluate the latest decision per allowed reviewer so REQUEST_CHANGES
		// superseded by APPROVED in the same poll interval does not trigger rework.
		latestByReviewer := make(map[string]forgejo.PRReview)
		for _, rev := range reviews {
			if rev.ID <= lastID {
				continue
			}
			if rev.ID > maxSeenID {
				maxSeenID = rev.ID
			}
			if len(state.Config.Forgejo.AllowedAuthors) > 0 && !isAllowedUser(rev.User.Username, state.Config.Forgejo.AllowedAuthors) {
				continue
			}
			state := strings.ToUpper(strings.TrimSpace(rev.State))
			if state == "REQUEST_CHANGES" || state == "APPROVED" || state == "DISMISSED" {
				reviewerKey := strings.ToLower(rev.User.Username)
				if prev, ok := latestByReviewer[reviewerKey]; !ok || rev.ID > prev.ID {
					latestByReviewer[reviewerKey] = rev
				}
			}
		}

		triggered := false
		for _, rev := range latestByReviewer {
			if strings.EqualFold(rev.State, "REQUEST_CHANGES") {
				triggered = true
				break
			}
		}

		key = "rework:" + t.ID
		if triggered {
			if !o.beginPollAttempt(key, fmt.Sprintf("%d:%d", t.PRNumber, maxSeenID)) {
				continue
			}
			o.logger.Printf("detected PR #%d REQUEST_CHANGES for task %s, triggering rework", t.PRNumber, t.ID)
			_, err := o.ReworkTask(ctx, t.ID, ipc.ReworkRequest{})
			reason, notify := o.finishPollAttempt(key, err)
			if err != nil {
				o.logger.Printf("auto-rework for %s failed: %v", t.ID, err)
				if notify {
					msg := fmt.Sprintf("⚠️ Auto-rework failed for [%s]: %s", taskTag(t), reason)
					o.notifyMatrixRef(ctx, msg, matrix.EscapeHTML(msg), "task", t.ID)
				}
			}
		} else {
			o.clearPollFailure(key)
			if maxSeenID > lastID {
				saveKey := "review-cursor:" + t.ID
				if o.beginPollAttempt(saveKey, strconv.FormatInt(maxSeenID, 10)) {
					o.reportPollResult(ctx, saveKey, o.setLastReviewID(ctx, t.ID, maxSeenID))
				}
			}

		}
	}
}

func (o *Orchestrator) pollReviewInputs(ctx context.Context, repoCfg config.RepoConfig, owner, repo string, t *store.Task) ([]forgejo.PRReview, int64, error) {
	number := strconv.Itoa(t.PRNumber)
	merged, _, err := o.store.GetKV(ctx, kvPRMergedPref+t.ID)
	if err != nil || merged == number {
		return nil, 0, err
	}
	closed, ok, err := o.store.GetKV(ctx, kvPRClosedPref+t.ID)
	if err != nil {
		return nil, 0, err
	}
	if ok && t.Status != store.StatusCleaned {
		n, stamp, _ := strings.Cut(closed, ":")
		if closedAt, err := time.Parse(time.RFC3339, stamp); err == nil && n == number && !closedAt.After(time.Now()) && time.Since(closedAt) < 10*time.Minute {
			return nil, 0, nil
		}
	}
	pr, err := o.forgejo.GetPR(ctx, owner, repo, t.PRNumber)
	if err != nil {
		return nil, 0, err
	}
	if pr.Merged {
		o.clearPollFailure("rework:" + t.ID)
		o.handleMergedPR(ctx, repoCfg, t, pr)
		return nil, 0, nil
	}
	if !strings.EqualFold(pr.State, "open") {
		if t.Status == store.StatusCleaned {
			return nil, 0, nil
		}
		o.clearPollFailure("rework:" + t.ID)
		return nil, 0, o.store.SetKV(ctx, kvPRClosedPref+t.ID, number+":"+time.Now().UTC().Format(time.RFC3339))
	}
	if ok {
		if err := o.store.DeleteKV(ctx, kvPRClosedPref+t.ID); err != nil {
			return nil, 0, err
		}
	}
	if t.Status == store.StatusCleaned || o.tracker.busy(t.ID) {
		return nil, 0, nil
	}
	lastID, err := o.getLastReviewID(ctx, t.ID)
	if err != nil {
		return nil, 0, err
	}
	reviews, err := o.forgejo.ListPRReviews(ctx, owner, repo, t.PRNumber)
	return reviews, lastID, err
}

func (o *Orchestrator) getLastReviewID(ctx context.Context, taskID string) (int64, error) {
	v, ok, err := o.store.GetKV(ctx, kvLastReviewPref+taskID)
	if err != nil || !ok {
		return 0, err
	}
	id, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid review cursor for %s: %w", taskID, err)
	}
	return id, nil
}

func (o *Orchestrator) setLastReviewID(ctx context.Context, taskID string, id int64) error {
	return o.store.SetKV(ctx, kvLastReviewPref+taskID, strconv.FormatInt(id, 10))
}

func (o *Orchestrator) seedLastReviewIDIfUnset(ctx context.Context, owner, repo, taskID string, prNumber int) {
	if prNumber <= 0 {
		return
	}
	key := "review-seed:" + taskID
	if !o.beginPollAttempt(key, strconv.Itoa(prNumber)) {
		return
	}
	_, ok, err := o.store.GetKV(ctx, kvLastReviewPref+taskID)
	if err != nil || ok {
		o.reportPollResult(ctx, key, err)
		return
	}
	reviews, err := o.forgejo.ListPRReviews(ctx, owner, repo, prNumber)
	if err != nil {
		o.reportPollResult(ctx, key, err)
		return
	}
	var maxID int64
	for _, review := range reviews {
		maxID = max(maxID, review.ID)
	}
	err = o.store.UpdateKVTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO kv(key,value,updated_at) VALUES(?,?,?)`, kvLastReviewPref+taskID, strconv.FormatInt(maxID, 10), time.Now().UTC().Format(time.RFC3339Nano))
		return err
	})
	o.reportPollResult(ctx, key, err)
}

type pollFailure struct {
	version, lastError string
	attempts           int
	nextRetry          time.Time
	inFlight           bool
}

func (o *Orchestrator) beginPollAttempt(key, version string) bool {
	o.pollFailureMu.Lock()
	defer o.pollFailureMu.Unlock()
	failure := o.pollFailures[key]
	if failure.inFlight {
		return false
	}
	if failure.version != version {
		failure = pollFailure{version: version}
	}
	if time.Now().Before(failure.nextRetry) {
		return false
	}
	if o.pollFailures == nil {
		o.pollFailures = make(map[string]pollFailure)
	}
	failure.inFlight = true
	o.pollFailures[key] = failure
	return true
}

func (o *Orchestrator) finishPollAttempt(key string, err error) (string, bool) {
	o.pollFailureMu.Lock()
	defer o.pollFailureMu.Unlock()
	failure, exists := o.pollFailures[key]
	if err == nil {
		delete(o.pollFailures, key)
		return "", false
	}
	reason := err.Error()
	if !exists {
		return reason, true
	}
	delays := [...]time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, 30 * time.Minute}
	failure.nextRetry = time.Now().Add(delays[failure.attempts])
	failure.attempts = min(failure.attempts+1, len(delays)-1)
	notify := failure.lastError != reason
	failure.lastError = reason
	failure.inFlight = false
	o.pollFailures[key] = failure
	return reason, notify
}

func (o *Orchestrator) clearPollFailure(key string) {
	o.pollFailureMu.Lock()
	defer o.pollFailureMu.Unlock()
	if !o.pollFailures[key].inFlight {
		delete(o.pollFailures, key)
	}
}
