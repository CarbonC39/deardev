package orchestrator

import (
	"context"
	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func (o *Orchestrator) launchExecution(state *runtimeState, repoCfg *config.RepoConfig, task *store.Task, kind, prompt string, resume bool, docCount int) {
	taskCopy := *task
	baseCtx := context.WithValue(o.daemonContext(), runtimeContextKey{}, state)
	execCtx, cancel := context.WithCancel(childenv.WithSecrets(baseCtx, state.Config.Forgejo.TokenEnv, state.Config.Matrix.AccessTokenEnv))
	if o.tracker.queue(taskCopy.ID, state, cancel) {
		cancel()
	}

	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		defer cancel()
		o.executeTask(execCtx, repoCfg, &taskCopy, kind, prompt, resume, docCount)
	}()
}

func (o *Orchestrator) executeTask(
	ctx context.Context,
	repoCfg *config.RepoConfig,
	t *store.Task,
	kind string,
	initialPrompt string,
	resume bool,
	docCount int,
) {
	released := false
	defer func() {
		if !released {
			o.tracker.release(t.ID)
		}
	}()

	// Acquire global concurrency slot (cancellable by daemon shutdown or StopTask while queued).
	if err := o.sem.Acquire(ctx); err != nil {
		o.markStopped(t, "cancelled while queued")
		return
	}

	defer o.sem.Release()
	ctx = o.pinRuntime(ctx)
	state := o.runtime(ctx)

	ex := o.tracker.start(t.ID)

	// Sync any fields updated while the task was waiting in queue (e.g. ShortID, AutoShutdown).
	latest, err := o.store.GetTask(ctx, t.ID)
	if err != nil {
		if ctx.Err() != nil {
			o.markStopped(t, "cancelled while queued")
		} else {
			o.failTask(ctx, t, err)
		}
		return
	}
	t.ShortID, t.AutoShutdown = latest.ShortID, latest.AutoShutdown
	if t.AutoShutdown {
		o.tracker.setAutoShutdown(ex, o.power.CancelGen())
	}

	startTime := time.Now().UTC()
	t.Status = store.StatusRunning
	t.StartedAt = &startTime
	t.FinishedAt = nil
	t.LastError = ""
	if err := o.store.UpsertTask(ctx, t); err != nil {
		o.failTask(ctx, t, err)
		return
	}

	taskDir := state.Config.TaskDir(t.ID)
	docsDir := filepath.Join(taskDir, "docs")
	logsDir := filepath.Join(taskDir, "logs")
	if err := os.MkdirAll(logsDir, 0o700); err != nil {
		o.failTask(ctx, t, err)
		return
	}

	if _, err := o.worktree.EnsureWorktree(ctx, repoCfg.LocalPath, t.WorktreePath, t.Branch, t.BaseBranch, repoCfg.BootstrapCmd); err != nil {
		o.failTask(ctx, t, fmt.Errorf("prepare worktree: %w", err))
		return
	}
	beforeHead, err := o.worktree.HeadSHA(ctx, t.WorktreePath)
	if err != nil {
		o.failTask(ctx, t, fmt.Errorf("read initial HEAD: %w", err))
		return
	}
	if _, err := os.Stat(docsDir); err == nil {
		if _, err := o.worktree.LinkDocsDir(ctx, t.WorktreePath, docsDir); err != nil {
			o.failTask(ctx, t, fmt.Errorf("link docs dir: %w", err))
			return
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		o.failTask(ctx, t, fmt.Errorf("inspect docs: %w", err))
		return
	}

	o.notifyTaskStarted(ctx, t, kind, docCount)

	r, err := state.runners.Get(t.Agent)
	if err != nil {
		o.failTask(ctx, t, err)
		return
	}

	currentPrompt := initialPrompt
	currentKind := kind
	useResume := resume

	var claims []int64
	defer func() {
		if err := o.store.ReleaseSupplements(context.Background(), claims); err != nil {
			o.logger.Printf("release supplements for %s: %v", t.ID, err)
		}
	}()
	claimPending := func() ([]*store.Supplement, error) {
		o.tracker.claimMu.Lock()
		defer o.tracker.claimMu.Unlock()
		sups, err := o.store.ClaimPendingSupplements(ctx, t.ID)
		if err == nil && len(sups) > 0 {
			ids := make([]int64, 0, len(sups))
			for _, sup := range sups {
				ids = append(ids, sup.ID)
			}
			o.tracker.recordClaimedSupplements(ex, ids)
		}
		return sups, err
	}
	prepareSupplement := func(sups []*store.Supplement) error {
		for _, sup := range sups {
			claims = append(claims, sup.ID)
		}
		currentKind = "append"
		for _, sup := range sups {
			if sup.Kind == "steer" {
				currentKind = "steer"
				break
			}
		}
		prompt, err := o.buildSupplementTurnPrompt(ctx, currentKind, sups, t.WorktreePath, docsDir, nil)
		currentPrompt = prompt
		useResume = t.SessionID != ""
		return err
	}
	if currentPrompt == "" && (kind == "append" || kind == "steer") {
		sups, err := claimPending()
		if err == nil {
			err = prepareSupplement(sups)
		}
		if err != nil {
			o.failTask(ctx, t, err)
			return
		}
	}

	for {
		// Check if user requested stop during worktree/docs preparation before launching runner.
		if o.tracker.stopping(ex) || ctx.Err() != nil {
			o.markStopped(t, "stopped before runner launch")
			return
		}

		t.LastSummary = ""
		turnTS := time.Now().UTC().Format("20060102-150405.000000000")
		promptPath := filepath.Join(taskDir, fmt.Sprintf("prompt-%s-%s.md", currentKind, turnTS))
		logPath := filepath.Join(logsDir, fmt.Sprintf("run-%s-%s.log", currentKind, turnTS))
		lastMsgPath := filepath.Join(taskDir, fmt.Sprintf("last-message-%s-%s.md", currentKind, turnTS))
		if err := os.WriteFile(promptPath, []byte(currentPrompt), 0o600); err != nil {
			o.failTask(ctx, t, err)
			return
		}

		runRec := &store.Run{
			TaskID:     t.ID,
			Kind:       currentKind,
			Agent:      t.Agent,
			Model:      t.Model,
			PromptPath: promptPath,
			LogPath:    logPath,
			Status:     "running",
			StartedAt:  time.Now().UTC(),
		}
		runID, err := o.store.CreateRun(ctx, runRec)
		if err != nil {
			o.failTask(ctx, t, err)
			return
		}

		req := runner.RunRequest{
			TaskID:          t.ID,
			WorktreePath:    t.WorktreePath,
			Prompt:          currentPrompt,
			SessionID:       t.SessionID,
			Model:           t.Model,
			LogPath:         logPath,
			LastMessagePath: lastMsgPath,
			ExtraEnv: []string{
				"DEARDEV_TASK_ID=" + t.ID,
				"DEARDEV_REPO=" + t.Repo,
				"DEARDEV_ISSUE_URL=" + t.IssueURL,
			},
			OnSessionID: func(sid string) {
				if sid == "" {
					return
				}
				if err := o.store.SetTaskSession(context.Background(), t.ID, sid); err != nil {
					o.logger.Printf("persist session for task %s: %v", t.ID, err)
				}
			},
		}

		var proc *runner.RunningProcess
		if useResume && t.SessionID != "" {
			proc, err = r.Resume(ctx, t.SessionID, req)
		} else {
			proc, err = r.Start(ctx, req)
		}
		if err != nil {
			o.finishRun(runID, "failed", 1, err.Error())
			o.failTask(ctx, t, fmt.Errorf("launch %s: %w", t.Agent, err))
			return
		}

		if err := o.store.AckSupplements(context.Background(), claims); err != nil {
			if stopErr := proc.Stop(time.Second); stopErr != nil {
				err = errors.Join(err, stopErr)
			}
			o.finishRun(runID, "failed", 1, err.Error())
			o.failTask(ctx, t, fmt.Errorf("acknowledge delivered supplements: %w", err))
			return
		}
		claims = nil

		stopNow, steerNow := o.tracker.publishProcess(ex, proc, r)
		if steerNow && !stopNow {
			proc.WaitSessionID(3 * time.Second)
		}
		if stopNow || steerNow {
			if err := proc.Stop(10 * time.Second); err != nil {
				o.logger.Printf("interrupt task %s: %v", t.ID, err)
			}
		}

		res, waitErr := proc.Wait()

		stopReq, steerPending := o.tracker.clearProcess(ex)
		stopReq = stopReq || ctx.Err() != nil

		if res != nil && res.SessionID != "" {
			t.SessionID = res.SessionID
		}
		if res != nil && strings.TrimSpace(res.LastMessage) != "" {
			t.LastSummary = truncateString(strings.TrimSpace(res.LastMessage), 1500)
		}

		if stopReq {
			o.finishRun(runID, "stopped", exitCodeOf(res), "stopped by user")
			o.markStopped(t, "stopped by user")
			return
		}

		if !steerPending && (waitErr != nil || (res != nil && res.ExitCode != 0)) {
			errMsg := fmt.Sprintf("exit code %d", exitCodeOf(res))
			if waitErr != nil {
				errMsg = waitErr.Error()
			}
			o.finishRun(runID, "failed", exitCodeOf(res), errMsg)
			o.failTask(ctx, t, errors.New(errMsg))
			return
		}

		if steerPending {
			o.finishRun(runID, "stopped", exitCodeOf(res), "steered to next turn")
		} else {
			o.finishRun(runID, "succeeded", 0, "")
		}
		if err := o.store.UpsertTask(ctx, t); err != nil {
			o.failTask(ctx, t, err)
			return
		}

		var sups []*store.Supplement
		for {
			seq := o.tracker.beginCheckSupplements(ex)
			sups, err = claimPending()
			if err != nil {
				o.failTask(ctx, t, err)
				return
			}
			if len(sups) != 0 {
				break
			}
			stopping, retry, _, _ := o.tracker.checkCompletion(t.ID, ex, seq, false)
			if stopping || ctx.Err() != nil {
				o.markStopped(t, "stopped while finalizing")
				return
			}
			if retry {
				continue
			}
			if o.beforePrepareSuccess != nil {
				o.beforePrepareSuccess()
			}
			noCommits, err := o.prepareSuccess(ctx, repoCfg, t, beforeHead)
			if err != nil {
				o.failTask(ctx, t, err)
				return
			}
			stopping, retry, after, _ := o.tracker.checkCompletion(t.ID, ex, seq, false)
			if stopping || ctx.Err() != nil {
				o.markStopped(t, "stopped while finalizing")
				return
			}
			if retry {
				continue
			}

			now := time.Now().UTC()
			t.Status, t.FinishedAt = store.StatusReview, &now
			t.AutoShutdown = t.AutoShutdown || after
			if err := o.store.UpsertTask(ctx, t); err != nil {
				o.failTask(ctx, t, err)
				return
			}
			for {
				stopping, retry, _, pending := o.tracker.checkCompletion(t.ID, ex, seq, true)
				if stopping {
					o.markStopped(t, "stopped while finalizing")
					return
				}
				if pending != nil {
					<-pending
					continue
				}
				if !retry {
					released = true
					o.finalizeSuccess(ctx, t, time.Since(startTime), ex, noCommits)
					return
				}
				t.Status, t.FinishedAt = store.StatusRunning, nil
				if err := o.store.UpsertTask(ctx, t); err != nil {
					o.failTask(ctx, t, err)
					return
				}
				break
			}
		}
		if err := prepareSupplement(sups); err != nil {
			o.failTask(ctx, t, err)
			return
		}
	}
}

func (o *Orchestrator) finishRun(id int64, status string, exitCode int, detail string) {
	if err := o.store.FinishRun(context.Background(), id, status, exitCode, detail); err != nil {
		o.logger.Printf("record run %d as %s: %v", id, status, err)
	}
}

func (o *Orchestrator) markStopped(t *store.Task, reason string) {
	now := time.Now().UTC()
	t.Status = store.StatusStopped
	t.LastError = reason
	t.FinishedAt = &now
	if err := o.store.UpsertTask(context.Background(), t); err != nil {
		o.logger.Printf("persist %s status for %s: %v", t.Status, t.ID, err)
		return
	}
	tag := taskTag(t)
	o.notifyMatrixRef(context.Background(),
		fmt.Sprintf("🛑 [%s] Stopped (%s; worktree & session preserved)", tag, reason),
		fmt.Sprintf("🛑 %s Stopped (%s; worktree & session preserved)", matrix.FormatBold("["+tag+"]"), matrix.EscapeHTML(reason)),
		"task", t.ID,
	)
	o.power.TickWhenIdle(context.Background())
}

func (o *Orchestrator) prepareSuccess(ctx context.Context, repoCfg *config.RepoConfig, t *store.Task, beforeHead string) (bool, error) {
	// Guard against agents that modified files and exited without committing.
	if dirty, err := o.worktree.HasUncommittedChanges(ctx, t.WorktreePath); err != nil {
		return false, err
	} else if dirty {
		return false, errors.New("agent left uncommitted changes in worktree; review worktree or run rework to commit and push")
	}

	ahead, err := o.worktree.CommitCountAhead(ctx, t.WorktreePath, t.BaseBranch)
	if err != nil {
		return false, err
	}
	afterHead, err := o.worktree.HeadSHA(ctx, t.WorktreePath)
	if err != nil {
		return false, fmt.Errorf("read final HEAD: %w", err)
	}
	noCommits := ahead == 0 || afterHead == beforeHead

	if diff, err := o.worktree.DiffStat(ctx, t.WorktreePath, t.BaseBranch); err == nil {
		t.DiffStat = diff
	} else {
		o.logger.Printf("read diff stat for %s: %v", t.ID, err)
	}

	if !noCommits && o.forgejo != nil && config.BoolVal(repoCfg.AutoCreatePR, true) {
		if owner, repo, ok := splitOwnerRepo(t.Repo); ok {
			if err := o.ensurePR(ctx, owner, repo, t, ahead); err != nil {
				return false, err
			}
		}
	}

	return noCommits, nil
}

func (o *Orchestrator) finalizeSuccess(ctx context.Context, t *store.Task, elapsed time.Duration, ex *activeExecution, noCommits bool) {
	if o.forgejo != nil && !noCommits {
		state := o.runtime(ctx)
		if owner, repo, ok := splitOwnerRepo(t.Repo); ok {
			// Only remove configured trigger labels after the task and PR delivery actually succeed.
			triggerLabels := state.Config.TriggerLabels()
			if !noCommits && len(triggerLabels) > 0 && config.BoolVal(state.Config.Forgejo.RemoveTriggerLabel, true) {
				if iss, err := o.forgejo.GetIssue(ctx, owner, repo, t.IssueNumber); err != nil {
					o.logger.Printf("read issue before removing trigger labels for %s: %v", t.ID, err)
				} else {
					for _, triggerLabel := range triggerLabels {
						for _, lbl := range iss.Labels {
							if strings.EqualFold(lbl.Name, triggerLabel) {
								if err := o.forgejo.RemoveIssueLabelByName(ctx, owner, repo, t.IssueNumber, triggerLabel); err != nil {
									o.logger.Printf("remove trigger label %q on %s#%d: %v", triggerLabel, t.Repo, t.IssueNumber, err)
								} else {
									seenKey := kvLabelSeenPref + t.Repo + ":" + strings.ToLower(triggerLabel)
									o.removeLabelSeen(ctx, seenKey, t.IssueNumber)
								}
								break
							}
						}
					}
				}
			}
		}
	}

	shutdownGen, autoGen := o.tracker.shutdownIntents(ex)
	o.notifyTaskCompleted(ctx, t, elapsed, noCommits)
	switch {
	case !noCommits && shutdownGen != nil:
		o.power.Handle(ctx, power.Request{
			WhenIdle: true, AuthorizedAgent: true, ExpectedCancelGen: shutdownGen, Source: "agent:" + t.ID,
		})
	case !noCommits && autoGen != nil:
		o.power.Handle(ctx, power.Request{
			WhenIdle: true, ExpectedCancelGen: autoGen, Source: "auto-shutdown:" + t.ID,
		})
	default:
		o.power.TickWhenIdle(ctx)
	}
}

func (o *Orchestrator) failTask(ctx context.Context, t *store.Task, err error) {
	now := time.Now().UTC()
	t.Status = store.StatusFailed
	t.LastError = err.Error()
	t.FinishedAt = &now
	if persistErr := o.store.UpsertTask(context.Background(), t); persistErr != nil {
		err = errors.Join(err, fmt.Errorf("persist failed status: %w", persistErr))
	}

	o.logger.Printf("task %s failed: %v", t.ID, err)
	tag := taskTag(t)
	o.notifyMatrixRef(context.Background(),
		fmt.Sprintf("❌ [%s] Failed: %s", tag, err.Error()),
		fmt.Sprintf("❌ %s Failed: %s", matrix.FormatBold("["+tag+"]"), matrix.EscapeHTML(err.Error())),
		"task", t.ID,
	)
	o.power.TickWhenIdle(context.Background())
}
