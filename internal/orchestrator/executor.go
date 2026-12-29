package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func (o *Orchestrator) launchExecution(repoCfg *config.RepoConfig, task *store.Task, kind, prompt string, resume bool, sourceEventID string) {
	o.power.NotifyActivity()
	taskCopy := *task
	baseCtx := o.daemonContext()
	execCtx, cancel := context.WithCancel(childenv.WithSecrets(baseCtx, o.cfg.Forgejo.TokenEnv, o.cfg.Matrix.AccessTokenEnv))
	if o.tracker.queue(taskCopy.ID, cancel) {
		cancel()
	}

	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		defer cancel()
		o.executeTask(execCtx, repoCfg, &taskCopy, kind, prompt, resume, sourceEventID)
	}()
}

func (o *Orchestrator) executeTask(
	ctx context.Context,
	repoCfg *config.RepoConfig,
	t *store.Task,
	kind string,
	initialPrompt string,
	resume bool,
	sourceEventID string,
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

	if err := o.ensureTaskThread(ctx, t); err != nil {
		o.failTask(ctx, t, err)
		return
	}
	o.setReaction(ctx, t.MatrixThreadID, "task_root", t.ID, "", 0)
	startTime := time.Now().UTC()
	o.power.NotifyActivity()
	t.Status = store.StatusRunning
	t.StartedAt = &startTime
	t.FinishedAt = nil
	t.LastError = ""
	if err := o.persistTask(ctx, t); err != nil {
		o.failTask(ctx, t, err)
		return
	}
	o.setReaction(ctx, sourceEventID, "task", t.ID, "🚀", ex.gen)

	taskDir, err := taskArtifactPath(o.cfg.DataDir, t.ID)
	if err != nil {
		o.failTask(ctx, t, err)
		return
	}
	if info, err := os.Lstat(taskDir); err == nil && !info.IsDir() {
		o.failTask(ctx, t, fmt.Errorf("task artifact path %q must be a directory", taskDir))
		return
	}
	logsDir := filepath.Join(taskDir, "logs")
	if err := os.MkdirAll(logsDir, 0o700); err != nil {
		o.failTask(ctx, t, err)
		return
	}

	if _, err := o.worktree.EnsureWorktree(ctx, repoCfg.LocalPath, t.WorktreePath, t.Branch, t.BaseBranch, repoCfg.BootstrapCmd); err != nil {
		o.failTask(ctx, t, fmt.Errorf("prepare worktree: %w", err))
		return
	}

	r, err := o.runners.Get(t.Agent)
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
				o.setReaction(ctx, sup.SourceEventID, "task", t.ID, "🚀", ex.gen)
			}
			o.tracker.recordClaimedSupplements(ex, ids)
		}
		return sups, err
	}
	prepareSupplement := func(sups []*store.Supplement) {
		currentKind = "append"
		messages := make([]string, 0, len(sups))
		for _, sup := range sups {
			claims = append(claims, sup.ID)
			messages = append(messages, sup.Content)
			if sup.Kind == "steer" {
				currentKind = "steer"
			}
		}
		currentPrompt = strings.Join(messages, "\n\n")
		useResume = t.SessionID != ""
	}
	if currentPrompt == "" && (kind == "append" || kind == "steer") {
		sups, err := claimPending()
		if err != nil {
			o.failTask(ctx, t, err)
			return
		}
		prepareSupplement(sups)
	}

	for {
		// Check if user requested stop during worktree preparation before launching the runner.
		if o.tracker.stopping(ex) || ctx.Err() != nil {
			o.markStopped(t, "stopped before runner launch")
			return
		}

		prompt := currentPrompt
		if t.SessionID == "" && (currentKind == "append" || currentKind == "steer") {
			prompt = o.triggerPrompt(t) + "\n\nAdditional guidance:\n" + currentPrompt
		}

		t.LastSummary = ""
		turnTS := time.Now().UTC().Format("20060102-150405.000000000")
		promptPath := filepath.Join(taskDir, fmt.Sprintf("prompt-%s-%s.md", currentKind, turnTS))
		logPath := filepath.Join(logsDir, fmt.Sprintf("run-%s-%s.log", currentKind, turnTS))
		lastMsgPath := filepath.Join(taskDir, fmt.Sprintf("last-message-%s-%s.md", currentKind, turnTS))
		if err := os.WriteFile(promptPath, []byte(prompt), 0o600); err != nil {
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

		taskToken := o.tracker.resetTurn(ctx, ex)
		req := runner.RunRequest{
			TaskID:          t.ID,
			WorktreePath:    t.WorktreePath,
			Prompt:          prompt,
			SessionID:       t.SessionID,
			Model:           t.Model,
			LogPath:         logPath,
			LastMessagePath: lastMsgPath,
			ExtraEnv: []string{
				"DEARDEV_SOCKET=" + o.cfg.SocketPath,
				"DEARDEV_TASK_TOKEN=" + taskToken,
				"DEARDEV_TASK_ID=" + t.ID,
				"DEARDEV_REPO=" + t.Repo,
			},
			OnSessionID: func(sid string) {
				if sid == "" {
					return
				}
				o.taskMu.Lock()
				defer o.taskMu.Unlock()
				if err := o.store.SetTaskSession(context.Background(), t.ID, sid); err != nil {
					o.logger.Printf("persist session for task %s: %v", t.ID, err)
				}
			},
		}

		if t.IssueURL != "" {
			req.ExtraEnv = append(req.ExtraEnv, "DEARDEV_ISSUE_URL="+t.IssueURL)
		}
		var proc *runner.RunningProcess
		if useResume && t.SessionID != "" {
			proc, err = r.Resume(ctx, t.SessionID, req)
		} else {
			proc, err = r.Start(ctx, req)
		}
		if err != nil {
			o.tracker.endTurn(ex)
			if o.tracker.stopping(ex) || ctx.Err() != nil {
				o.finishRun(runID, "stopped", 1, "stopped during runner launch")
				o.markStopped(t, "stopped during runner launch")
				return
			}
			o.finishRun(runID, "failed", 1, err.Error())
			o.failTask(ctx, t, fmt.Errorf("launch %s: %w", t.Agent, err))
			return
		}

		if err := o.store.AckSupplements(context.Background(), claims); err != nil {
			if stopErr := proc.Stop(time.Second); stopErr != nil {
				err = errors.Join(err, stopErr)
			}
			o.tracker.endTurn(ex)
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
		o.tracker.endTurn(ex)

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

		if !steerPending && (waitErr != nil || exitCodeOf(res) != 0) {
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
		if err := o.persistTask(ctx, t); err != nil {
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
			stopping, retry, _, _ := o.tracker.checkCompletion(t.ID, ex, seq, nil)
			if stopping || ctx.Err() != nil {
				o.markStopped(t, "stopped while finalizing")
				return
			}
			if retry {
				continue
			}
			asked, doneSent, _ := o.tracker.turnFlags(ex)
			now := time.Now().UTC()
			t.Status, t.FinishedAt = store.StatusIdle, &now
			if asked {
				t.Status = store.StatusWaiting
			} else {
				o.updateDiffStat(ctx, t)
				if !doneSent {
					o.discoverTaskPR(ctx, t)
				}
			}
			if !asked {
				t.AutoShutdown = false
			}
			rootEmoji := "✅"
			if asked {
				rootEmoji = "❓"
			}
			for {
				o.taskMu.Lock()
				stopping, retry, pending, err := o.tracker.checkCompletion(t.ID, ex, seq, func() error {
					return o.persistTerminalTaskLocked(ctx, t, !asked, ex.gen, "", rootEmoji)
				})
				o.taskMu.Unlock()
				if err != nil {
					o.failTask(ctx, t, err)
					return
				}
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
					if !asked {
						if !doneSent {
							plain, html := o.completionCard(t, t.LastSummary)
							o.notifyTaskMention(ctx, t, plain, html)
						}
						o.finishPower(ctx, t, ex)
					}
					return
				}
				t.Status, t.FinishedAt = store.StatusRunning, nil
				break
			}
		}
		prepareSupplement(sups)
	}
}

func (o *Orchestrator) finishRun(id int64, status string, exitCode int, detail string) {
	if err := o.store.FinishRun(context.Background(), id, status, exitCode, detail); err != nil {
		o.logger.Printf("record run %d as %s: %v", id, status, err)
	}
}

func (o *Orchestrator) markStopped(t *store.Task, reason string) {
	now := time.Now().UTC()
	t.Status = store.StatusIdle
	t.LastError = reason
	t.FinishedAt = &now
	if err := o.persistStoppedOrFailedTask(context.Background(), t, "🛑", ""); err != nil {
		o.logger.Printf("persist %s status for %s: %v", t.Status, t.ID, err)
		return
	}
	o.notifyTask(context.Background(), t, "🛑 Stopped. "+reason, "")
	o.power.TickWhenIdle(context.Background())
}

func (o *Orchestrator) updateDiffStat(ctx context.Context, t *store.Task) {
	if diff, err := o.worktree.DiffStat(ctx, t.WorktreePath, t.BaseBranch); err == nil {
		t.DiffStat = diff
	}
}

func (o *Orchestrator) finishPower(ctx context.Context, t *store.Task, ex *activeExecution) {
	shutdownGen, autoGen := o.tracker.shutdownIntents(ex)
	switch {
	case shutdownGen != nil:
		o.power.Handle(ctx, power.Request{
			WhenIdle: true, AuthorizedAgent: true, ExpectedCancelGen: shutdownGen, Source: "agent:" + t.ID,
		})
	case autoGen != nil:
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
	if persistErr := o.persistStoppedOrFailedTask(ctx, t, "❌", "❌"); persistErr != nil {
		err = errors.Join(err, fmt.Errorf("persist failed status: %w", persistErr))
	}

	o.logger.Printf("task %s failed: %v", t.ID, err)
	plain, html := o.prominentCard("❌", "Task failed", t, "")
	hadRoot := t.MatrixThreadID != ""
	o.notifyTaskMention(context.Background(), t, plain+"\n"+err.Error(), html+matrix.FormatPre(err.Error()))
	if !hadRoot {
		o.setReaction(ctx, t.MatrixThreadID, "task_root", t.ID, "❌", 0)
	}
	o.power.TickWhenIdle(context.Background())
}

func (o *Orchestrator) persistStoppedOrFailedTask(ctx context.Context, t *store.Task, emoji, rootEmoji string) error {
	o.taskMu.Lock()
	defer o.taskMu.Unlock()
	var err error
	o.tracker.endExecution(t.ID, func(gen uint64) {
		err = o.persistTerminalTaskLocked(ctx, t, false, gen, emoji, rootEmoji)
	})
	return err
}
