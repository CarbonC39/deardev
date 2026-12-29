package orchestrator

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
	"craft.lomia.uk/CarbonC/deardev/internal/worktree"
)

func (o *Orchestrator) Status(ctx context.Context) (*ipc.StatusResponse, error) {
	open, err := o.store.ListOpenTasks(ctx)
	if err != nil {
		return nil, err
	}
	var active, waiting []*store.Task
	for _, t := range open {
		if t.Status == store.StatusWaiting {
			waiting = append(waiting, t)
		} else {
			active = append(active, t)
		}
	}
	tasks, err := o.store.ListTasks(ctx, 10+len(open))
	if err != nil {
		return nil, err
	}
	var recent []*store.Task
	for _, t := range tasks {
		if t.Status != store.StatusRunning && t.Status != store.StatusQueued && t.Status != store.StatusWaiting {
			recent = append(recent, t)
			if len(recent) == 10 {
				break
			}
		}
	}
	connections := make([]*ipc.MXConnectionSummary, 0)
	if o.matrix != nil {
		active, err := o.store.ListActiveMXConnections(ctx, o.matrix.RoomID())
		if err != nil {
			return nil, err
		}
		for _, c := range active {
			connections = append(connections, o.mxSummary(c))
		}
	}
	pState := o.power.State()
	report := o.power.CheckActivity(ctx, "", 0)
	actSummary := "idle"
	if !report.Idle {
		actSummary = "busy: " + strings.Join(report.Reasons, "; ")
	}
	return &ipc.StatusResponse{
		ActiveTasks:          active,
		Connections:          connections,
		WaitingTasks:         waiting,
		RecentTasks:          recent,
		ShutdownWhenIdle:     pState.WhenIdleArmed,
		ShutdownPending:      pState.CountdownActive,
		ShutdownRemainingSec: int(pState.CountdownRemaining.Seconds()),
		ActivitySummary:      actSummary,
	}, nil
}

func (o *Orchestrator) TaskDetail(ctx context.Context, taskID string) (*ipc.TaskDetailResponse, error) {
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	latestRun, err := o.store.LatestRun(ctx, t.ID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	return &ipc.TaskDetailResponse{Task: t, LatestRun: latestRun}, nil
}

func (o *Orchestrator) TaskLogs(ctx context.Context, taskID string, lines int) (*ipc.LogsResponse, error) {
	if lines <= 0 {
		lines = 50
	}
	if lines > matrix.MaxLogLines {
		return nil, fmt.Errorf("%w: logs are limited to %d lines", ipc.ErrBadRequest, matrix.MaxLogLines)
	}
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	run, err := o.store.LatestRun(ctx, t.ID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return &ipc.LogsResponse{TaskID: t.ID}, nil
		}
		return nil, err
	}
	tail, err := readLastLines(run.LogPath, lines)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return &ipc.LogsResponse{
		TaskID:  t.ID,
		LogPath: run.LogPath,
		Lines:   tail,
	}, nil
}

func (o *Orchestrator) repoAgent(ctx context.Context, repo, agent string, allowClone bool) (*config.RepoConfig, string, error) {
	repoCfg, err := o.resolveRepo(ctx, repo, allowClone)
	if err != nil {
		return nil, "", err
	}
	agent = strings.TrimSpace(agent)
	if agent == "" {
		agent = repoCfg.EffectiveAgent(o.cfg.DefaultAgent)
	}
	if _, err := o.runners.Get(agent); err != nil {
		return nil, "", fmt.Errorf("%w: %v", ipc.ErrBadRequest, err)
	}
	return repoCfg, agent, nil
}

func (o *Orchestrator) RunTask(ctx context.Context, req ipc.RunTaskRequest) (*ipc.ActionResponse, error) {
	if o.forgejo == nil {
		return nil, errors.New("Forgejo client is not configured")
	}
	if req.IssueNumber <= 0 {
		return nil, fmt.Errorf("%w: a repository and positive issue number are required", ipc.ErrBadRequest)
	}
	repoCfg, agent, err := o.repoAgent(ctx, req.Repo, req.Agent, true)
	if err != nil {
		return nil, err
	}
	owner, repo, ok := splitOwnerRepo(repoCfg.Name)
	if !ok {
		return nil, fmt.Errorf("%w: a repository and positive issue number are required", ipc.ErrBadRequest)
	}
	existing, err := o.store.GetTaskByRepoIssue(ctx, repoCfg.Name, req.IssueNumber)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	id := store.MakeTaskID(repoCfg.Name, req.IssueNumber)
	if existing != nil {
		id = existing.ID
	}
	if !o.tracker.ReserveRun(id) {
		return nil, fmt.Errorf("%w: task %s is busy", ipc.ErrBadRequest, id)
	}
	launched := false
	defer func() {
		if !launched {
			o.tracker.release(id)
		}
	}()

	issue, err := o.forgejo.GetIssue(ctx, owner, repo, req.IssueNumber)
	if err != nil {
		return nil, fmt.Errorf("fetch issue %s#%d: %w", repoCfg.Name, req.IssueNumber, err)
	}
	if issue.PullRequest != nil || !strings.EqualFold(issue.State, "open") {
		return nil, fmt.Errorf("%w: %s#%d must be an open issue", ipc.ErrBadRequest, repoCfg.Name, req.IssueNumber)
	}
	t, err := o.store.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		t = &store.Task{ID: id}
	} else if err != nil {
		return nil, err
	}
	if t.Status == store.StatusCleaned {
		t.PRNumber, t.PRURL = 0, ""
	}
	t.Kind, t.Repo, t.IssueNumber = store.TaskKindIssue, repoCfg.Name, req.IssueNumber
	t.IssueTitle, t.IssueURL = issue.Title, issue.HTMLURL
	if t.Branch == "" {
		t.Branch = worktree.BranchName(repoCfg.BranchPrefix, req.IssueNumber, issue.Title)
	}
	if t.WorktreePath == "" {
		t.WorktreePath = o.cfg.WorktreeDir(repoCfg.Name, req.IssueNumber)
	}
	if t.BaseBranch == "" {
		t.BaseBranch = repoBaseBranch(repoCfg)
	}
	t.Agent, t.Model, t.SessionID = agent, req.Model, ""
	t.DispatchNote = req.Note
	t.AutoShutdown = req.AutoShutdown || repoCfg.AutoShutdown
	if err := o.lockMX(ctx); err != nil {
		return nil, err
	}
	defer o.unlockMX()
	resp, err := o.queueTask(ctx, repoCfg, t, "initial", o.triggerPrompt(t), false)
	if err == nil {
		o.schedulePollEnds()
	}
	launched = err == nil
	return resp, err
}

func (o *Orchestrator) NewTask(ctx context.Context, req ipc.NewTaskRequest) (*ipc.ActionResponse, error) {
	if strings.TrimSpace(req.Goal) == "" {
		return nil, fmt.Errorf("%w: a goal is required", ipc.ErrBadRequest)
	}
	repoCfg, agent, err := o.repoAgent(ctx, req.Repo, req.Agent, true)
	if err != nil {
		return nil, err
	}
	suffix := rand.Text()
	id := store.MakeFreeformTaskID(repoCfg.Name, suffix)
	if !o.tracker.ReserveRun(id) {
		return nil, fmt.Errorf("task %s is busy", id)
	}
	// Put the unique suffix first so the branch remains unique after slug truncation.
	t := &store.Task{
		ID: id, Kind: store.TaskKindFreeform, Repo: repoCfg.Name, IssueTitle: truncateString(req.Goal, 80),
		Branch: worktree.BranchName(repoCfg.BranchPrefix, 0, suffix+" "+req.Goal), BaseBranch: repoBaseBranch(repoCfg),
		WorktreePath: filepath.Join(filepath.Dir(o.cfg.WorktreeDir(repoCfg.Name, 0)), id),
		Agent:        agent, Model: req.Model, DispatchNote: req.Goal, AutoShutdown: req.AutoShutdown || repoCfg.AutoShutdown,
	}
	resp, err := o.queueTask(ctx, repoCfg, t, "initial", o.triggerPrompt(t), false)
	if err != nil {
		o.tracker.release(id)
	}
	return resp, err
}

func repoBaseBranch(repo *config.RepoConfig) string {
	if repo.DefaultBase == "" {
		return "main"
	}
	return repo.DefaultBase
}

func (o *Orchestrator) triggerPrompt(t *store.Task) string {
	var hint string
	if t.AutoShutdown || o.cfg.Power.AllowAgentShutdown {
		hint = "You may request shutdown after the task completes using deardev shutdown."
	}
	if t.Kind == store.TaskKindFreeform {
		goal := t.DispatchNote
		if goal == "" {
			goal = t.IssueTitle
		}
		return runner.BuildFreeformTriggerPrompt(runner.FreeformTriggerInput{
			Repo: t.Repo, Goal: goal, Branch: t.Branch, BaseBranch: t.BaseBranch,
			WorktreePath: t.WorktreePath, AutoShutdownHint: hint,
		})
	}
	return runner.BuildIssueTriggerPrompt(runner.IssueTriggerInput{
		Repo: t.Repo, IssueNumber: t.IssueNumber, IssueURL: t.IssueURL, Branch: t.Branch,
		BaseBranch: t.BaseBranch, WorktreePath: t.WorktreePath, Note: t.DispatchNote, AutoShutdownHint: hint,
	})
}

func (o *Orchestrator) queueTask(ctx context.Context, repo *config.RepoConfig, t *store.Task, kind, prompt string, resume bool) (*ipc.ActionResponse, error) {
	if err := o.daemonContext().Err(); err != nil {
		return nil, err
	}
	if !validArtifactID(t.ID) {
		return nil, fmt.Errorf("invalid task ID %q", t.ID)
	}
	t.Status, t.LastError, t.FinishedAt = store.StatusQueued, "", nil
	o.shutdownMu.Lock()
	o.taskMu.Lock()
	finishAdmission := o.power.BeginActivity()
	err := o.mergeTaskLocked(ctx, t, true)
	if err == nil {
		var generation string
		if kind == "fresh" || kind == "initial" {
			generation = rand.Text()
		}
		err = o.store.QueueTask(ctx, t, matrixCommandKey(ctx), generation)
	}
	finishAdmission()
	if err == nil && t.AutoShutdown {
		o.tracker.setAutoShutdown(t.ID, o.power.CancelGen())
	}
	o.taskMu.Unlock()
	o.shutdownMu.Unlock()
	if err != nil {
		return nil, err
	}
	if err := o.ensureTaskThread(ctx, t); err != nil {
		// Execution retries the root before starting the agent.
		o.logger.Printf("create Matrix thread for %s: %v", t.ID, err)
	}
	o.setReaction(ctx, t.MatrixThreadID, "task_root", t.ID, "", 0)
	source := matrixSource(ctx)
	o.setReaction(ctx, source, "task", t.ID, "📥", o.tracker.executionGen(t.ID))
	o.launchExecution(repo, t, kind, prompt, resume, source)
	return &ipc.ActionResponse{OK: true, TaskID: t.ID, Message: fmt.Sprintf("Queued %s with %s", taskTag(t), t.Agent)}, nil
}

func (o *Orchestrator) FreshTask(ctx context.Context, taskID string, req ipc.FreshRequest) (*ipc.ActionResponse, error) {
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	if !o.tracker.ReserveRun(t.ID) {
		return nil, fmt.Errorf("%w: task %s is busy; stop it before starting a fresh session", ipc.ErrBadRequest, t.ID)
	}
	id := t.ID
	launched := false
	defer func() {
		if !launched {
			o.tracker.release(id)
		}
	}()
	t, err = o.store.GetTask(ctx, id)
	if err != nil {
		return nil, err
	}
	if t.Status == store.StatusCleaned {
		return nil, fmt.Errorf("%w: task %s has been cleaned", ipc.ErrBadRequest, t.ID)
	}
	agent := req.Agent
	if strings.TrimSpace(agent) == "" {
		agent = t.Agent
	}
	repo, agent, err := o.repoAgent(ctx, t.Repo, agent, false)
	if err != nil {
		return nil, err
	}
	if agent != t.Agent || req.Model != "" {
		t.Model = req.Model
	}
	t.Agent, t.SessionID = agent, ""
	t.AutoShutdown = repo.AutoShutdown
	prompt := o.triggerPrompt(t)
	if strings.TrimSpace(req.Note) != "" {
		prompt += "\n\nAdditional guidance:\n" + req.Note
	}
	if err := o.lockMX(ctx); err != nil {
		return nil, err
	}
	defer o.unlockMX()
	resp, err := o.queueTask(ctx, repo, t, "fresh", prompt, false)
	if err == nil {
		o.schedulePollEnds()
	}
	launched = err == nil
	return resp, err
}

func (o *Orchestrator) AppendTask(ctx context.Context, taskID string, req ipc.SupplementRequest) (*ipc.ActionResponse, error) {
	if strings.TrimSpace(req.Content) == "" {
		return nil, fmt.Errorf("%w: supplement content cannot be empty", ipc.ErrBadRequest)
	}
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}

	if !req.AfterTurn {
		if !o.tracker.beginSupplement(t.ID, true) {
			return nil, fmt.Errorf("%w: cleanup in progress for %s", ipc.ErrBadRequest, t.ID)
		}
		defer o.tracker.endSupplement(t.ID, true)
		gen, activeRunner, proc := o.tracker.liveSnapshot(t.ID)
		if injector, ok := activeRunner.(runner.LiveInjector); ok && proc != nil {
			sid := proc.WaitSessionID(3 * time.Second)
			if sid == "" {
				sid = t.SessionID
			}
			if sid != "" {
				injectCtx := childenv.WithSecrets(ctx, o.cfg.Forgejo.TokenEnv, o.cfg.Matrix.AccessTokenEnv)
				source := matrixSource(ctx)
				if !o.tracker.admitLive(t.ID, gen, proc, func() {
					o.setReaction(ctx, source, "task", t.ID, "", gen)
				}) {
					return o.queueSupplement(ctx, t.ID, "append", req.Content, false)
				}
				o.power.NotifyActivity()
				if err := injector.Inject(injectCtx, sid, t.WorktreePath, req.Content); err != nil {
					o.logger.Printf("live inject for %s failed, falling back to queued supplement: %v", t.ID, err)
					return o.queueSupplement(ctx, t.ID, "append", req.Content, false)
				}
				o.tracker.clearAsked(t.ID, gen)
				if o.matrix != nil && source != "" {
					saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reactionTimeout)
					err := o.store.SetTaskLiveReaction(saveCtx, o.matrix.RoomID(), source, gen)
					cancel()
					if err != nil {
						o.logger.Printf("record live Matrix delivery for %s: %v", source, err)
					} else {
						o.reconcileReaction(ctx, source)
					}
				}
				return &ipc.ActionResponse{OK: true, TaskID: t.ID, Delivery: "live", Message: fmt.Sprintf("Injected supplement live into running %s session for %s", t.Agent, taskTag(t))}, nil
			}
		}
		return o.queueSupplement(ctx, t.ID, "append", req.Content, false)
	}
	return o.queueSupplement(ctx, t.ID, "append", req.Content, false)
}

func (o *Orchestrator) SteerTask(ctx context.Context, taskID string, content string) (*ipc.ActionResponse, error) {
	if strings.TrimSpace(content) == "" {
		return nil, fmt.Errorf("%w: steer content cannot be empty", ipc.ErrBadRequest)
	}
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	return o.queueSupplement(ctx, t.ID, "steer", content, true)
}

func (o *Orchestrator) queueSupplement(ctx context.Context, id, kind, content string, interrupt bool) (*ipc.ActionResponse, error) {
	t, err := o.store.GetTask(ctx, id)
	if err != nil {
		return nil, err
	}
	if !o.tracker.beginSupplement(id, false) {
		return nil, fmt.Errorf("%w: cleanup in progress for %s", ipc.ErrBadRequest, id)
	}
	defer o.tracker.endSupplement(id, false)
	t, err = o.store.GetTask(ctx, id)
	if err != nil {
		return nil, err
	}
	if t.Status == store.StatusCleaned {
		return nil, fmt.Errorf("%w: task %s has been cleaned", ipc.ErrBadRequest, id)
	}
	repoCfg, err := o.resolveRepo(ctx, t.Repo, false)
	if err != nil {
		return nil, err
	}
	finishAdmission := o.power.BeginActivity()
	var supID int64
	if source := matrixSource(ctx); source != "" && o.matrix != nil {
		o.tracker.claimMu.Lock()
		supID, err = o.store.EnqueueMatrixSupplement(ctx, id, kind, content, o.matrix.RoomID(), source)
		o.tracker.claimMu.Unlock()
		if err == nil && supID != 0 {
			o.reconcileReaction(ctx, source)
		}
	} else {
		supID, err = o.store.EnqueueSupplement(ctx, id, kind, content)
	}
	finishAdmission()
	if err != nil {
		return nil, err
	}
	if supID == 0 {
		return nil, nil
	}

	o.power.NotifyActivity()
	// Finish handing off an already committed supplement even if the caller leaves.
	ctx = context.WithoutCancel(ctx)
	for {
		o.tracker.claimMu.Lock()
		launch, ready, proc := o.tracker.announceSupplement(id, supID, interrupt)
		o.tracker.claimMu.Unlock()
		if ready != nil {
			<-ready
			continue
		}
		if !launch {
			if proc != nil {
				o.wg.Go(func() {
					proc.WaitSessionID(3 * time.Second)
					if err := proc.Stop(10 * time.Second); err != nil {
						o.logger.Printf("interrupt task %s: %v", id, err)
					}
				})
			}
			return &ipc.ActionResponse{OK: true, TaskID: id, Delivery: "queued", Message: fmt.Sprintf("Queued %s instruction for %s", kind, id)}, nil
		}
		break
	}

	launched := false
	defer func() {
		if !launched {
			o.tracker.release(id)
		}
	}()
	t, err = o.store.GetTask(ctx, id)
	if err != nil {
		return nil, err
	}
	t.AutoShutdown = repoCfg.AutoShutdown
	resp, err := o.queueTask(ctx, repoCfg, t, kind, "", t.SessionID != "")
	launched = err == nil
	if resp != nil {
		resp.Delivery = "resumed"
		resp.Message = fmt.Sprintf("Resuming %s with %s instruction", taskTag(t), kind)
	}
	return resp, err
}

func (o *Orchestrator) StopTask(ctx context.Context, taskID string) (*ipc.ActionResponse, error) {
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	if o.matrix != nil {
		if err := o.lockMX(ctx); err != nil {
			return nil, err
		}
	}
	signal, active, orphan := o.tracker.requestStop(t.ID)
	if o.matrix != nil {
		if active || orphan {
			saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			if err := o.closeScopePoll(saveCtx, "task", t.ID, "the task was stopped"); err != nil {
				o.logger.Printf("close poll for stopped task %s: %v", t.ID, err)
			}
			cancel()
		}
		o.unlockMX()
	}
	if orphan {
		defer o.tracker.release(t.ID)
		t, err = o.store.GetTask(ctx, t.ID)
		if err != nil {
			return nil, err
		}
		switch t.Status {
		case store.StatusWaiting, store.StatusQueued, store.StatusRunning:
			now := time.Now().UTC()
			t.LastError = "stopped while " + t.Status
			t.Status, t.FinishedAt = store.StatusIdle, &now
			o.taskMu.Lock()
			err := o.persistTerminalTaskLocked(ctx, t, false, 0, "", "")
			o.taskMu.Unlock()
			if err != nil {
				return nil, err
			}
			o.power.TickWhenIdle(ctx)
			return &ipc.ActionResponse{OK: true, TaskID: t.ID, Message: fmt.Sprintf("Stopped task %s", taskTag(t))}, nil
		}
	}
	if !active && !orphan {
		return nil, fmt.Errorf("%w: task %s is busy; retry stop", ipc.ErrBadRequest, t.ID)
	}
	if signal.cancel != nil {
		signal.cancel()
		return &ipc.ActionResponse{OK: true, TaskID: t.ID, Message: fmt.Sprintf("Cancelled queued task %s", taskTag(t))}, nil
	}
	if signal.proc != nil {
		if err := signal.proc.Stop(10 * time.Second); err != nil {
			return nil, fmt.Errorf("stop task %s: %w", t.ID, err)
		}
	}
	message := fmt.Sprintf("Task %s is not currently running (status: %s)", taskTag(t), t.Status)
	if active {
		message = fmt.Sprintf("Stop signal sent to %s (worktree and session preserved)", taskTag(t))
	}
	return &ipc.ActionResponse{OK: true, TaskID: t.ID, Message: message}, nil
}

func (o *Orchestrator) CleanupTask(ctx context.Context, taskID string) (*ipc.ActionResponse, error) {
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	if !o.tracker.ReserveClean(t.ID) {
		return nil, fmt.Errorf("%w: cannot cleanup active task %s; stop it first", ipc.ErrBadRequest, t.ID)
	}
	defer o.tracker.release(t.ID)

	t, err = o.store.GetTask(ctx, t.ID)
	if err != nil {
		return nil, err
	}
	if t.Status == store.StatusRunning || t.Status == store.StatusQueued {
		return nil, fmt.Errorf("%w: cannot cleanup active task %s; stop it first", ipc.ErrBadRequest, t.ID)
	}
	if t.Status == store.StatusWaiting {
		return nil, fmt.Errorf("%w: cannot cleanup waiting task; stop it first", ipc.ErrBadRequest)
	}
	repoCfg, err := o.resolveRepo(ctx, t.Repo, false)
	if err != nil {
		return nil, err
	}
	if t.WorktreePath != "" {
		dirty, err := o.worktreeDirty(ctx, t.WorktreePath, false)
		if err != nil {
			return nil, err
		}
		if dirty {
			return nil, fmt.Errorf("%w: worktree %s has uncommitted changes", ipc.ErrBadRequest, t.WorktreePath)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := o.worktree.RemoveWorktree(ctx, repoCfg.LocalPath, t.WorktreePath); err != nil {
			return nil, fmt.Errorf("remove worktree for %s: %w", t.ID, err)
		}
	}
	if err := removeTaskArtifacts(o.cfg.DataDir, t.ID); err != nil {
		return nil, fmt.Errorf("remove task artifacts for %s: %w", t.ID, err)
	}
	t.Status = store.StatusCleaned
	o.taskMu.Lock()
	err = o.persistTerminalTaskLocked(ctx, t, false, 0, "", "🧹")
	o.taskMu.Unlock()
	if err != nil {
		return nil, err
	}

	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := o.closeScopePoll(saveCtx, "task", t.ID, "the task was cleaned"); err != nil {
		return nil, err
	}

	return &ipc.ActionResponse{
		OK:      true,
		TaskID:  t.ID,
		Message: fmt.Sprintf("Cleaned local worktree and task artifacts for %s", taskTag(t)),
	}, nil
}

func (o *Orchestrator) worktreeDirty(ctx context.Context, path string, protectIgnored bool) (bool, error) {
	if _, err := os.Lstat(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if !protectIgnored {
		return o.worktree.HasUncommittedChanges(ctx, path)
	}
	dirty, ignored, err := o.worktree.HasProtectedChanges(ctx, path)
	return dirty || ignored, err
}

func (o *Orchestrator) Shutdown(ctx context.Context, req ipc.ShutdownRequest) (*ipc.ShutdownResponse, error) {
	after := req.AfterTask != "" || req.AfterConnection != ""
	if req.FromConnection != "" {
		if req.FromTask != "" || req.TaskToken != "" || req.Force || req.Cancel || req.DryRun || after || req.WhenIdle {
			return nil, fmt.Errorf("%w: connection-originated shutdown can only arm shutdown after its own connection", ipc.ErrBadRequest)
		}
		return o.shutdownAfterMX(ctx, req.FromConnection, req.ConnectionToken, true, "")
	}
	if req.ConnectionToken != "" {
		return nil, ipc.ErrUnauthorized
	}
	if req.Cancel && (req.WhenIdle || after || req.Force || req.DryRun) ||
		req.DryRun && (req.WhenIdle || after || req.Force) ||
		req.WhenIdle && (after || req.Force) || after && req.Force ||
		req.AfterTask != "" && req.AfterConnection != "" {
		return nil, fmt.Errorf("%w: conflicting shutdown options", ipc.ErrBadRequest)
	}

	if req.FromTask != "" {
		if req.Force || req.Cancel || req.DryRun || after {
			return nil, fmt.Errorf("%w: task-originated shutdown can only arm shutdown after its own task", ipc.ErrBadRequest)
		}
		o.shutdownMu.Lock()
		defer o.shutdownMu.Unlock()
		t, err := o.resolveTask(ctx, req.FromTask)
		if err != nil {
			return nil, err
		}
		if !o.tracker.validateToolAuth(t.ID, req.TaskToken) {
			return nil, ipc.ErrUnauthorized
		}
		if !t.AutoShutdown && !o.cfg.Power.AllowAgentShutdown {
			return &ipc.ShutdownResponse{
				Busy:    true,
				Reasons: []string{"agent-initiated shutdown is not enabled for this task or globally"},
				Message: fmt.Sprintf("Shutdown denied for task %s (auto_shutdown is disabled)", t.ID),
			}, nil
		}
		if !config.BoolVal(o.cfg.Power.Enabled, true) {
			return &ipc.ShutdownResponse{Message: "power guard is disabled"}, nil
		}
		if !o.tracker.armShutdown(t.ID, req.TaskToken, o.power.CancelGen()) {
			return nil, ipc.ErrUnauthorized
		}
		return &ipc.ShutdownResponse{Accepted: true, ArmedWhenIdle: true,
			Message: fmt.Sprintf("Shutdown armed for after task %s completes and system is idle", t.ID)}, nil
	}
	if req.TaskToken != "" {
		return nil, ipc.ErrUnauthorized
	}
	if req.AfterConnection != "" {
		return o.shutdownAfterMX(ctx, strings.TrimSpace(req.AfterConnection), "", false, req.Source)
	}
	if _, ok := parseMXShortID(strings.TrimSpace(req.AfterTask)); ok {
		return o.shutdownAfterMX(ctx, strings.TrimSpace(req.AfterTask), "", false, req.Source)
	}
	if req.Cancel {
		o.shutdownMu.Lock()
		defer o.shutdownMu.Unlock()
	}
	intentGen := o.power.CancelGen()
	if after {
		if _, err := o.resolveTask(ctx, req.AfterTask); err != nil {
			return nil, err
		}
	}
	res := o.power.Handle(ctx, power.Request{
		WhenIdle: req.WhenIdle || after, Cancel: req.Cancel, DryRun: req.DryRun, Force: req.Force,
		CallerPID: req.CallerPID, Source: req.Source,
		ExpectedCancelGen: &intentGen,
	})
	if req.Cancel {
		if len(o.mxShutdownIntents) > 0 {
			res.Message = "Standalone shutdown requests cleared. " + res.Message
		}
		clear(o.mxShutdownIntents)
		clear(o.doneExcludedProcs)
		o.tracker.clearShutdownIntents()
		o.taskMu.Lock()
		defer o.taskMu.Unlock()
		ctx = context.WithoutCancel(ctx)
		tasks, err := o.store.ListTasks(ctx, 0)
		if err != nil {
			return nil, err
		}
		for _, t := range tasks {
			if t.AutoShutdown {
				t.AutoShutdown = false
				if err := o.store.UpsertTask(ctx, t); err != nil {
					return nil, err
				}
			}
		}
	}
	return &ipc.ShutdownResponse{
		Accepted:      res.Accepted,
		ArmedWhenIdle: res.ArmedWhenIdle,
		Busy:          res.Busy,
		Reasons:       res.Reasons,
		Message:       res.Message,
	}, nil
}

func (o *Orchestrator) resolveTask(ctx context.Context, query string) (*store.Task, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, fmt.Errorf("%w: task ID is required", ipc.ErrBadRequest)
	}
	// Resolve stable numeric short ID (e.g. "3" or "#3") first.
	if numStr := strings.TrimPrefix(q, "#"); numStr != "" {
		if sid, err := strconv.ParseInt(numStr, 10, 64); err == nil && sid > 0 {
			if t, err := o.store.GetTaskByShortID(ctx, sid); err == nil {
				return t, nil
			} else if !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
	}
	if t, err := o.store.GetTask(ctx, q); err == nil {
		return t, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if parsed, err := forgejo.ParseIssueTarget(q); err == nil {
		name := parsed.Repo
		repo, err := o.resolveRepo(ctx, name, false)
		switch {
		case err == nil:
			name = repo.Name
		case !errors.Is(err, errRepoNotFound):
			return nil, err
		}
		if t, err := o.store.GetTaskByRepoIssue(ctx, name, parsed.IssueNumber); err == nil {
			return t, nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
	}
	tasks, err := o.store.ListTasks(ctx, 0)
	if err != nil {
		return nil, err
	}
	var match *store.Task
	for _, t := range tasks {
		if strings.EqualFold(t.ID, q) || strings.HasSuffix(strings.ToLower(t.ID), "-"+strings.ToLower(q)) {
			if match != nil {
				return nil, fmt.Errorf("%w: ambiguous task %q matches multiple tasks", ipc.ErrBadRequest, query)
			}
			match = t
		}
	}
	if match != nil {
		return match, nil
	}
	return nil, fmt.Errorf("%w: task %q", ipc.ErrNotFound, query)
}
