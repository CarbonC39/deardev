package orchestrator

import (
	"context"
	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/docs"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
	"craft.lomia.uk/CarbonC/deardev/internal/worktree"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func (o *Orchestrator) Status(ctx context.Context) (*ipc.StatusResponse, error) {
	active, err := o.store.ListActiveTasks(ctx)
	if err != nil {
		return nil, err
	}
	recent, err := o.store.ListTasks(ctx, 10)
	if err != nil {
		return nil, err
	}
	pState := o.power.State()
	report := o.power.CheckActivity(ctx, "", 0)
	actSummary := "idle"
	if !report.Idle {
		actSummary = "busy: " + strings.Join(report.Reasons, "; ")
	}
	return &ipc.StatusResponse{
		ActiveTasks:          active,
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

func (o *Orchestrator) RunTask(ctx context.Context, req ipc.RunTaskRequest) (*ipc.ActionResponse, error) {
	return o.runTask(ctx, req, dispatchOptions{})
}

type dispatchOptions struct {
	matrix         bool
	allowTitleOnly bool
}

func (o *Orchestrator) runTask(ctx context.Context, req ipc.RunTaskRequest, opts dispatchOptions) (*ipc.ActionResponse, error) {
	ctx = o.pinRuntime(ctx)
	state := o.runtime(ctx)
	if o.forgejo == nil {
		return nil, errors.New("forgejo client is not configured")
	}
	repoCfg, ok := state.Config.ResolveRepo(req.Repo)
	if !ok {
		return nil, fmt.Errorf("%w: repository %q not found (or ambiguous) in config", ipc.ErrBadRequest, req.Repo)
	}
	owner, repo, ok := splitOwnerRepo(repoCfg.Name)
	if !ok {
		return nil, fmt.Errorf("%w: invalid repository name %q", ipc.ErrBadRequest, repoCfg.Name)
	}
	if req.IssueNumber <= 0 {
		return nil, fmt.Errorf("%w: issue number must be > 0", ipc.ErrBadRequest)
	}

	agentName := strings.TrimSpace(req.Agent)
	if agentName == "" {
		agentName = repoCfg.EffectiveAgent(state.Config.DefaultAgent)
	}
	if _, err := state.runners.Get(agentName); err != nil {
		return nil, fmt.Errorf("%w: %v", ipc.ErrBadRequest, err)
	}

	templateSpec, err := o.resolveInitialTemplate(ctx, req.Template, repoCfg, opts.matrix)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ipc.ErrBadRequest, err)
	}

	existing, err := o.store.GetTaskByRepoIssue(ctx, repoCfg.Name, req.IssueNumber)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	taskID := store.MakeTaskID(repoCfg.Name, req.IssueNumber)
	if existing != nil {
		taskID = existing.ID
	}
	if !o.reserveRepoTask(taskID, repoCfg.Name) {
		return nil, fmt.Errorf("%w: task %s is already queued or running", ipc.ErrBadRequest, taskID)
	}
	launched := false
	defer func() {
		if !launched {
			o.tracker.release(taskID)
		}
	}()

	existing, err = o.store.GetTaskByRepoIssue(ctx, repoCfg.Name, req.IssueNumber)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if o.forgejo != nil && config.BoolVal(repoCfg.AutoCreatePR, true) {
		if err := o.checkPRCapability(ctx, owner, repo); err != nil {
			return nil, err
		}
	}
	issue, err := o.forgejo.GetIssue(ctx, owner, repo, req.IssueNumber)
	if err != nil {
		return nil, fmt.Errorf("fetch forgejo issue %s#%d: %w", repoCfg.Name, req.IssueNumber, err)
	}
	if issue.PullRequest != nil {
		return nil, fmt.Errorf("%w: %s#%d is a pull request, not an issue", ipc.ErrBadRequest, repoCfg.Name, req.IssueNumber)
	}
	if issue.State != "" && !strings.EqualFold(issue.State, "open") {
		return nil, fmt.Errorf("%w: issue %s#%d is %s (must be open)", ipc.ErrBadRequest, repoCfg.Name, req.IssueNumber, issue.State)
	}

	baseBranch := repoCfg.DefaultBase
	if baseBranch == "" {
		baseBranch = "main"
	}
	branch := worktree.BranchName(repoCfg.BranchPrefix, req.IssueNumber, issue.Title)
	wtPath := state.Config.WorktreeDir(repoCfg.Name, req.IssueNumber)

	if existing != nil && existing.Status != store.StatusCleaned {
		if existing.Branch != "" {
			branch = existing.Branch
		}
		if existing.WorktreePath != "" {
			wtPath = existing.WorktreePath
		}
	}

	autoShutdown := req.AutoShutdown || repoCfg.AutoShutdown
	taskDir := state.Config.TaskDir(taskID)
	docsDir := filepath.Join(taskDir, "docs")
	snap, err := o.prepareIssueSnapshot(ctx, owner, repo, issue, req.CommentID, req.AllComments, docsDir, branch, baseBranch, wtPath, templateSpec, req.Note, opts.allowTitleOnly, autoShutdown || state.Config.Power.AllowAgentShutdown)
	if err != nil {
		return nil, err
	}

	task := &store.Task{
		ID:              taskID,
		Repo:            repoCfg.Name,
		IssueNumber:     req.IssueNumber,
		IssueTitle:      issue.Title,
		IssueURL:        issue.HTMLURL,
		Branch:          branch,
		BaseBranch:      baseBranch,
		WorktreePath:    wtPath,
		Agent:           agentName,
		Model:           req.Model,
		Status:          store.StatusQueued,
		AutoShutdown:    autoShutdown,
		SourceCommentID: req.CommentID,
		AllComments:     req.AllComments,
		DispatchNote:    req.Note,
	}
	if existing != nil {
		task.CreatedAt = existing.CreatedAt
		if existing.Status != store.StatusCleaned {
			task.PRNumber = existing.PRNumber
			task.PRURL = existing.PRURL
		}
	}

	if err := o.store.UpsertTask(ctx, task); err != nil {
		return nil, fmt.Errorf("persist queued task %s: %w", taskID, err)
	}

	o.launchExecution(state, repoCfg, task, "initial", snap.prompt, false, snap.docCount)
	launched = true

	return &ipc.ActionResponse{
		OK:      true,
		TaskID:  taskID,
		Message: fmt.Sprintf("Queued %s (%s#%d) with %s (%d docs)", taskTag(task), repoCfg.Name, req.IssueNumber, agentName, snap.docCount),
	}, nil
}

func (o *Orchestrator) ReworkTask(ctx context.Context, taskID string, req ipc.ReworkRequest) (*ipc.ActionResponse, error) {
	ctx = o.pinRuntime(ctx)
	state := o.runtime(ctx)
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	if !o.reserveRepoTask(t.ID, t.Repo) {
		return nil, fmt.Errorf("%w: task %s is currently active; use append, steer, or stop first", ipc.ErrBadRequest, t.ID)
	}
	launched := false
	defer func() {
		if !launched {
			o.tracker.release(t.ID)
		}
	}()

	t, err = o.store.GetTask(ctx, t.ID)
	if err != nil {
		return nil, err
	}
	repoCfg, ok := state.Config.ResolveRepo(t.Repo)
	if !ok {
		return nil, fmt.Errorf("repo %q not found in config", t.Repo)
	}

	agentName := strings.TrimSpace(req.Agent)
	if agentName == "" {
		agentName = t.Agent
	}
	if agentName == "" {
		agentName = repoCfg.EffectiveAgent(state.Config.DefaultAgent)
	}
	if _, err := state.runners.Get(agentName); err != nil {
		return nil, fmt.Errorf("%w: %v", ipc.ErrBadRequest, err)
	}

	useFresh := req.Fresh || (agentName != t.Agent) || t.SessionID == ""
	if useFresh {
		t.SessionID = ""
	}
	if req.Model != "" {
		t.Model = req.Model
	}
	t.Agent = agentName
	t.Status = store.StatusQueued
	t.LastError = ""

	docsDir := filepath.Join(state.Config.TaskDir(t.ID), "docs")
	var reviewContexts []runner.ReviewCommentContext
	var reviewTexts []string
	var maxReviewID int64

	owner, repo, hasSplit := splitOwnerRepo(t.Repo)
	if o.forgejo != nil && config.BoolVal(repoCfg.AutoCreatePR, true) && t.PRNumber == 0 {
		if !hasSplit {
			return nil, fmt.Errorf("invalid repository name %q", t.Repo)
		}
		if err := o.checkPRCapability(ctx, owner, repo); err != nil {
			return nil, err
		}
	}
	if o.forgejo != nil && hasSplit && t.PRNumber > 0 {
		revs, maxID, texts, err := o.collectNewPRReviews(ctx, owner, repo, t)
		if err != nil {
			return nil, fmt.Errorf("collect PR #%d review feedback: %w", t.PRNumber, err)
		}
		reviewContexts = revs
		maxReviewID = maxID
		reviewTexts = texts
	}

	if len(reviewContexts) == 0 && strings.TrimSpace(req.Note) == "" {
		return nil, fmt.Errorf("%w: no new PR review comments or rework note provided for %s", ipc.ErrBadRequest, t.ID)
	}
	markdown := strings.Join(append(reviewTexts, req.Note), "\n")
	refs := docs.ExtractRefs(markdown, state.Config.Docs.GDriveRemote)
	newDocFiles, _, err := o.publishStagedDocs(ctx, docsDir, refs, nil, markdown, true, nil)
	if err != nil {
		return nil, err
	}
	if len(newDocFiles) > 0 {
		if err := o.ensureDocsLinked(ctx, t.WorktreePath, docsDir); err != nil {
			return nil, err
		}
	}

	reworkTmpl, err := o.resolveTemplate(ctx, "rework", state.Config.Prompts.Rework)
	if err != nil {
		return nil, err
	}
	prompt, err := runner.RenderReworkPromptSource(reworkTmpl, t.Branch, t.BaseBranch, t.WorktreePath, reviewContexts, req.Note, newDocFiles)
	if err != nil {
		return nil, err
	}
	if maxReviewID > 0 {
		err = o.store.UpsertTaskAndSetKV(ctx, t, kvLastReviewPref+t.ID, strconv.FormatInt(maxReviewID, 10))
	} else {
		err = o.store.UpsertTask(ctx, t)
	}
	if err != nil {
		return nil, err
	}

	o.launchExecution(state, repoCfg, t, "rework", prompt, !useFresh, len(newDocFiles))
	launched = true

	modeLabel := "resuming session"
	if useFresh {
		modeLabel = "fresh session in existing worktree"
	}
	return &ipc.ActionResponse{
		OK:      true,
		TaskID:  t.ID,
		Message: fmt.Sprintf("Queued rework for %s with %s (%s, %d review items)", taskTag(t), agentName, modeLabel, len(reviewContexts)),
	}, nil
}

func (o *Orchestrator) AppendTask(ctx context.Context, taskID string, req ipc.SupplementRequest) (*ipc.ActionResponse, error) {
	ctx = o.pinRuntime(ctx)
	if strings.TrimSpace(req.Content) == "" {
		return nil, fmt.Errorf("%w: supplement content cannot be empty", ipc.ErrBadRequest)
	}
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}

	if !req.AfterTurn {
		if !o.tracker.beginSupplement(t.ID, t.Repo, true) {
			return nil, fmt.Errorf("%w: cleanup or repository removal in progress for %s", ipc.ErrBadRequest, t.ID)
		}
		defer o.tracker.endSupplement(t.ID, true)
		gen, turnState, activeRunner, proc := o.tracker.liveSnapshot(t.ID)
		if injector, ok := activeRunner.(runner.LiveInjector); ok && proc != nil {
			turnCtx := context.WithValue(ctx, runtimeContextKey{}, turnState)
			state := o.runtime(turnCtx)
			sid := proc.WaitSessionID(3 * time.Second)
			if sid == "" {
				sid = t.SessionID
			}
			if sid != "" {
				stillLive := func() bool { return o.tracker.isLiveGen(t.ID, gen, proc) }
				if !stillLive() {
					return o.queueSupplement(ctx, t.ID, "append", req.Content, false)
				}
				docsDir := filepath.Join(state.Config.TaskDir(t.ID), "docs")
				rendered, err := o.buildSupplementTurnPrompt(turnCtx, "append", []*store.Supplement{{Content: req.Content}}, t.WorktreePath, docsDir, stillLive)
				if err != nil {
					return nil, err
				}
				injectCtx := childenv.WithSecrets(turnCtx, state.Config.Forgejo.TokenEnv, state.Config.Matrix.AccessTokenEnv)
				if !stillLive() {
					return o.queueSupplement(ctx, t.ID, "append", req.Content, false)
				}
				if err := injector.Inject(injectCtx, sid, t.WorktreePath, rendered); err != nil {
					return nil, fmt.Errorf("live inject for %s: %w", t.ID, err)
				}
				return &ipc.ActionResponse{OK: true, TaskID: t.ID, Message: fmt.Sprintf("Injected supplement live into running %s session for %s", t.Agent, taskTag(t))}, nil
			}
		}
		return o.queueSupplement(ctx, t.ID, "append", req.Content, true)
	}
	return o.queueSupplement(ctx, t.ID, "append", req.Content, false)
}

func (o *Orchestrator) SteerTask(ctx context.Context, taskID string, content string) (*ipc.ActionResponse, error) {
	ctx = o.pinRuntime(ctx)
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
	if !o.tracker.beginSupplement(id, t.Repo, false) {
		return nil, fmt.Errorf("%w: cleanup or repository removal in progress for %s", ipc.ErrBadRequest, id)
	}
	defer o.tracker.endSupplement(id, false)
	state := o.state.Load()
	if _, ok := state.Config.ResolveRepo(t.Repo); !ok {
		return nil, fmt.Errorf("repo %q not found in config", t.Repo)
	}
	supID, err := o.store.EnqueueSupplement(ctx, id, kind, content)
	if err != nil {
		return nil, err
	}

	if o.afterEnqueueSupplement != nil {
		o.afterEnqueueSupplement(supID)
	}

	// Finish handing off an already committed supplement even if the caller leaves.
	ctx = context.WithoutCancel(ctx)
	for {
		o.tracker.claimMu.Lock()
		launch, ready, proc := o.tracker.announceSupplement(id, t.Repo, supID, interrupt)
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
			return &ipc.ActionResponse{OK: true, TaskID: id, Message: fmt.Sprintf("Queued %s instruction for %s", kind, id)}, nil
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
	state = o.state.Load()
	repoCfg, ok := state.Config.ResolveRepo(t.Repo)
	if !ok {
		return nil, fmt.Errorf("repo %q not found in config", t.Repo)
	}
	t.Status, t.LastError = store.StatusQueued, ""
	if err := o.store.UpsertTask(ctx, t); err != nil {
		return nil, err
	}
	o.launchExecution(state, repoCfg, t, kind, "", t.SessionID != "", 0)
	launched = true
	return &ipc.ActionResponse{OK: true, TaskID: id, Message: fmt.Sprintf("Resuming %s with %s instruction", taskTag(t), kind)}, nil
}

func (o *Orchestrator) StopTask(ctx context.Context, taskID string) (*ipc.ActionResponse, error) {
	t, err := o.resolveTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	signal, active, orphan := o.tracker.requestStop(t.ID)
	if orphan {
		defer o.tracker.release(t.ID)
		t, err = o.store.GetTask(ctx, t.ID)
		if err != nil {
			return nil, err
		}
		if t.Status == store.StatusQueued {
			now := time.Now().UTC()
			t.Status, t.LastError, t.FinishedAt = store.StatusStopped, "stopped while queued", &now
			if err := o.store.UpsertTask(ctx, t); err != nil {
				return nil, err
			}
			return &ipc.ActionResponse{OK: true, TaskID: t.ID, Message: fmt.Sprintf("Cancelled queued task %s", taskTag(t))}, nil
		}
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
	ctx = o.pinRuntime(ctx)
	state := o.runtime(ctx)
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
	repoCfg, ok := state.Config.ResolveRepo(t.Repo)
	if !ok {
		return nil, fmt.Errorf("repo %q not found in config", t.Repo)
	}
	if t.WorktreePath != "" {
		if _, statErr := os.Lstat(t.WorktreePath); statErr == nil {
			dirty, err := o.worktree.HasUncommittedChanges(ctx, t.WorktreePath)
			if err != nil {
				return nil, err
			}
			if dirty {
				return nil, fmt.Errorf("%w: worktree %s has uncommitted changes; commit or discard them before cleanup", ipc.ErrBadRequest, t.WorktreePath)
			}
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return nil, fmt.Errorf("inspect worktree %s: %w", t.WorktreePath, statErr)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := o.worktree.RemoveWorktree(ctx, repoCfg.LocalPath, t.WorktreePath); err != nil {
			return nil, fmt.Errorf("remove worktree for %s: %w", t.ID, err)
		}
	}
	if err := removeTaskArtifacts(state.Config.DataDir, t.ID, false); err != nil {
		return nil, fmt.Errorf("remove task artifacts for %s: %w", t.ID, err)
	}
	t.Status = store.StatusCleaned
	if err := o.store.UpsertTask(ctx, t); err != nil {
		return nil, err
	}

	return &ipc.ActionResponse{
		OK:      true,
		TaskID:  t.ID,
		Message: fmt.Sprintf("Cleaned local worktree and task artifacts for %s", taskTag(t)),
	}, nil
}

func (o *Orchestrator) Shutdown(ctx context.Context, req ipc.ShutdownRequest) (*ipc.ShutdownResponse, error) {
	state := o.runtime(ctx)
	after := req.AfterTask != ""
	if req.Cancel && (req.WhenIdle || after || req.Force || req.DryRun) ||
		req.DryRun && (req.WhenIdle || after || req.Force) ||
		req.WhenIdle && (after || req.Force) || after && req.Force {
		return nil, fmt.Errorf("%w: conflicting shutdown options", ipc.ErrBadRequest)
	}

	intentGen := o.power.CancelGen()
	authorizedAgent := false
	if req.FromTask != "" {
		t, err := o.resolveTask(ctx, req.FromTask)
		if err != nil {
			return nil, err
		}
		if !t.AutoShutdown && !state.Config.Power.AllowAgentShutdown {
			return &ipc.ShutdownResponse{
				Busy:    true,
				Reasons: []string{"agent-initiated shutdown is not enabled for this task or globally"},
				Message: fmt.Sprintf("Shutdown denied for task %s (auto_shutdown is disabled)", t.ID),
			}, nil
		}
		authorizedAgent = true
		if !req.Cancel && !req.DryRun && !req.Force && !after {
			if o.tracker.armShutdown(t.ID, &intentGen, false) {
				return &ipc.ShutdownResponse{Accepted: true, ArmedWhenIdle: true,
					Message: fmt.Sprintf("Shutdown armed for after task %s completes and system is idle", t.ID)}, nil
			}
		}
	}
	if after {
		t, err := o.resolveTask(ctx, req.AfterTask)
		if err != nil {
			return nil, err
		}
		o.tracker.armShutdown(t.ID, nil, true)
		if err := o.store.EnableTaskAutoShutdown(ctx, t.ID); err != nil {
			return nil, err
		}
	}
	res := o.power.Handle(ctx, power.Request{
		WhenIdle: req.WhenIdle || after, Cancel: req.Cancel, DryRun: req.DryRun, Force: req.Force,
		CallerPID: req.CallerPID, Source: req.Source, AuthorizedAgent: authorizedAgent,
		ExpectedCancelGen: &intentGen,
	})
	return &ipc.ShutdownResponse{
		Accepted:      res.Accepted,
		ArmedWhenIdle: res.ArmedWhenIdle,
		Busy:          res.Busy,
		Reasons:       res.Reasons,
		Message:       res.Message,
	}, nil
}

// =============================================================================
// Task Execution Engine
// =============================================================================

func (o *Orchestrator) resolveTask(ctx context.Context, query string) (*store.Task, error) {
	state := o.runtime(ctx)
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
		if repoCfg, ok := state.Config.ResolveRepo(parsed.Repo); ok {
			if t, err := o.store.GetTaskByRepoIssue(ctx, repoCfg.Name, parsed.IssueNumber); err == nil {
				return t, nil
			} else if !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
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

// =============================================================================
// Formatting & Utilities (Human-readable Matrix & CLI notifications)
// =============================================================================
