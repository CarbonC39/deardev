package orchestrator

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func (o *Orchestrator) authorizeTool(ctx context.Context, auth ipc.ToolAuth) (context.Context, *store.Task, *activeExecution, func(), error) {
	ex, turnCtx, ok := o.tracker.beginTool(auth.TaskID, auth.TaskToken)
	if !ok {
		return nil, nil, nil, nil, ipc.ErrUnauthorized
	}
	ipcCtx := ctx
	ctx, cancel := context.WithCancel(turnCtx)
	stop := context.AfterFunc(ipcCtx, cancel)
	finish := func() {
		stop()
		cancel()
		ex.tools.Done()
	}
	if ipcCtx.Err() != nil {
		cancel()
	}
	t, err := o.store.GetTask(ctx, auth.TaskID)
	if err != nil {
		finish()
		return nil, nil, nil, nil, err
	}
	return ctx, t, ex, finish, nil
}

func (o *Orchestrator) ToolMXSend(ctx context.Context, auth ipc.ToolAuth, req ipc.ToolMXMessageRequest) (*ipc.ActionResponse, error) {
	return o.toolMatrix(ctx, auth, "send", req.Message, req.Options)
}

func (o *Orchestrator) ToolMXAsk(ctx context.Context, auth ipc.ToolAuth, req ipc.ToolMXMessageRequest) (*ipc.ActionResponse, error) {
	return o.toolMatrix(ctx, auth, "ask", messageField(req.Question, req.Message), req.Options)
}

func (o *Orchestrator) ToolMXDone(ctx context.Context, auth ipc.ToolAuth, req ipc.ToolMXMessageRequest) (*ipc.ActionResponse, error) {
	return o.toolMatrix(ctx, auth, "done", messageField(req.Summary, req.Message), req.Options)
}

func messageField(preferred, fallback string) string {
	if preferred != "" {
		return preferred
	}
	return fallback
}

func (o *Orchestrator) toolMatrix(ctx context.Context, auth ipc.ToolAuth, kind, message string, options []string) (*ipc.ActionResponse, error) {
	ctx, t, ex, finish, err := o.authorizeTool(ctx, auth)
	if err != nil {
		return nil, err
	}
	defer finish()
	if kind != "ask" && len(options) != 0 {
		return nil, fmt.Errorf("%w: poll options require mx ask", ipc.ErrBadRequest)
	}
	if strings.TrimSpace(message) == "" {
		return nil, fmt.Errorf("%w: message cannot be empty", ipc.ErrBadRequest)
	}
	if o.matrix == nil {
		return nil, errors.New("Matrix is not configured")
	}
	var mentions []string
	if kind == "ask" || kind == "done" {
		ex.terminalMu.Lock()
		defer ex.terminalMu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		asked, done, _ := o.tracker.turnFlags(ex)
		switch {
		case kind == "ask" && done:
			return nil, fmt.Errorf("%w: this turn already sent completion", ipc.ErrBadRequest)
		case kind == "done" && asked:
			return nil, fmt.Errorf("%w: this turn already asked a question", ipc.ErrBadRequest)
		case kind == "done" && done:
			return &ipc.ActionResponse{OK: true, TaskID: t.ID}, nil
		}
		mentions = o.primaryMentionUsers()
	}
	if kind == "ask" {
		if o.matrixStarting.Load() {
			return nil, errors.New("Matrix is completing its initial sync. Please retry the question shortly.")
		}
		defer o.power.BeginActivity()()
		options, err = ipc.NormalizeMXAskOptions(options)
		if err != nil {
			return nil, err
		}
		if err := o.lockMX(ctx); err != nil {
			return nil, err
		}
		defer o.unlockMX()
		if len(options) != 0 {
			if err := o.ensureTaskThread(ctx, t); err != nil {
				return nil, err
			}
			if _, err := o.postPoll(ctx, store.MXPrompt{
				ThreadID: t.MatrixThreadID, ScopeKind: "task", ScopeID: t.ID,
				Question: message, Options: options,
			}, "task", mentions); err != nil {
				return nil, err
			}
			o.tracker.markAsked(ex, message)
			return &ipc.ActionResponse{OK: true, TaskID: t.ID}, nil
		}
	}

	var plain, html string
	switch kind {
	case "ask":
		plain, html = o.prominentCard("❓", "Question from the agent", t, message)
	case "done":
		o.updateDiffStat(ctx, t)
		o.discoverTaskPR(ctx, t)
		plain, html = o.completionCard(t, message)
	default:
		plain, html = message, matrix.RenderMarkdownHTML(message)
	}
	if err := o.sendTaskMentionMessage(ctx, t, "", plain, html, mentions); err != nil {
		return nil, err
	}
	switch kind {
	case "ask":
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := o.closeScopePoll(saveCtx, "task", t.ID, "a new question was asked"); err != nil {
			return nil, err
		}
		o.tracker.markAsked(ex, message)
	case "done":
		o.tracker.markDoneSent(ex)
	default:
		o.tracker.markSentUpdate(ex)
	}
	return &ipc.ActionResponse{OK: true, TaskID: t.ID}, nil
}

func (o *Orchestrator) ToolFJExec(ctx context.Context, auth ipc.ToolAuth, req ipc.ToolFJExecRequest) (*ipc.ToolFJExecResponse, error) {
	ctx, t, _, finish, err := o.authorizeTool(ctx, auth)
	if err != nil {
		return nil, err
	}
	defer finish()
	root, err := openTaskWorktree(t)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	ctx = childenv.WithSecrets(ctx, o.cfg.Forgejo.TokenEnv, o.cfg.Matrix.AccessTokenEnv)
	fj := o.cfg.Forgejo
	result, err := forgejo.RunFJ(ctx, forgejo.FJExecOptions{
		Bin: fj.FJBin, WorkDir: root.Name(), Args: req.Args, FallbackHost: o.cfg.ForgejoHost(),
		DataDir: fj.FJDataDir, AllowMerge: fj.AllowAgentMerge,
	})
	if errors.Is(err, forgejo.ErrFJBlocked) {
		return nil, fmt.Errorf("%w: %w", ipc.ErrBadRequest, err)
	}
	if err != nil {
		return nil, err
	}
	return &ipc.ToolFJExecResponse{Stdout: result.Stdout, Stderr: result.Stderr, ExitCode: result.ExitCode}, nil
}

func (o *Orchestrator) ToolFJAPI(ctx context.Context, auth ipc.ToolAuth, req ipc.ToolFJAPIRequest) (*ipc.ToolFJAPIResponse, error) {
	ctx, t, _, finish, err := o.authorizeTool(ctx, auth)
	if err != nil {
		return nil, err
	}
	defer finish()
	if o.forgejo == nil {
		return nil, errors.New("Forgejo client is not configured")
	}
	status, body, err := o.forgejo.DoRawWithPolicy(ctx, req.Method, req.Path, []byte(req.Body), forgejo.RawPolicy{
		TaskRepo: t.Repo, AllowMerge: o.cfg.Forgejo.AllowAgentMerge,
	})
	if errors.Is(err, forgejo.ErrRawBlocked) {
		return nil, fmt.Errorf("%w: %w", ipc.ErrBadRequest, err)
	}
	if err != nil {
		return nil, err
	}
	return &ipc.ToolFJAPIResponse{StatusCode: status, Body: string(body)}, nil
}

func (o *Orchestrator) ToolFJDownload(ctx context.Context, auth ipc.ToolAuth, req ipc.ToolFJDownloadRequest) (*ipc.ToolFJDownloadResponse, error) {
	ctx, t, _, finish, err := o.authorizeTool(ctx, auth)
	if err != nil {
		return nil, err
	}
	defer finish()
	if o.forgejo == nil {
		return nil, errors.New("Forgejo client is not configured")
	}
	rawURL := strings.TrimSpace(req.URL)
	u, err := url.Parse(rawURL)
	if err != nil || u.Opaque != "" || u.User != nil || u.Path == "" ||
		(u.Scheme != "" && u.Scheme != "http" && u.Scheme != "https") ||
		(u.Scheme != "" && u.Hostname() == "") || (u.Scheme == "" && u.Host != "") {
		return nil, fmt.Errorf("%w: invalid attachment URL", ipc.ErrBadRequest)
	}
	if u.IsAbs() {
		origin, _ := url.Parse(o.cfg.Forgejo.URL)
		if origin == nil || u.Scheme != origin.Scheme || !strings.EqualFold(u.Hostname(), origin.Hostname()) ||
			httpPort(u) != httpPort(origin) {
			return nil, fmt.Errorf("%w: attachment URL must use the configured Forgejo origin", ipc.ErrBadRequest)
		}
	}
	name := sanitizeFileName(path.Base(u.Path))
	if name == "" {
		name = "attachment"
	}
	output := req.OutputPath
	if output == "" {
		output = ".deardev-attachments/"
	}
	root, dest, isDir, err := openToolDestination(t, output)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if isDir {
		dest = filepath.Join(dest, name)
	}
	temp, err := os.MkdirTemp("", "deardev-attachment-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(temp)
	staged := filepath.Join(temp, "attachment")
	size, err := o.forgejo.DownloadAttachment(ctx, rawURL, staged)
	if err != nil {
		return nil, err
	}
	if err := publishToolFile(ctx, root, dest, staged); err != nil {
		return nil, err
	}
	return &ipc.ToolFJDownloadResponse{Path: filepath.Join(root.Name(), dest), SizeBytes: size}, nil
}

func httpPort(u *url.URL) string {
	if port := u.Port(); port != "" {
		return port
	}
	if u.Scheme == "https" {
		return "443"
	}
	return "80"
}

func (o *Orchestrator) ToolDocPull(ctx context.Context, auth ipc.ToolAuth, req ipc.ToolDocPullRequest) (*ipc.ToolDocPullResponse, error) {
	ctx, t, _, finish, err := o.authorizeTool(ctx, auth)
	if err != nil {
		return nil, err
	}
	defer finish()
	output := req.OutputPath
	if output == "" {
		output = ".deardev-docs/"
	}
	root, dest, isDir, err := openToolDestination(t, output)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	temp, err := os.MkdirTemp("", "deardev-document-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(temp)
	ctx = childenv.WithSecrets(ctx, o.cfg.Forgejo.TokenEnv, o.cfg.Matrix.AccessTokenEnv)
	staged, err := o.docs.PullSingle(ctx, req.Ref, temp)
	if err != nil {
		return nil, err
	}
	if isDir {
		dest = filepath.Join(dest, filepath.Base(staged))
	}
	if err := publishToolFile(ctx, root, dest, staged); err != nil {
		return nil, err
	}
	return &ipc.ToolDocPullResponse{Path: filepath.Join(root.Name(), dest)}, nil
}

func openTaskWorktree(t *store.Task) (*os.Root, error) {
	if !filepath.IsAbs(t.WorktreePath) || filepath.Clean(t.WorktreePath) == string(filepath.Separator) {
		return nil, fmt.Errorf("%w: task has no valid worktree path", ipc.ErrBadRequest)
	}
	info, err := os.Lstat(t.WorktreePath)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: worktree must be a directory", ipc.ErrBadRequest)
	}
	root, err := os.OpenRoot(t.WorktreePath)
	if err != nil {
		return nil, err
	}
	opened, err := root.Stat(".")
	if err != nil || !os.SameFile(info, opened) {
		root.Close()
		return nil, fmt.Errorf("%w: worktree changed while opening it", ipc.ErrBadRequest)
	}
	return root, nil
}

func openToolDestination(t *store.Task, output string) (*os.Root, string, bool, error) {
	invalid := fmt.Errorf("%w: output path must stay inside the task worktree", ipc.ErrBadRequest)
	isDir := strings.HasSuffix(output, string(filepath.Separator))
	for part := range strings.SplitSeq(output, string(filepath.Separator)) {
		if part == ".." {
			return nil, "", false, invalid
		}
	}
	dest := output
	if filepath.IsAbs(dest) {
		var err error
		dest, err = filepath.Rel(t.WorktreePath, dest)
		if err != nil {
			return nil, "", false, invalid
		}
	}
	dest = filepath.Clean(dest)
	if !filepath.IsLocal(dest) || strings.ContainsRune(dest, 0) {
		return nil, "", false, invalid
	}
	root, err := openTaskWorktree(t)
	if err != nil {
		return nil, "", false, err
	}
	component := ""
	for part := range strings.SplitSeq(dest, string(filepath.Separator)) {
		component = filepath.Join(component, part)
		info, err := root.Lstat(component)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil || info.Mode()&os.ModeSymlink != 0 || (component != dest && !info.IsDir()) {
			root.Close()
			return nil, "", false, invalid
		}
		if component == dest {
			isDir = isDir || info.IsDir()
		}
	}
	return root, dest, isDir, nil
}

// Stage remote I/O separately, then publish atomically through the rooted worktree.
func publishToolFile(ctx context.Context, root *os.Root, dest, staged string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := filepath.Dir(dest)
	if err := root.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	in, err := os.Open(staged)
	if err != nil {
		return err
	}
	defer in.Close()
	temp := filepath.Join(dir, ".deardev-tmp-"+rand.Text())
	out, err := root.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer root.Remove(temp)
	_, copyErr := io.Copy(out, in)
	if err := errors.Join(copyErr, out.Close()); err != nil {
		return err
	}
	return root.Rename(temp, dest)
}
