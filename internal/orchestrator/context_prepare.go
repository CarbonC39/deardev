package orchestrator

import (
	"context"
	"craft.lomia.uk/CarbonC/deardev/internal/docs"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
	"crypto/rand"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"
)

type issueSnapshot struct {
	prompt   string
	docCount int
}

func (o *Orchestrator) prepareIssueSnapshot(
	ctx context.Context,
	owner, repo string,
	issue *forgejo.Issue,
	explicitCommentID int64,
	allComments bool,
	docsDir string,
	branch string,
	baseBranch string,
	worktreePath string,
	templateSpec runner.TemplateSpec,
	note string,
	allowTitleOnly bool,
	autoShutdownHint bool,
) (*issueSnapshot, error) {
	state := o.runtime(ctx)
	strippedBody := forgejo.StripIgnoredSections(issue.Body, state.Config.Forgejo.IgnoreSections)

	var comments []runner.CommentContext
	var textSources []string
	if strings.TrimSpace(strippedBody) != "" {
		textSources = append(textSources, strippedBody)
	}

	var attachmentList []forgejo.Attachment
	issueAtts, err := o.forgejo.ListIssueAttachments(ctx, owner, repo, issue.Number)
	if err != nil {
		return nil, fmt.Errorf("list issue attachments: %w", err)
	}
	attachmentList = append(attachmentList, issueAtts...)

	appendComment := func(c forgejo.Comment, role string) error {
		comments = append(comments, runner.CommentContext{
			ID:        c.ID,
			Author:    c.User.Username,
			CreatedAt: c.CreatedAt.UTC().Format(time.RFC3339),
			Body:      c.Body,
			Role:      role,
		})
		textSources = append(textSources, c.Body)
		attachmentList = append(attachmentList, c.Assets...)
		cAtts, err := o.forgejo.ListCommentAttachments(ctx, owner, repo, c.ID)
		if err != nil {
			return fmt.Errorf("list attachments for comment #%d: %w", c.ID, err)
		}
		attachmentList = append(attachmentList, cAtts...)
		return nil
	}

	switch {
	case explicitCommentID > 0:
		c, err := o.forgejo.GetIssueComment(ctx, owner, repo, explicitCommentID)
		if err != nil {
			return nil, fmt.Errorf("fetch comment #%d: %w", explicitCommentID, err)
		}
		if err := appendComment(*c, "selected"); err != nil {
			return nil, err
		}

	case allComments:
		issueComments, err := o.forgejo.ListIssueComments(ctx, owner, repo, issue.Number)
		if err != nil {
			return nil, fmt.Errorf("list issue comments: %w", err)
		}
		solutionReaction := strings.TrimSpace(state.Config.Forgejo.SolutionReaction)
		for _, c := range issueComments {
			role := ""
			if solutionReaction != "" {
				reactions, err := o.forgejo.ListCommentReactions(ctx, owner, repo, c.ID)
				if err != nil {
					return nil, fmt.Errorf("list reactions for comment #%d: %w", c.ID, err)
				}
				if o.forgejo.HasReactionByAllowedUser(reactions, solutionReaction, state.Config.Forgejo.AllowedAuthors) {
					role = "approved"
				}
			}
			if err := appendComment(c, role); err != nil {
				return nil, err
			}
		}

	default:
		issueComments, err := o.forgejo.ListIssueComments(ctx, owner, repo, issue.Number)
		if err != nil {
			return nil, fmt.Errorf("list issue comments: %w", err)
		}
		for _, c := range issueComments {
			reactions, err := o.forgejo.ListCommentReactions(ctx, owner, repo, c.ID)
			if err != nil {
				return nil, fmt.Errorf("list reactions for comment #%d: %w", c.ID, err)
			}
			if o.forgejo.HasReactionByAllowedUser(reactions, state.Config.Forgejo.SolutionReaction, state.Config.Forgejo.AllowedAuthors) {
				if err := appendComment(c, "approved"); err != nil {
					return nil, err
				}
			}
		}
	}

	combinedText := strings.Join(textSources, "\n\n")

	refs := docs.ExtractRefs(combinedText, state.Config.Docs.GDriveRemote)
	docFiles, count, err := o.publishStagedDocs(ctx, docsDir, refs, attachmentList, combinedText, false, nil)
	if err != nil {
		return nil, err
	}
	if !(allowTitleOnly && strings.TrimSpace(issue.Title) != "") && strings.TrimSpace(note) == "" && strings.TrimSpace(strippedBody) == "" && len(comments) == 0 && count == 0 {
		return nil, fmt.Errorf("%w: issue #%d has empty body, no selected/pinned solution comment, and no attachments; pass a comment link or react with :%s: on a solution comment",
			ipc.ErrBadRequest, issue.Number, state.Config.Forgejo.SolutionReaction)
	}
	var manifestRel string
	if count > 0 {
		manifestRel = ".deardev-docs/CONTEXT_MANIFEST.md"
	}

	prompt, err := runner.RenderInitialPromptSource(templateSpec, runner.InitialPromptInput{
		Note:             note,
		Repo:             owner + "/" + repo,
		IssueNumber:      issue.Number,
		IssueTitle:       issue.Title,
		IssueURL:         issue.HTMLURL,
		IssueBody:        strippedBody,
		Comments:         comments,
		Branch:           branch,
		BaseBranch:       baseBranch,
		WorktreePath:     worktreePath,
		DocsManifestPath: manifestRel,
		DocFiles:         docFiles,
		AutoShutdownHint: autoShutdownHint,
	})
	if err != nil {
		return nil, err
	}

	return &issueSnapshot{
		prompt:   prompt,
		docCount: count,
	}, nil
}

const docsManifest = "CONTEXT_MANIFEST.md"

func (o *Orchestrator) publishStagedDocs(ctx context.Context, docsDir string, refs []docs.DocRef, attachments []forgejo.Attachment, markdown string, mergeExisting bool, canPublish func() bool) (files []string, count int, err error) {
	if mergeExisting && len(refs) == 0 && len(attachments) == 0 && len(forgejo.ExtractAttachmentURLs(markdown, o.runtime(ctx).Config.Forgejo.URL)) == 0 {
		return nil, 0, nil
	}
	taskDir := filepath.Dir(docsDir)
	id := filepath.Base(taskDir)
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(id))
	lock := &o.docPublishLocks[hash.Sum32()%uint32(len(o.docPublishLocks))]
	lock.Lock()
	defer lock.Unlock()

	cfg := o.runtime(ctx).Config
	if !validArtifactID(id) || filepath.Clean(docsDir) != filepath.Join(cfg.TaskDir(id), "docs") {
		return nil, 0, fmt.Errorf("invalid task docs path %q", docsDir)
	}
	tasks, err := openArtifacts(cfg.DataDir, true)
	if err != nil {
		return nil, 0, err
	}
	defer tasks.Close()
	task, err := openArtifactChild(tasks, id, true)
	if err != nil {
		return nil, 0, err
	}
	defer task.Close()
	existing, err := openArtifactChild(task, "docs", false)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, 0, err
	}
	if existing != nil {
		defer existing.Close()
	}
	stage := ".docs-stage-" + rand.Text()
	if err := task.Mkdir(stage, 0700); err != nil {
		return nil, 0, err
	}
	defer func() { err = errors.Join(err, task.RemoveAll(stage)) }()
	stageDir := filepath.Join(taskDir, stage)
	if existing != nil && mergeExisting {
		if err := fs.WalkDir(existing.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if path == "." || path == docsManifest {
				return nil
			}
			dest := filepath.Join(stage, path)
			if entry.IsDir() {
				return task.Mkdir(dest, 0700)
			}
			if entry.Type().IsRegular() {
				return task.Link(filepath.Join("docs", path), dest)
			}
			return nil
		}); err != nil {
			return nil, 0, fmt.Errorf("stage existing docs: %w", err)
		}
	}
	placeholder, err := task.OpenFile(filepath.Join(stage, docsManifest), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, 0, err
	}
	if err := placeholder.Close(); err != nil {
		return nil, 0, err
	}
	fetched, err := o.runtime(ctx).docs.FetchAll(ctx, refs, stageDir)
	if err != nil {
		return nil, 0, fmt.Errorf("fetch linked documents: %w", err)
	}
	attached, err := o.downloadForgejoAttachments(ctx, attachments, markdown, stageDir)
	if err != nil {
		return nil, 0, fmt.Errorf("download Forgejo attachments: %w", err)
	}
	fetched = append(fetched, attached...)
	if len(fetched) == 0 {
		if !mergeExisting {
			return nil, 0, task.RemoveAll("docs")
		}
		return nil, 0, nil
	}
	total, err := refreshDocsManifest(stageDir, fetched)
	if err != nil {
		return nil, 0, err
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if canPublish != nil && !canPublish() {
		return nil, 0, nil
	}
	if existing != nil {
		backup := ".docs-backup-" + rand.Text()
		if err := task.Rename("docs", backup); err != nil {
			return nil, 0, err
		}
		if err := task.Rename(stage, "docs"); err != nil {
			return nil, 0, errors.Join(err, task.Rename(backup, "docs"))
		}
		if err := task.RemoveAll(backup); err != nil {
			return nil, 0, fmt.Errorf("remove previous docs backup: %w", err)
		}
	} else if err := task.Rename(stage, "docs"); err != nil {
		return nil, 0, err
	}
	for _, doc := range fetched {
		files = append(files, ".deardev-docs/"+doc.RelName)
	}
	return files, total, nil
}

func refreshDocsManifest(dir string, fetched []docs.DownloadedDoc) (int, error) {
	sources := make(map[string]string, len(fetched))
	for _, doc := range fetched {
		sources[doc.RelName] = doc.Source
	}
	var all []docs.DownloadedDoc
	err := fs.WalkDir(os.DirFS(dir), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.Type().IsRegular() || path == docsManifest {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		source := sources[path]
		if source == "" {
			source = path
		}
		all = append(all, docs.DownloadedDoc{Source: source, LocalPath: filepath.Join(dir, path), RelName: path, SizeBytes: info.Size()})
		return nil
	})
	if err != nil {
		return 0, err
	}
	if err := os.Remove(filepath.Join(dir, docsManifest)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	_, err = docs.WriteManifest(dir, all)
	return len(all), err
}

func (o *Orchestrator) downloadForgejoAttachments(
	ctx context.Context,
	atts []forgejo.Attachment,
	markdown string,
	docsDir string,
) ([]docs.DownloadedDoc, error) {
	state := o.runtime(ctx)
	normalizeURL := func(raw string) string {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return ""
		}
		u, err := url.Parse(raw)
		if err != nil {
			return raw
		}
		if u.Scheme == "" && state.Config.Forgejo.URL != "" {
			return strings.TrimRight(state.Config.Forgejo.URL, "/") + "/" + strings.TrimLeft(raw, "/")
		}
		return u.String()
	}

	seenURL := make(map[string]struct{})
	var targets []struct {
		url  string
		name string
	}
	for _, a := range atts {
		norm := normalizeURL(a.DownloadURL)
		if norm == "" {
			continue
		}
		if _, dup := seenURL[norm]; dup {
			continue
		}
		seenURL[norm] = struct{}{}
		name := a.Name
		if name == "" {
			name = filepath.Base(norm)
		}
		targets = append(targets, struct{ url, name string }{url: norm, name: name})
	}
	for _, u := range forgejo.ExtractAttachmentURLs(markdown, state.Config.Forgejo.URL) {
		norm := normalizeURL(u)
		if norm == "" {
			continue
		}
		if _, dup := seenURL[norm]; dup {
			continue
		}
		seenURL[norm] = struct{}{}
		targets = append(targets, struct{ url, name string }{url: norm, name: filepath.Base(norm)})
	}
	if len(targets) == 0 {
		return nil, nil
	}
	if err := os.MkdirAll(docsDir, 0o700); err != nil {
		return nil, err
	}

	if o.forgejo == nil {
		return nil, errors.New("cannot download Forgejo attachments without a client")
	}
	var out []docs.DownloadedDoc
	for i, tgt := range targets {
		safeName := sanitizeFileName(tgt.name)
		if safeName == "" {
			safeName = fmt.Sprintf("attachment-%d", i+1)
		}
		dest, err := attachmentDestination(ctx, docsDir, safeName)
		if err != nil {
			return nil, err
		}
		n, err := o.forgejo.DownloadAttachment(ctx, tgt.url, dest)
		if err != nil {
			return nil, fmt.Errorf("download attachment %s: %w", tgt.name, err)
		}
		out = append(out, docs.DownloadedDoc{
			Source:    tgt.url,
			Kind:      "forgejo_attachment",
			LocalPath: dest,
			RelName:   filepath.Base(dest),
			SizeBytes: n,
		})
	}
	return out, nil
}

func attachmentDestination(ctx context.Context, dir, name string) (string, error) {
	const maxName = 120
	if len(name) > maxName {
		ext := filepath.Ext(name)
		if len(ext) >= maxName {
			ext = ""
		}
		base := name[:maxName-len(ext)]
		for !utf8.ValidString(base) && len(base) > 0 {
			base = base[:len(base)-1]
		}
		name = base + ext
	}
	for i := range 1000 {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		candidate := filepath.Join(dir, name)
		if i > 0 {
			candidate = filepath.Join(dir, fmt.Sprintf("att%d-%s", i, name))
		}
		if _, err := os.Stat(candidate); errors.Is(err, os.ErrNotExist) {
			return candidate, nil
		} else if err != nil {
			return "", err
		}
	}
	return "", fmt.Errorf("no available attachment filename for %q", name)
}

func (o *Orchestrator) collectNewPRReviews(
	ctx context.Context,
	owner, repo string,
	t *store.Task,
) ([]runner.ReviewCommentContext, int64, []string, error) {
	state := o.runtime(ctx)
	reviews, err := o.forgejo.ListPRReviews(ctx, owner, repo, t.PRNumber)
	if err != nil {
		return nil, 0, nil, err
	}
	lastID, err := o.getLastReviewID(ctx, t.ID)
	if err != nil {
		return nil, 0, nil, err
	}
	maxID := lastID
	var out []runner.ReviewCommentContext
	var rawTexts []string

	for _, rev := range reviews {
		if rev.ID <= lastID {
			continue
		}
		if rev.ID > maxID {
			maxID = rev.ID
		}
		if len(state.Config.Forgejo.AllowedAuthors) > 0 && !isAllowedUser(rev.User.Username, state.Config.Forgejo.AllowedAuthors) {
			continue
		}
		if strings.TrimSpace(rev.Body) != "" {
			out = append(out, runner.ReviewCommentContext{
				Author: rev.User.Username,
				Body:   rev.Body,
				State:  rev.State,
			})
			rawTexts = append(rawTexts, rev.Body)
		}
		comments, err := o.forgejo.ListPRReviewComments(ctx, owner, repo, t.PRNumber, rev.ID)
		if err != nil {
			return nil, 0, nil, fmt.Errorf("list review comments for review %d: %w", rev.ID, err)
		}
		for _, rc := range comments {
			if strings.TrimSpace(rc.Body) == "" {
				continue
			}
			out = append(out, runner.ReviewCommentContext{
				Author: rc.User.Username,
				Path:   rc.Path,
				Line:   rc.Line,
				Body:   rc.Body,
				State:  rev.State,
			})
			rawTexts = append(rawTexts, rc.Body)
		}
	}

	return out, maxID, rawTexts, nil
}

func (o *Orchestrator) buildSupplementTurnPrompt(ctx context.Context, kind string, sups []*store.Supplement, worktreePath, docsDir string, canPublish func() bool) (string, error) {
	state := o.runtime(ctx)
	var contents []string
	for _, sup := range sups {
		contents = append(contents, sup.Content)
	}
	markdown := strings.Join(contents, "\n")
	refs := docs.ExtractRefs(markdown, state.Config.Docs.GDriveRemote)
	newDocFiles, _, err := o.publishStagedDocs(ctx, docsDir, refs, nil, markdown, true, canPublish)
	if err != nil {
		return "", err
	}
	if len(newDocFiles) > 0 {
		if err := o.ensureDocsLinked(ctx, worktreePath, docsDir); err != nil {
			return "", err
		}
	}
	supTmpl, err := o.resolveTemplate(ctx, "supplement", state.Config.Prompts.Supplement)
	if err != nil {
		return "", err
	}
	return runner.RenderSupplementPromptSource(supTmpl, kind, contents, newDocFiles)
}

func (o *Orchestrator) ensureDocsLinked(ctx context.Context, worktreePath, docsDir string) error {
	if worktreePath == "" {
		return nil
	}
	if _, err := os.Stat(worktreePath); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if _, err := o.worktree.LinkDocsDir(ctx, worktreePath, docsDir); err != nil {
		return fmt.Errorf("link docs: %w", err)
	}
	return nil
}
