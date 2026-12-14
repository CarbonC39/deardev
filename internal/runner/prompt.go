package runner

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"text/template"
)

// CommentContext represents an issue comment included in a task prompt.
type CommentContext struct {
	ID        int64
	Author    string
	CreatedAt string
	Body      string
}

// ReviewCommentContext represents an inline or summary PR review comment.
type ReviewCommentContext struct {
	Author string
	Path   string
	Line   int
	Body   string
	State  string
}

// InitialPromptInput provides the context used to assemble the initial task prompt.
type InitialPromptInput struct {
	Repo             string
	IssueNumber      int
	IssueTitle       string
	IssueURL         string
	IssueBody        string
	SolutionComments []CommentContext
	AllComments      []CommentContext
	Branch           string
	BaseBranch       string
	WorktreePath     string
	DocsManifestPath string
	DocFiles         []string
	AutoShutdownHint bool
}

// InitialTemplateData is the data context exposed to user-defined initial prompt templates.
// Example:
//
//	You are the foreman. Docs: {{.Docs}}. Goal: {{.Goal}}
type InitialTemplateData struct {
	Repo          string
	IssueNumber   int
	IssueTitle    string
	IssueURL      string
	IssueBody     string
	ApprovedPlan  string
	Comments      string
	Goal          string
	Docs          string
	DocFiles      []string
	DocsManifest  string
	Branch        string
	BaseBranch    string
	WorktreePath  string
	DefaultPrompt string
}

// ReworkTemplateData is the data context exposed to user-defined rework prompt templates.
type ReworkTemplateData struct {
	Branch        string
	BaseBranch    string
	WorktreePath  string
	Reviews       string
	ReviewItems   []ReviewCommentContext
	Note          string
	Docs          string
	DocFiles      []string
	DefaultPrompt string
}

// SupplementTemplateData is the data context exposed to user-defined supplement prompt templates.
type SupplementTemplateData struct {
	Kind          string
	Content       string
	Contents      []string
	Docs          string
	DocFiles      []string
	DefaultPrompt string
}

// BuildInitialPrompt builds the default concise English prompt for an issue task.
func BuildInitialPrompt(in InitialPromptInput) string {
	var b strings.Builder

	if in.Repo != "" {
		fmt.Fprintf(&b, "Repository: %s\n", in.Repo)
	}
	if in.IssueNumber > 0 || in.IssueTitle != "" {
		b.WriteString("Issue: ")
		if in.IssueNumber > 0 {
			fmt.Fprintf(&b, "#%d", in.IssueNumber)
			if title := strings.TrimSpace(in.IssueTitle); title != "" {
				fmt.Fprintf(&b, " %s", title)
			}
		} else {
			b.WriteString(strings.TrimSpace(in.IssueTitle))
		}
		if in.IssueURL != "" {
			fmt.Fprintf(&b, " (%s)", in.IssueURL)
		}
		b.WriteByte('\n')
	}
	if in.Branch != "" {
		fmt.Fprintf(&b, "Branch: %s", in.Branch)
		if in.BaseBranch != "" {
			fmt.Fprintf(&b, " (base: %s)", in.BaseBranch)
		}
		b.WriteByte('\n')
	}

	if body := strings.TrimSpace(in.IssueBody); body != "" {
		b.WriteString("\n## Issue\n\n")
		b.WriteString(body)
		b.WriteByte('\n')
	}

	if len(in.SolutionComments) > 0 {
		b.WriteString("\n## Approved Plan\n\n")
		writeComments(&b, in.SolutionComments)
	}

	if len(in.AllComments) > 0 {
		b.WriteString("\n## Comments\n\n")
		writeComments(&b, in.AllComments)
	}

	writeDocsSection(&b, "## Reference Docs", in.DocsManifestPath, in.DocFiles)

	b.WriteString("\n## Instructions\n\n")
	b.WriteString("- Implement the task and verify with relevant tests/checks.\n")
	if in.Branch != "" {
		fmt.Fprintf(&b, "- Commit and push your changes to `%s`.\n", in.Branch)
	} else {
		b.WriteString("- Commit and push your changes to the current branch.\n")
	}
	if in.BaseBranch != "" && in.IssueNumber > 0 {
		fmt.Fprintf(&b, "- Open or update a PR targeting `%s` with `Closes #%d`.\n", in.BaseBranch, in.IssueNumber)
	} else if in.BaseBranch != "" {
		fmt.Fprintf(&b, "- Open or update a PR targeting `%s`.\n", in.BaseBranch)
	}
	if in.AutoShutdownHint {
		b.WriteString("- When finished, you may run `deardev shutdown --from-task \"$DEARDEV_TASK_ID\"`.\n")
	}

	return strings.TrimSpace(b.String()) + "\n"
}

// RenderInitialPrompt renders a custom Go text/template (loaded from file path or inline string)
// with InitialTemplateData. If templateSpec is empty, returns BuildInitialPrompt(in).
func RenderInitialPrompt(templateSpec string, in InitialPromptInput) (string, error) {
	defaultPrompt := BuildInitialPrompt(in)
	tmplSrc, err := LoadTemplateSource(templateSpec)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(tmplSrc) == "" {
		return defaultPrompt, nil
	}
	return executePromptTemplate("initial", tmplSrc, buildInitialTemplateData(in, defaultPrompt))
}

func buildInitialTemplateData(in InitialPromptInput, defaultPrompt string) InitialTemplateData {
	var planBuf strings.Builder
	writeComments(&planBuf, in.SolutionComments)
	approvedPlan := strings.TrimSpace(planBuf.String())

	var commBuf strings.Builder
	writeComments(&commBuf, in.AllComments)
	comments := strings.TrimSpace(commBuf.String())

	var goalParts []string
	if title := strings.TrimSpace(in.IssueTitle); title != "" {
		goalParts = append(goalParts, title)
	}
	if body := strings.TrimSpace(in.IssueBody); body != "" {
		goalParts = append(goalParts, body)
	}
	if approvedPlan != "" {
		goalParts = append(goalParts, approvedPlan)
	}
	if comments != "" {
		goalParts = append(goalParts, comments)
	}

	docFiles := cleanDocFiles(in.DocFiles)
	return InitialTemplateData{
		Repo:          in.Repo,
		IssueNumber:   in.IssueNumber,
		IssueTitle:    strings.TrimSpace(in.IssueTitle),
		IssueURL:      in.IssueURL,
		IssueBody:     strings.TrimSpace(in.IssueBody),
		ApprovedPlan:  approvedPlan,
		Comments:      comments,
		Goal:          strings.Join(goalParts, "\n\n"),
		Docs:          strings.Join(docFiles, "\n"),
		DocFiles:      docFiles,
		DocsManifest:  in.DocsManifestPath,
		Branch:        in.Branch,
		BaseBranch:    in.BaseBranch,
		WorktreePath:  in.WorktreePath,
		DefaultPrompt: defaultPrompt,
	}
}

// BuildReworkPrompt builds a concise English prompt for addressing PR review feedback.
func BuildReworkPrompt(branch, baseBranch string, reviews []ReviewCommentContext, note string, newDocFiles []string) string {
	var b strings.Builder

	if branch != "" {
		fmt.Fprintf(&b, "Rework branch `%s`", branch)
		if baseBranch != "" {
			fmt.Fprintf(&b, " (base: `%s`)", baseBranch)
		}
		b.WriteString(":\n")
	} else {
		b.WriteString("Address the rework feedback below:\n")
	}

	if formatted := formatReviewFeedback(reviews); formatted != "" {
		b.WriteString("\n## Review Feedback\n\n")
		b.WriteString(formatted)
		b.WriteByte('\n')
	}

	if trimmed := strings.TrimSpace(note); trimmed != "" {
		b.WriteString("\n## Additional Notes\n\n")
		b.WriteString(trimmed)
		b.WriteByte('\n')
	}

	writeDocsSection(&b, "## New Reference Docs", "", newDocFiles)

	b.WriteString("\n## Instructions\n\n")
	b.WriteString("- Apply the fixes, re-run verification checks, and push the updated commits.\n")

	return strings.TrimSpace(b.String()) + "\n"
}

// RenderReworkPrompt renders a custom rework prompt template or falls back to BuildReworkPrompt.
func RenderReworkPrompt(templateSpec, branch, baseBranch, worktreePath string, reviews []ReviewCommentContext, note string, newDocFiles []string) (string, error) {
	defaultPrompt := BuildReworkPrompt(branch, baseBranch, reviews, note, newDocFiles)
	tmplSrc, err := LoadTemplateSource(templateSpec)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(tmplSrc) == "" {
		return defaultPrompt, nil
	}

	docFiles := cleanDocFiles(newDocFiles)
	data := ReworkTemplateData{
		Branch:        branch,
		BaseBranch:    baseBranch,
		WorktreePath:  worktreePath,
		Reviews:       formatReviewFeedback(reviews),
		ReviewItems:   reviews,
		Note:          strings.TrimSpace(note),
		Docs:          strings.Join(docFiles, "\n"),
		DocFiles:      docFiles,
		DefaultPrompt: defaultPrompt,
	}
	return executePromptTemplate("rework", tmplSrc, data)
}

// BuildSupplementPrompt wraps a follow-up or steering update in concise English.
func BuildSupplementPrompt(kind string, contents []string, newDocFiles []string) string {
	var b strings.Builder

	if strings.EqualFold(strings.TrimSpace(kind), "steer") {
		b.WriteString("## Steering Update\n\n")
	} else {
		b.WriteString("## Follow-up\n\n")
	}

	for _, c := range contents {
		if trimmed := strings.TrimSpace(c); trimmed != "" {
			b.WriteString(trimmed)
			b.WriteString("\n\n")
		}
	}

	writeDocsSection(&b, "## New Reference Docs", "", newDocFiles)

	b.WriteString("## Instructions\n\n")
	b.WriteString("- Incorporate this update, verify your changes, and update the branch/PR.\n")

	return strings.TrimSpace(b.String()) + "\n"
}

// RenderSupplementPrompt renders a custom supplement template or falls back to BuildSupplementPrompt.
func RenderSupplementPrompt(templateSpec, kind string, contents []string, newDocFiles []string) (string, error) {
	defaultPrompt := BuildSupplementPrompt(kind, contents, newDocFiles)
	tmplSrc, err := LoadTemplateSource(templateSpec)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(tmplSrc) == "" {
		return defaultPrompt, nil
	}

	var cleaned []string
	for _, c := range contents {
		if t := strings.TrimSpace(c); t != "" {
			cleaned = append(cleaned, t)
		}
	}
	docFiles := cleanDocFiles(newDocFiles)
	data := SupplementTemplateData{
		Kind:          kind,
		Content:       strings.Join(cleaned, "\n\n"),
		Contents:      cleaned,
		Docs:          strings.Join(docFiles, "\n"),
		DocFiles:      docFiles,
		DefaultPrompt: defaultPrompt,
	}
	return executePromptTemplate("supplement", tmplSrc, data)
}

// ValidateTemplate checks that templateSpec (empty, file path, or inline template) parses cleanly.
func ValidateTemplate(templateSpec string) error {
	src, err := LoadTemplateSource(templateSpec)
	if err != nil {
		return err
	}
	if strings.TrimSpace(src) == "" {
		return nil
	}
	if _, err := template.New("validate").Option("missingkey=error").Parse(src); err != nil {
		return fmt.Errorf("parse prompt template: %w", err)
	}
	return nil
}

// LoadTemplateSource loads template text from disk when spec looks like a path or points to an
// existing regular file (read fresh on every call for hot-reloading); otherwise returns spec inline.
func LoadTemplateSource(spec string) (string, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return "", nil
	}
	if strings.ContainsAny(trimmed, "\r\n") || strings.Contains(trimmed, "{{") {
		return spec, nil
	}

	expanded := expandUserHome(trimmed)
	looksLikePath := strings.HasPrefix(trimmed, "/") ||
		strings.HasPrefix(trimmed, "~/") ||
		strings.HasPrefix(trimmed, "./") ||
		strings.HasPrefix(trimmed, "../") ||
		strings.HasSuffix(trimmed, ".tmpl") ||
		strings.HasSuffix(trimmed, ".md") ||
		strings.HasSuffix(trimmed, ".txt")

	if info, err := os.Stat(expanded); err == nil {
		const maxSize = 1 << 20
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("prompt template %s must be a regular file", expanded)
		}
		if info.Size() > maxSize {
			return "", fmt.Errorf("prompt template %s exceeds 1 MiB", expanded)
		}
		f, err := os.OpenFile(expanded, os.O_RDONLY|syscall.O_NONBLOCK, 0)
		if err != nil {
			return "", err
		}
		defer f.Close()
		opened, err := f.Stat()
		if err != nil {
			return "", err
		}
		if !opened.Mode().IsRegular() {
			return "", fmt.Errorf("prompt template %s must be a regular file", expanded)
		}
		raw, err := io.ReadAll(io.LimitReader(f, maxSize+1))
		if len(raw) > maxSize {
			return "", fmt.Errorf("prompt template %s exceeds 1 MiB", expanded)
		}
		if err != nil {
			return "", fmt.Errorf("read prompt template %s: %w", expanded, err)
		}
		return string(raw), nil
	} else if looksLikePath || !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("read prompt template %s: %w", expanded, err)
	}

	return spec, nil
}

func executePromptTemplate(name, src string, data any) (string, error) {
	tmpl, err := template.New(name).Option("missingkey=error").Parse(src)
	if err != nil {
		return "", fmt.Errorf("parse %s prompt template: %w", name, err)
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("render %s prompt template: %w", name, err)
	}
	out := strings.TrimSpace(buf.String())
	if out == "" {
		return "", fmt.Errorf("rendered %s prompt template is empty", name)
	}
	return out + "\n", nil
}

func expandUserHome(p string) string {
	if strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

func formatReviewFeedback(reviews []ReviewCommentContext) string {
	if len(reviews) == 0 {
		return ""
	}
	var b strings.Builder
	for _, rev := range reviews {
		var prefix []string
		if rev.Path != "" {
			if rev.Line > 0 {
				prefix = append(prefix, fmt.Sprintf("`%s:%d`", rev.Path, rev.Line))
			} else {
				prefix = append(prefix, fmt.Sprintf("`%s`", rev.Path))
			}
		}
		if rev.Author != "" {
			prefix = append(prefix, "@"+rev.Author)
		}
		body := strings.TrimSpace(rev.Body)
		if len(prefix) > 0 {
			fmt.Fprintf(&b, "- %s: %s\n", strings.Join(prefix, " "), body)
		} else {
			fmt.Fprintf(&b, "- %s\n", body)
		}
	}
	return strings.TrimSpace(b.String())
}

func writeComments(b *strings.Builder, comments []CommentContext) {
	for _, c := range comments {
		if c.Author != "" {
			fmt.Fprintf(b, "### @%s\n", c.Author)
		}
		if body := strings.TrimSpace(c.Body); body != "" {
			b.WriteString(body)
			b.WriteString("\n\n")
		}
	}
}

func cleanDocFiles(docFiles []string) []string {
	var files []string
	for _, f := range docFiles {
		if trimmed := strings.TrimSpace(f); trimmed != "" {
			files = append(files, trimmed)
		}
	}
	return files
}

func writeDocsSection(b *strings.Builder, heading, manifestPath string, docFiles []string) {
	files := cleanDocFiles(docFiles)
	if manifestPath == "" && len(files) == 0 {
		return
	}
	fmt.Fprintf(b, "\n%s\n\n", heading)
	if manifestPath != "" {
		fmt.Fprintf(b, "- Manifest: `%s`\n", manifestPath)
	}
	for _, f := range files {
		fmt.Fprintf(b, "- `%s`\n", f)
	}
	b.WriteString("\nDo not commit `.deardev-docs`.\n")
}
