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
	"text/template/parse"
)

// CommentContext represents an issue comment included in a task prompt.
type CommentContext struct {
	ID        int64
	Author    string
	CreatedAt string
	Body      string
	Role      string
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
	Note             string
	Repo             string
	IssueNumber      int
	IssueTitle       string
	IssueURL         string
	IssueBody        string
	Comments         []CommentContext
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
	Note          string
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

	if comments := resolveInitialComments(in); len(comments) > 0 {
		b.WriteString("\n## Comments\n\n")
		writeComments(&b, comments)
	}

	writeDocsSection(&b, "## Reference Docs", in.DocsManifestPath, in.DocFiles)
	if note := strings.TrimSpace(in.Note); note != "" {
		if b.Len() > 0 {
			context := strings.TrimRight(b.String(), "\n")
			b.Reset()
			b.WriteString(context)
			b.WriteString("\n\n")
		}
		b.WriteString(note + "\n")
	}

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

	return strings.TrimSpace(b.String()) + "\n"
}

// RenderInitialPrompt renders a custom Go text/template (loaded from file path or inline string)
// with InitialTemplateData. If templateSpec is empty, returns BuildInitialPrompt(in).
func RenderInitialPrompt(templateSpec string, in InitialPromptInput) (string, error) {
	return RenderInitialPromptSource(TemplateSpec{Body: templateSpec}, in)
}

type TemplateSpec struct {
	Body    string
	Literal bool
}

func (s TemplateSpec) source() (string, error) {
	if s.Literal {
		return s.Body, nil
	}
	return LoadTemplateSource(s.Body)
}

func RenderInitialPromptSource(spec TemplateSpec, in InitialPromptInput) (string, error) {
	defaultPrompt := BuildInitialPrompt(in)
	src, err := spec.source()
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(src) == "" {
		return defaultPrompt, nil
	}

	data := buildInitialTemplateData(in, defaultPrompt)
	out, err := renderPromptTemplate("initial", src, data)
	if err != nil {
		return "", err
	}
	if data.Note != "" {
		note := data.Note
		data.Note = ""
		in.Note = ""
		data.DefaultPrompt = BuildInitialPrompt(in)
		without, baselineErr := renderPromptTemplate("initial", src, data)
		if baselineErr == nil && strings.TrimSpace(out) == strings.TrimSpace(without) {
			out = strings.TrimRight(out, "\n") + "\n\n" + note
		}
	}
	return checkedPrompt("initial", out)
}

func buildInitialTemplateData(in InitialPromptInput, defaultPrompt string) InitialTemplateData {
	resolved := resolveInitialComments(in)

	var approved []CommentContext
	for _, c := range resolved {
		if isSpecialCommentRole(c.Role) {
			approved = append(approved, c)
		}
	}

	var planBuf strings.Builder
	writeComments(&planBuf, approved)
	approvedPlan := strings.TrimSpace(planBuf.String())

	var commBuf strings.Builder
	writeComments(&commBuf, resolved)
	comments := strings.TrimSpace(commBuf.String())

	var goalParts []string
	if title := strings.TrimSpace(in.IssueTitle); title != "" {
		goalParts = append(goalParts, title)
	}
	if body := strings.TrimSpace(in.IssueBody); body != "" {
		goalParts = append(goalParts, body)
	}
	if comments != "" {
		goalParts = append(goalParts, comments)
	}

	docFiles := cleanDocFiles(in.DocFiles)
	return InitialTemplateData{
		Repo:          in.Repo,
		Note:          strings.TrimSpace(in.Note),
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
	return RenderReworkPromptSource(TemplateSpec{Body: templateSpec}, branch, baseBranch, worktreePath, reviews, note, newDocFiles)
}

func RenderReworkPromptSource(spec TemplateSpec, branch, baseBranch, worktreePath string, reviews []ReviewCommentContext, note string, newDocFiles []string) (string, error) {
	defaultPrompt := BuildReworkPrompt(branch, baseBranch, reviews, note, newDocFiles)
	tmplSrc, err := spec.source()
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

// BuildSupplementPrompt formats a follow-up or steering update verbatim with optional new reference docs.
func BuildSupplementPrompt(kind string, contents []string, newDocFiles []string) string {
	cleaned := cleanSupplementContents(contents)

	var b strings.Builder
	if len(cleaned) > 0 {
		b.WriteString(strings.Join(cleaned, "\n\n"))
		b.WriteByte('\n')
	}

	writeDocsSection(&b, "## New Reference Docs", "", newDocFiles)

	if b.Len() == 0 {
		return ""
	}
	out := b.String()
	if len(cleaned) == 0 {
		out = strings.TrimLeft(out, "\r\n")
	}
	out = strings.TrimRight(out, "\r\n")
	if out == "" {
		return ""
	}
	return out + "\n"
}

// RenderSupplementPrompt renders a custom supplement template or falls back to BuildSupplementPrompt.
func RenderSupplementPrompt(templateSpec, kind string, contents []string, newDocFiles []string) (string, error) {
	return RenderSupplementPromptSource(TemplateSpec{Body: templateSpec}, kind, contents, newDocFiles)
}

func RenderSupplementPromptSource(spec TemplateSpec, kind string, contents []string, newDocFiles []string) (string, error) {
	defaultPrompt := BuildSupplementPrompt(kind, contents, newDocFiles)
	tmplSrc, err := spec.source()
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(tmplSrc) == "" {
		return defaultPrompt, nil
	}

	cleaned := cleanSupplementContents(contents)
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
	out, err := renderPromptTemplate(name, src, data)
	if err != nil {
		return "", err
	}
	return checkedPrompt(name, out)
}

const (
	maxTemplateBytes    = 1 << 20
	maxTemplateASTNodes = 512
	maxTemplateDepth    = 12
	maxRangeDepth       = 2
)

type promptBuffer struct{ buf bytes.Buffer }

func (b *promptBuffer) Write(p []byte) (int, error) {
	if len(p) > maxTemplateBytes-b.buf.Len() {
		return 0, errors.New("rendered prompt exceeds 1 MiB")
	}
	return b.buf.Write(p)
}

func renderPromptTemplate(name, src string, data any) (string, error) {
	if len(src) > maxTemplateBytes {
		return "", fmt.Errorf("parse %s prompt template: template source exceeds 1 MiB", name)
	}
	tmpl, err := template.New(name).Option("missingkey=error").Parse(src)
	if err != nil {
		return "", fmt.Errorf("parse %s prompt template: %w", name, err)
	}
	if err := validateTemplateAST(tmpl); err != nil {
		return "", fmt.Errorf("parse %s prompt template: %w", name, err)
	}
	var buf promptBuffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("render %s prompt template: %w", name, err)
	}
	return buf.buf.String(), nil
}

func validateTemplateAST(tmpl *template.Template) error {
	if tmpl == nil || tmpl.Tree == nil || tmpl.Tree.Root == nil {
		return nil
	}
	if len(tmpl.Templates()) > 1 {
		return errors.New("nested template definitions ({{define}}/{{block}}) are not allowed")
	}
	nodes := 0
	var walk func(n parse.Node, depth, rangeDepth int) error
	walk = func(n parse.Node, depth, rangeDepth int) error {
		if n == nil {
			return nil
		}
		nodes++
		if nodes > maxTemplateASTNodes {
			return fmt.Errorf("template exceeds maximum AST complexity (%d nodes)", maxTemplateASTNodes)
		}
		if depth > maxTemplateDepth {
			return fmt.Errorf("template nesting exceeds maximum depth (%d)", maxTemplateDepth)
		}
		switch node := n.(type) {
		case *parse.ListNode:
			if node == nil {
				return nil
			}
			for _, child := range node.Nodes {
				if err := walk(child, depth+1, rangeDepth); err != nil {
					return err
				}
			}
		case *parse.TemplateNode:
			if node == nil {
				return nil
			}
			return errors.New("{{template}} invocations are not allowed")
		case *parse.ActionNode:
			if node == nil {
				return nil
			}
			return walk(node.Pipe, depth+1, rangeDepth)
		case *parse.PipeNode:
			if node == nil {
				return nil
			}
			for _, cmd := range node.Cmds {
				if err := walk(cmd, depth+1, rangeDepth); err != nil {
					return err
				}
			}
		case *parse.CommandNode:
			if node == nil {
				return nil
			}
			if len(node.Args) > 0 {
				if id, ok := node.Args[0].(*parse.IdentifierNode); ok && id.Ident == "printf" {
					if err := checkPrintfArgs(node.Args[1:]); err != nil {
						return err
					}
				}
			}
			for _, arg := range node.Args {
				if err := walk(arg, depth+1, rangeDepth); err != nil {
					return err
				}
			}
		case *parse.IfNode:
			if node == nil {
				return nil
			}
			if err := walk(node.Pipe, depth+1, rangeDepth); err != nil {
				return err
			}
			if err := walk(node.List, depth+1, rangeDepth); err != nil {
				return err
			}
			return walk(node.ElseList, depth+1, rangeDepth)
		case *parse.WithNode:
			if node == nil {
				return nil
			}
			if err := walk(node.Pipe, depth+1, rangeDepth); err != nil {
				return err
			}
			if err := walk(node.List, depth+1, rangeDepth); err != nil {
				return err
			}
			return walk(node.ElseList, depth+1, rangeDepth)
		case *parse.RangeNode:
			if node == nil {
				return nil
			}
			if rangeDepth+1 > maxRangeDepth {
				return fmt.Errorf("nested {{range}} depth exceeds maximum (%d)", maxRangeDepth)
			}
			if err := walk(node.Pipe, depth+1, rangeDepth+1); err != nil {
				return err
			}
			if err := walk(node.List, depth+1, rangeDepth+1); err != nil {
				return err
			}
			return walk(node.ElseList, depth+1, rangeDepth)
		}
		return nil
	}
	return walk(tmpl.Tree.Root, 0, 0)
}

func checkPrintfArgs(args []parse.Node) error {
	if len(args) == 0 {
		return nil
	}
	strNode, ok := args[0].(*parse.StringNode)
	if !ok {
		return errors.New("printf format must be a string literal")
	}
	s := strNode.Text
	for i := 0; i < len(s); i++ {
		if s[i] != '%' {
			continue
		}
		if i+1 < len(s) && s[i+1] == '%' {
			i++
			continue
		}
		j := i + 1
		for j < len(s) && strings.ContainsRune("+-# 0", rune(s[j])) {
			j++
		}
		width := 0
		for j < len(s) && s[j] >= '0' && s[j] <= '9' {
			width = width*10 + int(s[j]-'0')
			if width > 1024 {
				return errors.New("printf width exceeds 1024")
			}
			j++
		}
		if j < len(s) && s[j] == '*' {
			return errors.New("dynamic printf width (*) is not allowed")
		}
	}
	return nil
}

func checkedPrompt(name, out string) (string, error) {
	out = strings.TrimSpace(out)
	if out == "" {
		return "", fmt.Errorf("rendered %s prompt template is empty", name)
	}
	if len(out)+1 > maxTemplateBytes {
		return "", errors.New("rendered prompt exceeds 1 MiB")
	}
	return out + "\n", nil
}

// ValidateTemplateForKind dry-runs a template against representative data.
func ValidateTemplateForKind(kind, src string, literal bool) error {
	spec := TemplateSpec{Body: src, Literal: literal}
	body, err := spec.source()
	if err != nil {
		return err
	}
	if strings.TrimSpace(body) == "" {
		return errors.New("template body is empty")
	}
	if len(body) > maxTemplateBytes {
		return errors.New("template body exceeds 1 MiB")
	}
	spec = TemplateSpec{Body: body, Literal: true}
	docs := []string{"reference.md"}
	switch kind {
	case "", "initial":
		comments := []CommentContext{
			{ID: 1, Author: "reviewer", CreatedAt: "2026-01-01", Body: "Approved implementation plan", Role: "approved"},
			{ID: 2, Author: "author", CreatedAt: "2026-01-02", Body: "Additional discussion context"},
		}
		in := InitialPromptInput{Repo: "owner/repo", IssueNumber: 1, IssueTitle: "Example issue", IssueURL: "https://forge.example/owner/repo/issues/1",
			IssueBody: "Issue details", Note: "Dispatch guidance", Comments: comments, Branch: "work", BaseBranch: "trunk",
			WorktreePath: "/workspace/work", DocsManifestPath: "manifest.md", DocFiles: docs}
		_, err = executePromptTemplate("initial", body, buildInitialTemplateData(in, BuildInitialPrompt(in)))
	case "rework":
		_, err = RenderReworkPromptSource(spec, "work", "trunk", "/workspace/work", []ReviewCommentContext{{Author: "reviewer", Path: "main.go", Line: 1, Body: "Example feedback", State: "REQUEST_CHANGES"}}, "Rework guidance", docs)
	case "supplement":
		_, err = RenderSupplementPromptSource(spec, "append", []string{"Follow-up guidance"}, docs)
	default:
		return fmt.Errorf("invalid template kind %q (expected initial, rework, or supplement)", kind)
	}
	return err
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

func cleanSupplementContents(contents []string) []string {
	var cleaned []string
	for _, c := range contents {
		if strings.TrimSpace(c) == "" {
			continue
		}
		cleaned = append(cleaned, strings.TrimRight(c, "\r\n"))
	}
	return cleaned
}

func isSpecialCommentRole(role string) bool {
	role = strings.TrimSpace(role)
	return role == "approved" || role == "selected"
}

func resolveInitialComments(in InitialPromptInput) []CommentContext {
	var raw []CommentContext
	if len(in.Comments) > 0 {
		raw = in.Comments
	} else {
		for _, c := range in.SolutionComments {
			if strings.TrimSpace(c.Role) == "" {
				c.Role = "approved"
			}
			raw = append(raw, c)
		}
		for _, c := range in.AllComments {
			c.Role = ""
			raw = append(raw, c)
		}
	}
	out := make([]CommentContext, 0, len(raw))
	idxByID := make(map[int64]int, len(raw))
	for _, c := range raw {
		if c.ID != 0 {
			if idx, ok := idxByID[c.ID]; ok {
				if !isSpecialCommentRole(out[idx].Role) && isSpecialCommentRole(c.Role) {
					out[idx].Role = strings.TrimSpace(c.Role)
				}
				continue
			}
			idxByID[c.ID] = len(out)
		}
		out = append(out, c)
	}
	return out
}

func writeComments(b *strings.Builder, comments []CommentContext) {
	for _, c := range comments {
		role := strings.TrimSpace(c.Role)
		switch {
		case c.Author != "" && role != "":
			fmt.Fprintf(b, "### @%s (%s)\n", c.Author, role)
		case c.Author != "":
			fmt.Fprintf(b, "### @%s\n", c.Author)
		case role != "":
			fmt.Fprintf(b, "### (%s)\n", role)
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
