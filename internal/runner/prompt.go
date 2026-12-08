package runner

import (
	"fmt"
	"strings"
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
	DocsManifestPath string
	DocFiles         []string
	AutoShutdownHint bool
}

// BuildInitialPrompt builds a direct, concise English prompt for an issue task.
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

	if len(reviews) > 0 {
		b.WriteString("\n## Review Feedback\n\n")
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

func writeDocsSection(b *strings.Builder, heading, manifestPath string, docFiles []string) {
	var files []string
	for _, f := range docFiles {
		if trimmed := strings.TrimSpace(f); trimmed != "" {
			files = append(files, trimmed)
		}
	}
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
