package runner

import (
	"fmt"
	"strings"
)

// IssueTriggerInput identifies an issue and the worktree prepared for it.
type IssueTriggerInput struct {
	Repo             string
	IssueNumber      int
	IssueURL         string
	Branch           string
	BaseBranch       string
	WorktreePath     string
	Note             string
	AutoShutdownHint string
}

// FreeformTriggerInput identifies a worktree and the goal supplied by the user.
type FreeformTriggerInput struct {
	Repo             string
	Branch           string
	BaseBranch       string
	WorktreePath     string
	Goal             string
	AutoShutdownHint string
}

const triggerInstructions = "Activate and follow the deardev skill. Use `deardev fj`, `deardev fj-api`, and `deardev fj-download` for Forgejo (issues, comments, PRs, attachments), `deardev doc pull` for Google Docs/Drive refs, `deardev mx send` for brief updates, and `deardev shutdown` only if explicitly requested. If requirements or a plan are missing or ambiguous, call `deardev mx ask` and exit cleanly. When finished (tests passed, committed, pushed, PR updated), call `deardev mx done` with a concise summary and PR link."

// BuildIssueTriggerPrompt points the agent to its issue and skill.
func BuildIssueTriggerPrompt(in IssueTriggerInput) string {
	var prompt strings.Builder
	fmt.Fprintf(&prompt, "Repo: %s\nIssue #%d: %s\nBranch: %s (base %s)\nWorktree: %s\n",
		in.Repo, in.IssueNumber, in.IssueURL, in.Branch, in.BaseBranch, in.WorktreePath)
	if note := strings.TrimSpace(in.Note); note != "" {
		fmt.Fprintf(&prompt, "Note: %s\n", note)
	}
	return finishTriggerPrompt(&prompt, in.AutoShutdownHint)
}

// BuildFreeformTriggerPrompt points the agent to its goal and skill.
func BuildFreeformTriggerPrompt(in FreeformTriggerInput) string {
	var prompt strings.Builder
	fmt.Fprintf(&prompt, "Repo: %s\nBranch: %s (base %s)\nWorktree: %s\nGoal: %s\n",
		in.Repo, in.Branch, in.BaseBranch, in.WorktreePath, strings.TrimSpace(in.Goal))
	return finishTriggerPrompt(&prompt, in.AutoShutdownHint)
}

func finishTriggerPrompt(prompt *strings.Builder, shutdownHint string) string {
	if hint := strings.TrimSpace(shutdownHint); hint != "" {
		fmt.Fprintln(prompt, hint)
	}
	fmt.Fprintln(prompt, "\n"+triggerInstructions)
	return prompt.String()
}

// BuildReviewEventPrompt wakes the agent to address requested PR changes.
func BuildReviewEventPrompt(prNumber int, prURL, reviewer string) string {
	reviewer = strings.TrimPrefix(strings.TrimSpace(reviewer), "@")
	return fmt.Sprintf("PR #%d (%s) received REQUEST_CHANGES from @%s. Follow the deardev skill: inspect the review with `deardev fj` / `deardev fj-api` (and `deardev fj-download` or `deardev doc pull` if referenced), address the feedback, push updates, and call `deardev mx done` (or `deardev mx ask` if anything is unclear).\n",
		prNumber, prURL, reviewer)
}
