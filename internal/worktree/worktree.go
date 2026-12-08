package worktree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

// Slugify converts a title into a lowercase ASCII kebab-case slug.
// Non-ASCII and special characters are treated as separators and collapsed.
// If the resulting slug is empty, it falls back to "task".
// If maxLen > 0, the slug is truncated to at most maxLen bytes without a trailing hyphen.
func Slugify(title string, maxLen int) string {
	var b strings.Builder
	prevHyphen := true // suppresses leading hyphens

	for i := 0; i < len(title); i++ {
		c := title[i]
		switch {
		case c >= 'A' && c <= 'Z':
			b.WriteByte(c + ('a' - 'A'))
			prevHyphen = false
		case (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'):
			b.WriteByte(c)
			prevHyphen = false
		default:
			if !prevHyphen {
				b.WriteByte('-')
				prevHyphen = true
			}
		}
	}

	slug := strings.Trim(b.String(), "-")
	if slug == "" {
		slug = "task"
	}

	if maxLen > 0 && len(slug) > maxLen {
		slug = strings.TrimRight(slug[:maxLen], "-")
		if slug == "" {
			if maxLen >= len("task") {
				slug = "task"
			} else {
				slug = "task"[:maxLen]
			}
		}
	}

	return slug
}

// BranchName formats a worktree branch name such as "deardev/issue-42-fix-auth-race".
func BranchName(prefix string, issueNum int, title string) string {
	prefix = strings.Trim(strings.TrimSpace(prefix), "/")
	if prefix == "" {
		prefix = "deardev"
	}
	slug := Slugify(title, 50)
	if issueNum > 0 {
		return fmt.Sprintf("%s/issue-%d-%s", prefix, issueNum, slug)
	}
	return fmt.Sprintf("%s/%s", prefix, slug)
}

// Manager manages git worktrees, doc symlinks, and branch status queries.
type Manager struct{}

// NewManager creates a new worktree Manager.
func NewManager() *Manager {
	return &Manager{}
}

// EnsureWorktree creates worktreePath on branch if it does not already exist.
// If worktreePath is already a valid git worktree, it returns created=false, nil.
func (m *Manager) EnsureWorktree(ctx context.Context, repoPath, worktreePath, branch, baseBranch, bootstrapCmd string) (bool, error) {
	if strings.TrimSpace(repoPath) == "" {
		return false, errors.New("repoPath is required")
	}
	if strings.TrimSpace(worktreePath) == "" {
		return false, errors.New("worktreePath is required")
	}
	if strings.TrimSpace(branch) == "" {
		return false, errors.New("branch is required")
	}
	if strings.TrimSpace(baseBranch) == "" {
		baseBranch = "main"
	}

	if m.isValidWorktree(ctx, worktreePath) {
		return false, nil
	}

	if err := os.MkdirAll(filepath.Dir(worktreePath), 0o755); err != nil {
		return false, fmt.Errorf("create worktree parent dir: %w", err)
	}

	hasOrigin, err := m.hasRemote(ctx, repoPath, "origin")
	if err != nil {
		return false, err
	}
	if hasOrigin {
		if _, err := m.runGit(ctx, repoPath, "fetch", "origin"); err != nil {
			return false, fmt.Errorf("git fetch origin: %w", err)
		}
	}

	localBranchExists := m.refExists(ctx, repoPath, "refs/heads/"+branch)
	if localBranchExists {
		if _, err := m.runGit(ctx, repoPath, "worktree", "add", worktreePath, branch); err != nil {
			return false, fmt.Errorf("add worktree for existing branch %s: %w", branch, err)
		}
	} else {
		startPoint := m.chooseStartPoint(ctx, repoPath, branch, baseBranch, hasOrigin)
		if _, err := m.runGit(ctx, repoPath, "worktree", "add", "-b", branch, worktreePath, startPoint); err != nil {
			return false, fmt.Errorf("add worktree %s from %s: %w", branch, startPoint, err)
		}
	}

	if strings.TrimSpace(bootstrapCmd) != "" {
		cmd := exec.CommandContext(ctx, "sh", "-c", bootstrapCmd)
		cmd.Dir = worktreePath
		out, err := cmd.CombinedOutput()
		if err != nil {
			msg := strings.TrimSpace(string(out))
			if msg != "" {
				return false, fmt.Errorf("bootstrap command failed: %w: %s", err, msg)
			}
			return false, fmt.Errorf("bootstrap command failed: %w", err)
		}
	}

	return true, nil
}

func (m *Manager) isValidWorktree(ctx context.Context, worktreePath string) bool {
	if _, err := os.Stat(filepath.Join(worktreePath, ".git")); err != nil {
		return false
	}
	out, err := m.runGit(ctx, worktreePath, "rev-parse", "--is-inside-work-tree")
	if err != nil {
		return false
	}
	return strings.TrimSpace(out) == "true"
}

func (m *Manager) hasRemote(ctx context.Context, repoPath, remote string) (bool, error) {
	out, err := m.runGit(ctx, repoPath, "remote")
	if err != nil {
		return false, fmt.Errorf("list git remotes in %s: %w", repoPath, err)
	}
	for _, line := range strings.Split(out, "\n") {
		if strings.TrimSpace(line) == remote {
			return true, nil
		}
	}
	return false, nil
}

func (m *Manager) refExists(ctx context.Context, repoPath, ref string) bool {
	_, err := m.runGit(ctx, repoPath, "show-ref", "--verify", "--quiet", ref)
	return err == nil
}

func (m *Manager) chooseStartPoint(ctx context.Context, repoPath, branch, baseBranch string, hasOrigin bool) string {
	if hasOrigin && m.refExists(ctx, repoPath, "refs/remotes/origin/"+branch) {
		return "origin/" + branch
	}
	if hasOrigin && m.refExists(ctx, repoPath, "refs/remotes/origin/"+baseBranch) {
		return "origin/" + baseBranch
	}
	if m.refExists(ctx, repoPath, "refs/heads/"+baseBranch) {
		return baseBranch
	}
	return baseBranch
}

// LinkDocsDir creates or replaces <worktreePath>/.deardev-docs -> docsDir and
// ensures .deardev-docs is listed in the repository's git info/exclude file.
func (m *Manager) LinkDocsDir(ctx context.Context, worktreePath, docsDir string) (string, error) {
	absDocs, err := filepath.Abs(docsDir)
	if err != nil {
		return "", fmt.Errorf("resolve absolute docs path %s: %w", docsDir, err)
	}

	linkPath := filepath.Join(worktreePath, ".deardev-docs")
	if info, err := os.Lstat(linkPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			if err := os.Remove(linkPath); err != nil {
				return "", fmt.Errorf("remove existing %s: %w", linkPath, err)
			}
		} else {
			return "", fmt.Errorf("cannot create symlink at %s: non-symlink directory already exists", linkPath)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("inspect %s: %w", linkPath, err)
	}

	if err := os.Symlink(absDocs, linkPath); err != nil {
		return "", fmt.Errorf("symlink %s -> %s: %w", linkPath, absDocs, err)
	}

	commonDirOut, err := m.runGit(ctx, worktreePath, "rev-parse", "--git-common-dir")
	if err != nil {
		return "", fmt.Errorf("resolve git common dir for %s: %w", worktreePath, err)
	}
	commonDir := strings.TrimSpace(commonDirOut)
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(worktreePath, commonDir)
	}

	excludePath := filepath.Join(commonDir, "info", "exclude")
	if err := ensureExcludeEntry(excludePath, ".deardev-docs"); err != nil {
		return "", fmt.Errorf("update git info/exclude at %s: %w", excludePath, err)
	}

	return linkPath, nil
}

func ensureExcludeEntry(excludePath, entry string) error {
	if err := os.MkdirAll(filepath.Dir(excludePath), 0o755); err != nil {
		return err
	}

	existing, err := os.ReadFile(excludePath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	for _, line := range strings.Split(string(existing), "\n") {
		if strings.TrimSpace(strings.TrimRight(line, "\r")) == entry {
			return nil
		}
	}

	var buf strings.Builder
	buf.Write(existing)
	if len(existing) > 0 && !strings.HasSuffix(string(existing), "\n") {
		buf.WriteByte('\n')
	}
	buf.WriteString(entry)
	buf.WriteByte('\n')

	return os.WriteFile(excludePath, []byte(buf.String()), 0o644)
}

func (m *Manager) resolveBaseRef(ctx context.Context, worktreePath, baseBranch string) string {
	if strings.TrimSpace(baseBranch) == "" {
		baseBranch = "main"
	}
	if m.refExists(ctx, worktreePath, "refs/remotes/origin/"+baseBranch) {
		return "origin/" + baseBranch
	}
	return baseBranch
}

// CommitCountAhead counts commits on HEAD ahead of origin/<baseBranch> (or local <baseBranch>).
func (m *Manager) CommitCountAhead(ctx context.Context, worktreePath, baseBranch string) (int, error) {
	baseRef := m.resolveBaseRef(ctx, worktreePath, baseBranch)
	out, err := m.runGit(ctx, worktreePath, "rev-list", "--count", baseRef+"..HEAD")
	if err != nil {
		return 0, fmt.Errorf("count commits ahead of %s: %w", baseRef, err)
	}
	count, err := strconv.Atoi(strings.TrimSpace(out))
	if err != nil {
		return 0, fmt.Errorf("parse commit count %q: %w", strings.TrimSpace(out), err)
	}
	return count, nil
}

// DiffStat returns the trimmed git shortstat between baseBranch and HEAD.
func (m *Manager) DiffStat(ctx context.Context, worktreePath, baseBranch string) (string, error) {
	baseRef := m.resolveBaseRef(ctx, worktreePath, baseBranch)
	out, err := m.runGit(ctx, worktreePath, "diff", "--shortstat", baseRef+"...HEAD")
	if err != nil {
		return "", fmt.Errorf("compute diff shortstat against %s: %w", baseRef, err)
	}
	return strings.TrimSpace(out), nil
}

// HasUncommittedChanges reports whether worktreePath has staged, unstaged, or untracked changes.
func (m *Manager) HasUncommittedChanges(ctx context.Context, worktreePath string) (bool, error) {
	out, err := m.runGit(ctx, worktreePath, "status", "--porcelain")
	if err != nil {
		return false, fmt.Errorf("check git status in %s: %w", worktreePath, err)
	}
	return strings.TrimSpace(out) != "", nil
}

// PushBranch pushes branch in worktreePath to origin and sets upstream tracking.
func (m *Manager) PushBranch(ctx context.Context, worktreePath, branch string) error {
	if _, err := m.runGit(ctx, worktreePath, "push", "-u", "origin", branch); err != nil {
		return fmt.Errorf("push branch %s: %w", branch, err)
	}
	return nil
}

// RemoveWorktree unlinks .deardev-docs, removes the git worktree, and prunes stale entries.
func (m *Manager) RemoveWorktree(ctx context.Context, repoPath, worktreePath string) error {
	linkPath := filepath.Join(worktreePath, ".deardev-docs")
	if info, err := os.Lstat(linkPath); err == nil && info.Mode()&os.ModeSymlink != 0 {
		if err := os.Remove(linkPath); err != nil {
			return fmt.Errorf("remove docs symlink %s: %w", linkPath, err)
		}
	}

	if _, err := os.Stat(worktreePath); err == nil {
		if _, err := m.runGit(ctx, repoPath, "worktree", "remove", "--force", worktreePath); err != nil {
			return fmt.Errorf("remove worktree %s: %w", worktreePath, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect worktree %s: %w", worktreePath, err)
	}

	if _, err := m.runGit(ctx, repoPath, "worktree", "prune"); err != nil {
		return fmt.Errorf("prune worktrees in %s: %w", repoPath, err)
	}
	return nil
}

func (m *Manager) runGit(ctx context.Context, dir string, args ...string) (string, error) {
	fullArgs := append([]string{"-C", dir}, args...)
	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errMsg := strings.TrimSpace(stderr.String())
		if errMsg != "" {
			return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, errMsg)
		}
		return "", fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return stdout.String(), nil
}
