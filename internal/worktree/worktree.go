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
	"sync"
	"syscall"

	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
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
type Manager struct {
	mu        sync.Mutex
	repoLocks map[string]*sync.Mutex
}

// NewManager creates a new worktree Manager.
func NewManager() *Manager {
	return &Manager{
		repoLocks: make(map[string]*sync.Mutex),
	}
}

func canonicalRepoLockKey(ctx context.Context, path string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve absolute repository path %q: %w", path, err)
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("resolve repository path %q: %w", abs, err)
	}
	out, err := runGit(ctx, resolved, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil {
		return "", fmt.Errorf("resolve git common directory for %q: %w", resolved, err)
	}
	commonDir := strings.TrimSuffix(out, "\n")
	if !filepath.IsAbs(commonDir) {
		return "", fmt.Errorf("git common directory %q for %q is not absolute", commonDir, resolved)
	}
	key, err := filepath.EvalSymlinks(commonDir)
	if err != nil {
		return "", fmt.Errorf("resolve git common directory %q: %w", commonDir, err)
	}
	return key, nil
}

func (m *Manager) lockRepo(ctx context.Context, repoPath string) (func(), error) {
	key, err := canonicalRepoLockKey(ctx, repoPath)
	if err != nil {
		return nil, err
	}
	return m.lockRepoKey(ctx, key)
}

func (m *Manager) lockRepoKey(ctx context.Context, key string) (func(), error) {
	m.mu.Lock()
	if m.repoLocks == nil {
		m.repoLocks = make(map[string]*sync.Mutex)
	}
	lk, ok := m.repoLocks[key]
	if !ok {
		lk = &sync.Mutex{}
		m.repoLocks[key] = lk
	}
	m.mu.Unlock()
	lk.Lock()
	if err := ctx.Err(); err != nil {
		lk.Unlock()
		return nil, err
	}
	return lk.Unlock, nil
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

	unlock, err := m.lockRepo(ctx, repoPath)
	if err != nil {
		return false, err
	}
	defer unlock()

	_, pathErr := os.Lstat(worktreePath)
	if pathErr == nil {
		if err := m.verifyOwnership(ctx, repoPath, worktreePath); err != nil {
			return false, err
		}
	} else if !errors.Is(pathErr, os.ErrNotExist) {
		return false, pathErr
	}

	hasOrigin, err := m.hasRemote(ctx, repoPath, "origin")
	if err != nil {
		return false, err
	}
	if hasOrigin {
		if _, err := runGit(ctx, repoPath, "fetch", "--prune", "origin"); err != nil {
			return false, fmt.Errorf("git fetch origin: %w", err)
		}
	}

	if pathErr == nil {
		// Verify HEAD is still on the expected branch when resuming.
		curBranch, err := runGit(ctx, worktreePath, "rev-parse", "--abbrev-ref", "HEAD")
		if err != nil {
			return false, err
		}
		if strings.TrimSpace(curBranch) != branch {
			if _, err := runGit(ctx, worktreePath, "checkout", branch); err != nil {
				return false, fmt.Errorf("existing worktree %s is on %q instead of %q: %w", worktreePath, strings.TrimSpace(curBranch), branch, err)
			}
		}
		return false, nil
	}

	// Prune stale worktree registrations before adding.
	_, _ = runGit(ctx, repoPath, "worktree", "prune")

	if err := os.MkdirAll(filepath.Dir(worktreePath), 0o700); err != nil {
		return false, fmt.Errorf("create worktree parent dir: %w", err)
	}

	localBranchExists := m.refExists(ctx, repoPath, "refs/heads/"+branch)
	if localBranchExists {
		if _, err := runGit(ctx, repoPath, "worktree", "add", worktreePath, branch); err != nil {
			return false, fmt.Errorf("add worktree for existing branch %s: %w", branch, err)
		}
	} else {
		startPoint := m.chooseStartPoint(ctx, repoPath, branch, baseBranch, hasOrigin)
		if _, err := runGit(ctx, repoPath, "worktree", "add", "-b", branch, worktreePath, startPoint); err != nil {
			return false, fmt.Errorf("add worktree %s from %s: %w", branch, startPoint, err)
		}
	}

	if strings.TrimSpace(bootstrapCmd) != "" {
		if err := runBootstrap(ctx, worktreePath, bootstrapCmd); err != nil {
			// Roll back newly created worktree so retry doesn't skip failed bootstrap.
			_, _ = runGit(context.Background(), repoPath, "worktree", "remove", "--force", worktreePath)
			_, _ = runGit(context.Background(), repoPath, "worktree", "prune")
			return false, err
		}
	}

	return true, nil
}

func runBootstrap(ctx context.Context, worktreePath, bootstrapCmd string) error {
	cmd := exec.Command("sh", "-c", bootstrapCmd)
	cmd.Dir = worktreePath
	cmd.Env = childenv.Filter(ctx, cmd.Environ())
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start bootstrap command: %w", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			msg := strings.TrimSpace(out.String())
			if msg != "" {
				return fmt.Errorf("bootstrap command failed: %w: %s", err, msg)
			}
			return fmt.Errorf("bootstrap command failed: %w", err)
		}
		return nil
	case <-ctx.Done():
		if cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		<-done
		return fmt.Errorf("bootstrap command cancelled: %w", ctx.Err())
	}
}

func (m *Manager) verifyOwnership(ctx context.Context, repoPath, worktreePath string) error {
	if !m.isValidWorktree(ctx, worktreePath) {
		return fmt.Errorf("invalid worktree %s", worktreePath)
	}
	commonDir := func(path string) (string, error) {
		dir, err := runGit(ctx, path, "rev-parse", "--path-format=absolute", "--git-common-dir")
		if err != nil {
			return "", err
		}
		return filepath.EvalSymlinks(strings.TrimSpace(dir))
	}
	want, err := commonDir(repoPath)
	if err != nil {
		return err
	}
	got, err := commonDir(worktreePath)
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("worktree %s belongs to a different repository", worktreePath)
	}
	return nil
}

func (m *Manager) isValidWorktree(ctx context.Context, worktreePath string) bool {
	if _, err := os.Stat(filepath.Join(worktreePath, ".git")); err != nil {
		return false
	}
	out, err := runGit(ctx, worktreePath, "rev-parse", "--is-inside-work-tree")
	if err != nil {
		return false
	}
	return strings.TrimSpace(out) == "true"
}

func (m *Manager) hasRemote(ctx context.Context, repoPath, remote string) (bool, error) {
	out, err := runGit(ctx, repoPath, "remote")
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
	_, err := runGit(ctx, repoPath, "show-ref", "--verify", "--quiet", ref)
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

	commonDir, err := canonicalRepoLockKey(ctx, worktreePath)
	if err != nil {
		return "", err
	}
	unlock, err := m.lockRepoKey(ctx, commonDir)
	if err != nil {
		return "", err
	}
	defer unlock()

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

	excludePath := filepath.Join(commonDir, "info", "exclude")
	if err := ensureExcludeEntry(excludePath, ".deardev-docs"); err != nil {
		return "", fmt.Errorf("update git info/exclude at %s: %w", excludePath, err)
	}

	return linkPath, nil
}

func ensureExcludeEntry(excludePath, entry string) error {
	dir := filepath.Dir(excludePath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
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

	tmp, err := os.CreateTemp(dir, ".exclude-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.WriteString(buf.String()); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, excludePath)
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

// HeadSHA returns the commit currently checked out in the worktree.
func (m *Manager) HeadSHA(ctx context.Context, worktreePath string) (string, error) {
	out, err := runGit(ctx, worktreePath, "rev-parse", "HEAD")
	if err != nil {
		return "", fmt.Errorf("read worktree HEAD: %w", err)
	}
	return strings.TrimSpace(out), nil
}

// CommitCountAhead counts commits on HEAD ahead of origin/<baseBranch> (or local <baseBranch>).
func (m *Manager) CommitCountAhead(ctx context.Context, worktreePath, baseBranch string) (int, error) {
	baseRef := m.resolveBaseRef(ctx, worktreePath, baseBranch)
	out, err := runGit(ctx, worktreePath, "rev-list", "--count", baseRef+"..HEAD")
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
	out, err := runGit(ctx, worktreePath, "diff", "--shortstat", baseRef+"...HEAD")
	if err != nil {
		return "", fmt.Errorf("compute diff shortstat against %s: %w", baseRef, err)
	}
	return strings.TrimSpace(out), nil
}

// HasUncommittedChanges reports whether worktreePath has staged, unstaged, or untracked changes.
func (m *Manager) HasUncommittedChanges(ctx context.Context, worktreePath string) (bool, error) {
	out, err := runGit(ctx, worktreePath, "status", "--porcelain")
	if err != nil {
		return false, fmt.Errorf("check git status in %s: %w", worktreePath, err)
	}
	return strings.TrimSpace(out) != "", nil
}

// HasProtectedChanges reports whether worktreePath has uncommitted changes or ignored
// files other than daemon-managed symlinks (".deardev-docs").
func (m *Manager) HasProtectedChanges(ctx context.Context, worktreePath string) (uncommitted bool, ignored bool, err error) {
	out, err := runGit(ctx, worktreePath, "status", "--porcelain=v1", "--ignored=matching", "-z")
	if err != nil {
		return false, false, fmt.Errorf("check git status in %s: %w", worktreePath, err)
	}
	entries := strings.Split(out, "\x00")
	for i := 0; i < len(entries); i++ {
		entry := entries[i]
		if len(entry) < 4 {
			continue
		}
		code := entry[:2]
		name := strings.TrimSuffix(entry[3:], "/")
		if code == "!!" {
			if name == ".deardev-docs" {
				continue
			}
			ignored = true
			continue
		}
		uncommitted = true
		if code[0] == 'R' || code[0] == 'C' {
			i++
		}
	}
	return uncommitted, ignored, nil
}

// PushBranch pushes branch in worktreePath to origin and sets upstream tracking.
func (m *Manager) PushBranch(ctx context.Context, worktreePath, branch string) error {
	if _, err := runGit(ctx, worktreePath, "push", "-u", "origin", branch); err != nil {
		return fmt.Errorf("push branch %s: %w", branch, err)
	}
	return nil
}

// RemoveWorktree removes a clean registered git worktree and prunes stale entries.
func (m *Manager) RemoveWorktree(ctx context.Context, repoPath, worktreePath string) error {
	unlock, err := m.lockRepo(ctx, repoPath)
	if err != nil {
		return err
	}
	defer unlock()

	if _, err := os.Lstat(worktreePath); err == nil {
		if err := m.verifyOwnership(ctx, repoPath, worktreePath); err != nil {
			return err
		}
		if _, err := runGit(ctx, repoPath, "worktree", "remove", worktreePath); err != nil {
			return fmt.Errorf("remove worktree %s: %w", worktreePath, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect worktree %s: %w", worktreePath, err)
	}

	if _, err := runGit(ctx, repoPath, "worktree", "prune"); err != nil {
		return fmt.Errorf("prune worktrees in %s: %w", repoPath, err)
	}
	return nil
}

func runGit(ctx context.Context, dir string, args ...string) (string, error) {
	fullArgs := append([]string{"-C", dir}, args...)
	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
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

// SyncMergedBase fetches origin and fast-forwards only the requested local branch.
func (m *Manager) SyncMergedBase(ctx context.Context, repoPath, baseBranch string) (string, error) {
	unlock, err := m.lockRepo(ctx, repoPath)
	if err != nil {
		return "", err
	}
	defer unlock()

	if _, err := runGit(ctx, repoPath, "fetch", "origin"); err != nil {
		return "", err
	}
	local := "refs/heads/" + baseBranch
	if _, err := runGit(ctx, repoPath, "check-ref-format", local); err != nil {
		return "", err
	}
	head, err := runGit(ctx, repoPath, "symbolic-ref", "--quiet", "--short", "HEAD")
	if err != nil && !gitExitCode(err, 1) {
		return "", err
	}
	onBase := strings.TrimSpace(head) == baseBranch
	if onBase {
		dirty, err := m.HasUncommittedChanges(ctx, repoPath)
		if dirty || err != nil {
			return "skipped (local repo has uncommitted changes)", nil
		}
		_, err = runGit(ctx, repoPath, "merge", "--ff-only", "--no-overwrite-ignore", "refs/remotes/origin/"+baseBranch)
		if err != nil {
			if strings.Contains(err.Error(), "Not possible to fast-forward") {
				return "skipped (cannot fast-forward)", nil
			}
			if strings.Contains(err.Error(), "would be overwritten by merge") {
				return "skipped (ignored files would be overwritten)", nil
			}
			return "", err
		}
		return "synced", nil
	}
	_, err = runGit(ctx, repoPath, "fetch", "origin", local+":"+local)
	if err != nil {
		if strings.Contains(err.Error(), "(non-fast-forward)") {
			return "skipped (cannot fast-forward)", nil
		}
		return "", err
	}
	return "fast-forwarded local ref", nil
}

func gitExitCode(err error, code int) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == code
}
