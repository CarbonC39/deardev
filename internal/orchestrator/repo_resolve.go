package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode"

	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
)

var errRepoNotFound = errors.New("repository not found")

func (o *Orchestrator) resolveRepo(ctx context.Context, target string, allowClone bool) (*config.RepoConfig, error) {
	target = strings.TrimSpace(target)
	if repo, ok := o.cfg.ResolveRepo(target); ok {
		return repo, nil
	}
	notFound := fmt.Errorf("%w: %w: %q", ipc.ErrBadRequest, errRepoNotFound, target)
	if o.cfg.WorkspaceRoot == "" || target == "" {
		return nil, notFound
	}
	root, err := filepath.Abs(o.cfg.WorkspaceRoot)
	if err != nil {
		return nil, fmt.Errorf("resolve workspace root: %w", err)
	}
	repo, err := o.discoverRepo(ctx, root, target)
	if repo != nil || err != nil {
		return repo, err
	}

	owner, name, valid := safeOwnerRepo(target)
	if !allowClone || o.forgejo == nil || !valid {
		return nil, notFound
	}

	o.cloneMu.Lock()
	defer o.cloneMu.Unlock()
	repo, err = o.discoverRepo(ctx, root, target)
	if repo != nil || err != nil {
		return repo, err
	}
	return o.cloneRepo(ctx, root, owner, name)
}

func safeOwnerRepo(target string) (owner, repo string, ok bool) {
	owner, repo, ok = splitOwnerRepo(target)
	safe := func(part string) bool {
		return !strings.HasPrefix(part, ".") && !strings.ContainsAny(part, "\\/") &&
			strings.IndexFunc(part, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) < 0 &&
			filepath.IsLocal(part)
	}
	return owner, repo, ok && target == owner+"/"+repo && safe(owner) && safe(repo)
}

func (o *Orchestrator) discoverRepo(ctx context.Context, root, target string) (*config.RepoConfig, error) {
	root, err := filepath.EvalSymlinks(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, fmt.Errorf("resolve workspace root: %w", err)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, fmt.Errorf("read workspace root: %w", err)
	}

	forgeURL, _ := url.Parse(o.cfg.Forgejo.URL)
	exact := make(map[string]string)
	short := make(map[string]string)
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".") || (!entry.IsDir() && entry.Type()&os.ModeSymlink == 0) {
			continue
		}
		dir := filepath.Join(root, name)
		if entry.Type()&os.ModeSymlink != 0 {
			dir, err = filepath.EvalSymlinks(dir)
			if err != nil {
				continue
			}
			rel, err := filepath.Rel(root, dir)
			if err != nil || rel == "." || !filepath.IsLocal(rel) {
				continue
			}
		}
		if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
			continue
		}

		origin, err := o.workspaceGit(ctx, 3*time.Second, "-C", dir, "remote", "get-url", "origin")
		if err != nil {
			origin = ""
		}
		host, remotePath := gitRemoteLocation(origin)
		if forgeURL != nil && forgeURL.Path != "" {
			remotePath = strings.TrimPrefix(remotePath, strings.Trim(forgeURL.Path, "/")+"/")
		}
		fullName := strings.TrimSuffix(remotePath, ".git")
		_, repo, valid := safeOwnerRepo(fullName)
		if valid && o.isForgejoRemote(host) {
			if strings.EqualFold(target, fullName) {
				exact[dir] = fullName
				continue
			}
			if strings.EqualFold(target, repo) || strings.EqualFold(target, name) {
				short[dir] = fullName
			}
		} else if strings.EqualFold(target, name) {
			short[dir] = name
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	matches := short
	if len(exact) > 0 {
		matches = exact
	}
	if len(matches) > 1 {
		return nil, fmt.Errorf("%w: ambiguous repository %q matches multiple workspace directories", ipc.ErrBadRequest, target)
	}
	for dir, name := range matches {
		head, err := o.workspaceGit(ctx, 3*time.Second, "-C", dir, "symbolic-ref", "--short", "refs/remotes/origin/HEAD")
		base := "main"
		if branch, ok := strings.CutPrefix(head, "origin/"); err == nil && ok && branch != "" {
			base = branch
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return &config.RepoConfig{Name: name, LocalPath: dir, DefaultBase: base}, nil
	}
	return nil, nil
}

// gitRemoteLocation accepts URLs and Git's scp-style SSH syntax.
func gitRemoteLocation(remote string) (host, path string) {
	if addr, ok := strings.CutPrefix(remote, "git@"); ok {
		var found bool
		host, path, found = strings.Cut(addr, ":")
		// In scp-style syntax an IPv6 host is bracketed.
		if strings.HasPrefix(addr, "[") {
			host, path, found = strings.Cut(addr, "]:")
			host += "]"
		}
		if !found || host == "" || strings.HasPrefix(host, "-") || strings.HasPrefix(path, ":") || strings.ContainsAny(host, "/\\@ \t\r\n") {
			return "", ""
		}
	} else {
		u, err := url.Parse(remote)
		if err != nil || u.Hostname() == "" || strings.HasPrefix(u.Hostname(), "-") || !strings.HasPrefix(remote, u.Scheme+"://") {
			return "", ""
		}
		switch u.Scheme {
		case "ssh", "https", "http":
			host, path = u.Host, u.Path
		default:
			return "", ""
		}
	}
	return host, strings.Trim(path, "/")
}

func (o *Orchestrator) isForgejoRemote(host string) bool {
	if o.cfg.Forgejo.URL == "" {
		return true
	}
	hostname := host
	if h, _, err := net.SplitHostPort(host); err == nil {
		hostname = h
	}
	matches := func(allowed string) bool {
		return strings.EqualFold(allowed, host) || strings.EqualFold(strings.Trim(allowed, "[]"), strings.Trim(hostname, "[]"))
	}
	if matches(o.cfg.ForgejoHost()) {
		return true
	}
	for _, alias := range o.cfg.Forgejo.HostAliases {
		if matches(strings.TrimSpace(alias)) {
			return true
		}
	}
	return false
}

func (o *Orchestrator) cloneRepo(ctx context.Context, root, owner, name string) (*config.RepoConfig, error) {
	fullName := owner + "/" + name
	info, err := o.forgejo.GetRepo(ctx, owner, name)
	if err != nil {
		return nil, fmt.Errorf("look up repository %s: %w", fullName, err)
	}
	if info.FullName != "" {
		if _, _, ok := safeOwnerRepo(info.FullName); !ok {
			return nil, fmt.Errorf("Forgejo returned an invalid repository name %q", info.FullName)
		}
		fullName = info.FullName
	}

	cloneURL, fallback := info.SSHURL, info.CloneURL
	if o.cfg.Forgejo.CloneProtocol == "https" {
		cloneURL, fallback = fallback, cloneURL
	}
	cloneURL = strings.TrimSpace(cloneURL)
	if cloneURL == "" {
		cloneURL = strings.TrimSpace(fallback)
	}
	if host, path := gitRemoteLocation(cloneURL); host == "" || path == "" || strings.ContainsAny(cloneURL, "\x00\r\n") {
		return nil, fmt.Errorf("Forgejo returned a missing or unsafe clone URL for %s", fullName)
	}

	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("create workspace root: %w", err)
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return nil, fmt.Errorf("resolve workspace root: %w", err)
	}
	var dest string
	for _, folder := range []string{name, owner + "-" + name} {
		path := filepath.Join(root, folder)
		if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
			dest = path
			break
		} else if err != nil {
			return nil, fmt.Errorf("inspect clone destination %q: %w", path, err)
		}
	}
	if dest == "" {
		return nil, fmt.Errorf("cannot clone %s into %s: both %q and %q are occupied", fullName, root, name, owner+"-"+name)
	}

	tmp, err := os.MkdirTemp(root, ".deardev-clone-*")
	if err != nil {
		return nil, fmt.Errorf("create temporary clone directory: %w", err)
	}
	defer os.RemoveAll(tmp)
	checkout := filepath.Join(tmp, "checkout")
	if output, err := o.workspaceGit(ctx, 3*time.Minute, "clone", "--", cloneURL, checkout); err != nil {
		// Git diagnostics can include a URL with credentials.
		output = strings.ReplaceAll(output, cloneURL, "[clone URL]")
		return nil, fmt.Errorf("clone %s: %w: %s", fullName, err, output)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return nil, fmt.Errorf("inspect clone destination %q: %w", dest, err)
		}
		return nil, fmt.Errorf("clone destination %q is already occupied", dest)
	}
	if err := os.Rename(checkout, dest); err != nil {
		return nil, fmt.Errorf("publish clone of %s: %w", fullName, err)
	}
	o.logger.Printf("cloned %s into %s", fullName, dest)
	base := info.DefaultBranch
	if base == "" {
		base = "main"
	}
	return &config.RepoConfig{Name: fullName, LocalPath: dest, DefaultBase: base}, nil
}

func (o *Orchestrator) workspaceGit(ctx context.Context, timeout time.Duration, args ...string) (string, error) {
	ctx = childenv.WithSecrets(ctx, o.cfg.Forgejo.TokenEnv, o.cfg.Matrix.AccessTokenEnv)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", args...)
	// Detach from the controlling terminal so SSH cannot prompt there, and
	// kill Git's helpers as well if the command exceeds its deadline.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = time.Second
	cmd.Env = append(childenv.Filter(ctx, cmd.Environ()), "GIT_TERMINAL_PROMPT=0", "SSH_ASKPASS_REQUIRE=never")
	output, err := cmd.Output()
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		output = exitErr.Stderr
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	return strings.TrimSpace(string(output)), err
}
