package orchestrator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

type repoCandidate struct {
	path, name, base string
}

type repoScan struct {
	room, sender string
	expires      time.Time
	entries      []repoCandidate
}

func (o *Orchestrator) handleMatrixRepo(ctx context.Context, msg matrix.IncomingMessage, cmd matrix.Command, ref *store.MatrixRef) error {
	switch cmd.Action {
	case "list":
		resp, err := o.RepoList(ctx)
		if err != nil {
			return err
		}
		if len(resp.Repos) == 0 {
			o.notifyMatrix(ctx, "No managed repositories.", "")
			return nil
		}
		var plain, html strings.Builder
		plain.WriteString("Managed repositories:")
		html.WriteString("<strong>Managed repositories</strong><ul>")
		for _, r := range resp.Repos {
			fmt.Fprintf(&plain, "\n• %s · %s (%s) [%s]", r.Alias, r.Name, r.DefaultBase, r.Source)
			fmt.Fprintf(&html, "<li><code>%s</code> · <code>%s</code> (%s) [%s]</li>",
				matrix.EscapeHTML(r.Alias), matrix.EscapeHTML(r.Name), matrix.EscapeHTML(r.DefaultBase), matrix.EscapeHTML(r.Source))
		}
		html.WriteString("</ul>")
		o.notifyMatrix(ctx, plain.String(), html.String())
	case "rm":
		resp, err := o.RepoRemove(ctx, ipc.RepoTargetRequest{Target: cmd.Target})
		if err != nil {
			return err
		}
		o.notifyMatrix(ctx, resp.Message, "")
	case "add":
		cfg := o.state.Load().Config
		root, err := workspaceRealRoot(cfg.WorkspaceRoot)
		if err != nil {
			return err
		}
		if len(cmd.Args) == 0 {
			return o.sendRepoScan(ctx, root, cfg, msg.Sender)
		}
		if _, err := strconv.Atoi(cmd.Args[0]); err == nil {
			if ref != nil && ref.Kind == "scan" {
				return o.addRepoScanEntries(ctx, root, cfg, msg.Sender, ref.Target, cmd.Args)
			}
			if len(cmd.Args) > 1 && !strings.HasPrefix(cmd.Args[1], "-") {
				return errors.New("reply to the repository scan to select indices")
			}
		}
		target, fields, err := parseRepoAdd(cmd.Args)
		if err != nil {
			return err
		}
		candidate, err := o.findRepoCandidate(ctx, root, cfg, target, fields.Name, fields.RepoFields.DefaultBase)
		if err != nil {
			return err
		}
		fields.Name = candidate.name
		fields.LocalPath = &candidate.path
		fields.DefaultBase = &candidate.base
		if _, err := o.RepoAdd(ctx, fields); err != nil {
			return err
		}
		o.notifyMatrix(ctx, "✅ Added "+candidate.name+" (base: "+candidate.base+")"+o.repoAddWarning(ctx, candidate.name), "")
	}
	return nil
}

func parseRepoAdd(args []string) (string, ipc.RepoAddRequest, error) {
	var req ipc.RepoAddRequest
	target := args[0]
	if strings.HasPrefix(target, "-") {
		return "", req, fmt.Errorf("expected a repository directory or owner/repo")
	}
	for i := 1; i < len(args); i += 2 {
		if i+1 >= len(args) || strings.HasPrefix(args[i+1], "-") {
			return "", req, fmt.Errorf("missing value for %s", args[i])
		}
		switch args[i] {
		case "--name":
			req.Name = args[i+1]
		case "--alias":
			req.Alias = &args[i+1]
		case "--base":
			req.DefaultBase = &args[i+1]
		default:
			return "", req, fmt.Errorf("unknown repo add option %q", args[i])
		}
	}
	return target, req, nil
}

func workspaceRealRoot(root string) (string, error) {
	if root == "" {
		return "", errors.New("configure workspace_root to add repositories from Matrix")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

var errOutsideWorkspace = errors.New("repository path must stay inside workspace_root")

func workspaceRepoPath(root, target string) (string, error) {
	if slices.Contains(strings.Split(target, string(filepath.Separator)), "..") {
		return "", errOutsideWorkspace
	}
	path := target
	if !filepath.IsAbs(path) {
		path = filepath.Join(root, path)
	}
	inside := func(p string) bool {
		rel, err := filepath.Rel(root, p)
		return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
	}
	if !inside(path) {
		return "", errOutsideWorkspace
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	if !inside(real) {
		return "", errOutsideWorkspace
	}
	return real, nil
}

func repoGit(ctx context.Context, path string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", path}, args...)...)
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

func forgejoOriginName(ctx context.Context, origin, forgejoURL string, hostAliases []string) string {
	forgeURL, err := url.Parse(forgejoURL)
	if err != nil || forgeURL.Hostname() == "" {
		return ""
	}
	var remote *url.URL
	if strings.Contains(origin, "://") {
		remote, err = url.Parse(origin)
	} else {
		host, path, ok := strings.Cut(origin, ":")
		if !ok || strings.ContainsAny(host, "/\\") {
			return ""
		}
		remote, err = url.Parse("ssh://" + host + "/" + path)
	}
	if err != nil {
		return ""
	}
	host, port := remote.Hostname(), remote.Port()
	if host == "" || strings.HasPrefix(host, "-") {
		return ""
	}
	matches := func(host, port string, ssh bool) bool {
		if strings.EqualFold(host, forgeURL.Hostname()) && (ssh || port == forgeURL.Port()) {
			return true
		}
		for _, alias := range hostAliases {
			target, err := url.Parse("ssh://" + strings.TrimSpace(alias))
			if err == nil && strings.EqualFold(host, target.Hostname()) && (target.Port() == "" || port == target.Port()) {
				return true
			}
		}
		return false
	}
	switch remote.Scheme {
	case "http", "https":
		if !matches(host, port, false) {
			return ""
		}
	case "ssh":
		if !matches(host, port, true) {
			hostname, resolvedPort, err := resolveSSHHost(ctx, host)
			if err != nil {
				log.Printf("resolve SSH host %q: %v", host, err)
				return ""
			}
			if port != "" {
				resolvedPort = port
			}
			if !matches(hostname, resolvedPort, true) {
				return ""
			}
		}
	default:
		return ""
	}
	path := strings.Trim(remote.Path, "/")
	if prefix := strings.Trim(forgeURL.Path, "/"); prefix != "" && remote.Scheme != "ssh" {
		var ok bool
		path, ok = strings.CutPrefix(path, prefix+"/")
		if !ok {
			return ""
		}
	}
	name := strings.TrimSuffix(path, ".git")
	owner, repo, ok := splitOwnerRepo(name)
	if !ok || strings.ContainsAny(name, " \t\r\n\\?#") || owner == "." || owner == ".." || repo == "." || repo == ".." {
		return ""
	}
	return name
}

var resolveSSHHost = func(ctx context.Context, host string) (hostname, port string, err error) {
	if host == "" || strings.HasPrefix(host, "-") {
		return "", "", fmt.Errorf("invalid SSH host %q", host)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "ssh", "-G", "--", host).Output()
	if err != nil {
		if ctx.Err() != nil {
			return "", "", ctx.Err()
		}
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
			return "", "", fmt.Errorf("%w: %s", err, strings.TrimSpace(string(exitErr.Stderr)))
		}
		return "", "", err
	}
	for _, line := range strings.Split(string(output), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		switch strings.ToLower(fields[0]) {
		case "hostname":
			hostname = fields[1]
		case "port":
			port = fields[1]
		}
	}
	if hostname == "" || port == "" {
		return "", "", errors.New("ssh -G did not report a hostname and port")
	}
	return hostname, port, nil
}

func (o *Orchestrator) repoAddWarning(ctx context.Context, name string) string {
	if o.forgejo != nil {
		if owner, repo, ok := splitOwnerRepo(name); ok {
			if err := o.forgejo.CheckPRCapability(ctx, owner, repo); err != nil {
				return fmt.Sprintf("\n⚠️ Warning: %s: %v", name, err)
			}
		}
	}
	return ""
}

func pathInsideRoot(root, p string) bool {
	rel, err := filepath.Rel(root, p)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func inspectRepo(ctx context.Context, root, path, forgejoURL string, hostAliases []string) (string, error) {
	top, err := repoGit(ctx, path, "rev-parse", "--show-toplevel")
	if err == nil {
		top, err = filepath.EvalSymlinks(top)
	}
	if err != nil || top != path {
		return "", fmt.Errorf("%s is not a git top-level directory", filepath.Base(path))
	}
	gitDir, err := repoGit(ctx, path, "rev-parse", "--absolute-git-dir")
	if err != nil {
		return "", fmt.Errorf("%s has invalid git metadata", filepath.Base(path))
	}
	gitDirReal, err := filepath.EvalSymlinks(gitDir)
	if err != nil {
		return "", fmt.Errorf("%s has invalid git metadata", filepath.Base(path))
	}
	commonDir, err := repoGit(ctx, path, "rev-parse", "--git-common-dir")
	if err != nil {
		return "", fmt.Errorf("%s has invalid git metadata", filepath.Base(path))
	}
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(path, commonDir)
	}
	commonDirReal, err := filepath.EvalSymlinks(commonDir)
	if err != nil {
		return "", fmt.Errorf("%s has invalid git metadata", filepath.Base(path))
	}
	if gitDirReal != commonDirReal {
		return "", fmt.Errorf("%s is a linked git worktree, not a standalone repository", filepath.Base(path))
	}
	if !pathInsideRoot(root, gitDirReal) || !pathInsideRoot(path, gitDirReal) {
		return "", errOutsideWorkspace
	}
	origin, _ := repoGit(ctx, path, "remote", "get-url", "origin")
	return forgejoOriginName(ctx, origin, forgejoURL, hostAliases), nil
}

func (o *Orchestrator) defaultRepoBase(ctx context.Context, path, name string, override *string) (string, error) {
	var base string
	if override != nil {
		base = *override
	} else {
		if owner, repo, ok := splitOwnerRepo(name); ok && o.forgejo != nil {
			base, _ = o.forgejo.RepoDefaultBranch(ctx, owner, repo)
		}
		if base == "" {
			ref, _ := repoGit(ctx, path, "symbolic-ref", "--quiet", "refs/remotes/origin/HEAD")
			base = strings.TrimPrefix(ref, "refs/remotes/origin/")
			if base == ref {
				base = ""
			}
		}
	}
	if base == "" {
		return "", errors.New("cannot detect default branch; specify --base")
	}
	if _, err := repoGit(ctx, path, "check-ref-format", "refs/heads/"+base); err != nil || strings.HasPrefix(base, "-") {
		return "", fmt.Errorf("invalid base branch %q", base)
	}
	return base, nil
}

func (o *Orchestrator) findRepoCandidate(ctx context.Context, root string, cfg *config.Config, target, name string, base *string) (repoCandidate, error) {
	path, err := workspaceRepoPath(root, target)
	if errors.Is(err, os.ErrNotExist) {
		if _, _, ok := splitOwnerRepo(target); ok {
			entries, readErr := os.ReadDir(root)
			if readErr != nil {
				return repoCandidate{}, readErr
			}
			for _, entry := range entries {
				if strings.HasPrefix(entry.Name(), ".") || !entry.IsDir() {
					continue
				}
				candidate, pathErr := workspaceRepoPath(root, entry.Name())
				if pathErr != nil {
					continue
				}
				origin, inspectErr := inspectRepo(ctx, root, candidate, cfg.Forgejo.URL, cfg.Forgejo.HostAliases)
				if inspectErr == nil && strings.EqualFold(origin, target) {
					if path != "" && path != candidate {
						return repoCandidate{}, fmt.Errorf("multiple local directories match %q", target)
					}
					path, err = candidate, nil
				}
			}
		}
	}
	if err != nil {
		return repoCandidate{}, err
	}
	origin, err := inspectRepo(ctx, root, path, cfg.Forgejo.URL, cfg.Forgejo.HostAliases)
	if err != nil {
		return repoCandidate{}, err
	}
	if name == "" {
		name = origin
	}
	if name == "" {
		return repoCandidate{}, errors.New("cannot detect a Forgejo origin; specify --name")
	}
	if managed := managedRepo(cfg, path, name); managed != "" {
		return repoCandidate{}, fmt.Errorf("%s is already managed", managed)
	}
	branch, err := o.defaultRepoBase(ctx, path, name, base)
	return repoCandidate{path: path, name: name, base: branch}, err
}

func managedRepo(cfg *config.Config, path, name string) string {
	for _, r := range cfg.Repos {
		real, _ := filepath.EvalSymlinks(r.LocalPath)
		if real == path || strings.EqualFold(r.Name, name) {
			return r.Name
		}
	}
	return ""
}

func (o *Orchestrator) sendRepoScan(ctx context.Context, root string, cfg *config.Config, sender string) error {
	dirs, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	snapshot := repoScan{room: o.matrixRoomID(), sender: sender}
	var lines []string
	for _, dir := range dirs {
		if strings.HasPrefix(dir.Name(), ".") || !dir.IsDir() {
			continue
		}
		path, err := workspaceRepoPath(root, dir.Name())
		if err != nil {
			continue
		}
		name, err := inspectRepo(ctx, root, path, cfg.Forgejo.URL, cfg.Forgejo.HostAliases)
		if err != nil || name == "" || managedRepo(cfg, path, name) != "" {
			continue
		}
		base, err := o.defaultRepoBase(ctx, path, name, nil)
		displayBase := base
		if err != nil {
			displayBase = "unknown base"
		}
		snapshot.entries = append(snapshot.entries, repoCandidate{path: path, name: name, base: base})
		lines = append(lines, fmt.Sprintf("%d. %s · %s · %s", len(snapshot.entries), dir.Name(), name, displayBase))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(lines) == 0 {
		o.notifyMatrix(ctx, "No unmanaged Forgejo repositories found.", "")
		return nil
	}
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return err
	}
	scanID := hex.EncodeToString(token[:])
	now := time.Now()
	snapshot.expires = now.Add(10 * time.Minute)
	o.scanMu.Lock()
	if o.scans == nil {
		o.scans = make(map[string]repoScan)
	}
	for id, scan := range o.scans {
		if !scan.expires.After(now) {
			delete(o.scans, id)
		}
	}
	o.scans[scanID] = snapshot
	o.scanMu.Unlock()
	var plain, html strings.Builder
	plain.WriteString("Unmanaged Forgejo repositories:")
	html.WriteString("<strong>Unmanaged Forgejo repositories</strong><ol>")
	for i, entry := range snapshot.entries {
		displayBase := entry.base
		if displayBase == "" {
			displayBase = "unknown base"
		}
		dirName := filepath.Base(entry.path)
		fmt.Fprintf(&plain, "\n%d. %s · %s (%s)", i+1, dirName, entry.name, displayBase)
		fmt.Fprintf(&html, "<li><code>%s</code> · <code>%s</code> (%s)</li>",
			matrix.EscapeHTML(dirName), matrix.EscapeHTML(entry.name), matrix.EscapeHTML(displayBase))
	}
	plain.WriteString("\nReply `!repo add <indices>` within 10m (e.g. `!repo add 1 2`).")
	html.WriteString("</ol>Reply <code>!repo add &lt;indices&gt;</code> within 10m (e.g. <code>!repo add 1 2</code>).")
	o.notifyMatrixRef(ctx, plain.String(), html.String(), "scan", scanID)
	return nil
}

func (o *Orchestrator) addRepoScanEntries(ctx context.Context, root string, cfg *config.Config, sender, id string, args []string) error {
	o.scanMu.Lock()
	scan, ok := o.scans[id]
	o.scanMu.Unlock()
	if !ok || !scan.expires.After(time.Now()) {
		return errors.New("scan expired; run !repo add again")
	}
	if scan.room != o.matrixRoomID() || scan.sender != sender {
		return errors.New("scan belongs to another room or sender")
	}
	var lines []string
	for _, arg := range args {
		index, err := strconv.Atoi(arg)
		if err != nil || index < 1 || index > len(scan.entries) {
			lines = append(lines, fmt.Sprintf("%s: invalid scan index", arg))
			continue
		}
		entry := scan.entries[index-1]
		if real, err := workspaceRepoPath(root, entry.path); err != nil || real != entry.path {
			lines = append(lines, fmt.Sprintf("%d: repository path changed", index))
			continue
		}
		if name, err := inspectRepo(ctx, root, entry.path, cfg.Forgejo.URL, cfg.Forgejo.HostAliases); err != nil || !strings.EqualFold(name, entry.name) {
			lines = append(lines, fmt.Sprintf("%d: repository origin changed", index))
			continue
		}
		if entry.base == "" {
			base, err := o.defaultRepoBase(ctx, entry.path, entry.name, nil)
			if err != nil {
				lines = append(lines, fmt.Sprintf("%d: %v", index, err))
				continue
			}
			entry.base = base
		}
		req := ipc.RepoAddRequest{Name: entry.name, RepoFields: ipc.RepoFields{LocalPath: &entry.path, DefaultBase: &entry.base}}
		if _, err := o.RepoAdd(ctx, req); err != nil {
			lines = append(lines, fmt.Sprintf("%d: %v", index, err))
		} else {
			lines = append(lines, fmt.Sprintf("%d: added %s", index, entry.name)+o.repoAddWarning(ctx, entry.name))
		}
	}
	o.notifyMatrix(ctx, strings.Join(lines, "\n"), "")
	return nil
}

// reserveRepoTask links a pending dispatch to its repo before a queued row exists.
func (o *Orchestrator) reserveRepoTask(taskID, repo string) bool {
	o.configMu.Lock()
	defer o.configMu.Unlock()
	_, ok := o.state.Load().Config.ResolveRepo(repo)
	return ok && o.tracker.ReserveRun(taskID, repo)
}

func (o *Orchestrator) repoHasActiveTasks(ctx context.Context, name string) (bool, error) {
	if o.tracker.HasRepoTasks(name) {
		return true, nil
	}
	tasks, err := o.store.ListActiveTasks(ctx)
	if err != nil {
		return false, err
	}
	for _, t := range tasks {
		if strings.EqualFold(t.Repo, name) && (t.Status == store.StatusRunning || t.Status == store.StatusQueued) {
			return true, nil
		}
	}
	return false, nil
}
