package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func workspaceTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s: %v: %s", args, dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestDiscoverWorkspaceRepo(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	addRepo := func(parent, folder, origin string) string {
		t.Helper()
		dir := filepath.Join(parent, folder)
		must(t, os.Mkdir(dir, 0o755))
		workspaceTestGit(t, dir, "init")
		workspaceTestGit(t, dir, "remote", "add", "origin", origin)
		return dir
	}
	one := addRepo(root, "checkout", "ssh://git@FORGE.example.com:2222/Owner/Project.git")
	workspaceTestGit(t, one, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/trunk")
	two := addRepo(root, "second", "git@mirror.example.com:Other/Project")
	foreign := addRepo(root, "foreign", "https://external.example.com/Owner/Project.git")
	addRepo(root, ".hidden", "https://forge.example.com/Hidden/Repo")
	outside := addRepo(t.TempDir(), "outside", "https://forge.example.com/Exterior/Repo")
	must(t, os.Symlink(outside, filepath.Join(root, "exterior")))
	must(t, os.Symlink(one, filepath.Join(root, "linked")))
	must(t, os.Mkdir(filepath.Join(root, "not-git"), 0o755))

	override := config.RepoConfig{
		Name: "Owner/Configured", Alias: "configured", LocalPath: one, DefaultBase: "stable",
		DefaultAgent: "pi", BranchPrefix: "custom", BootstrapCmd: "make setup", AutoShutdown: true,
	}
	o := workflowOrchestrator(t, &config.Config{
		WorkspaceRoot: root,
		Forgejo: config.ForgejoConfig{
			URL: "https://forge.example.com", HostAliases: []string{"MIRROR.example.com"},
		},
		Repos: []config.RepoConfig{override},
	}, nil, nil)
	for _, tc := range []struct{ target, name, path, base string }{
		{" owner/project ", "Owner/Project", one, "trunk"},
		{"CHECKOUT", "Owner/Project", one, "trunk"},
		{"linked", "Owner/Project", one, "trunk"},
		{"Other/Project", "Other/Project", two, "main"},
		{"foreign", "foreign", foreign, "main"},
	} {
		repo, err := o.resolveRepo(ctx, tc.target, false)
		must(t, err)
		if repo.Name != tc.name || repo.LocalPath != tc.path || repo.DefaultBase != tc.base {
			t.Errorf("%q resolved to %+v", tc.target, repo)
		}
	}
	if repo, err := o.resolveRepo(ctx, "configured", false); err != nil || *repo != override {
		t.Fatalf("configured alias = %+v, %v", repo, err)
	}
	if _, err := o.resolveRepo(ctx, "project", true); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("ambiguous repository error = %v", err)
	}
	for _, target := range []string{"Hidden/Repo", "Exterior/Repo", "exterior", "not-git"} {
		if _, err := o.resolveRepo(ctx, target, false); !errors.Is(err, errRepoNotFound) {
			t.Errorf("%q error = %v", target, err)
		}
	}

	// The same foreign remote supplies its canonical name when no host is configured.
	o.cfg.Forgejo.URL = ""
	if repo, err := o.resolveRepo(ctx, "foreign", false); err != nil || repo.Name != "Owner/Project" {
		t.Fatalf("foreign origin without a configured host = %+v, %v", repo, err)
	}
}

func TestWorkspaceCloneTaskWorkflow(t *testing.T) {
	for _, entry := range []string{"new", "run", "matrix issue"} {
		t.Run(entry, func(t *testing.T) {
			ctx := context.Background()
			bare, local := initTestGitRepo(t)
			workspaceTestGit(t, local, "branch", "-m", "trunk")
			workspaceTestGit(t, local, "push", "origin", "trunk")
			workspaceTestGit(t, bare, "symbolic-ref", "HEAD", "refs/heads/trunk")
			workspaceTestGit(t, bare, "update-server-info")
			serverFiles := http.StripPrefix("/Owner/Project.git/", http.FileServer(http.Dir(bare)))
			var repoLookups, stage atomic.Int32
			var taskBranch atomic.Value
			taskBranch.Store("")
			fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/api/v1/repos/Owner/Project":
					repoLookups.Add(1)
					ssh := ""
					if entry == "new" {
						ssh = "ssh://not-used.invalid/Owner/Project"
					}
					fmt.Fprintf(w, `{"full_name":"Owner/Project","default_branch":"trunk","clone_url":"http://%s/Owner/Project.git","ssh_url":%q}`, req.Host, ssh)
				case "/api/v1/repos/Owner/Project/issues":
					if req.Method != http.MethodPost {
						t.Errorf("issue method = %s", req.Method)
					}
					fmt.Fprint(w, `{"number":9,"state":"open","title":"New task"}`)
				case "/api/v1/repos/Owner/Project/issues/9":
					fmt.Fprint(w, `{"number":9,"state":"open","title":"New task"}`)
				case "/api/v1/repos/Owner/Project/issues/9/comments":
					fmt.Fprint(w, `[]`)
				case "/api/v1/repos/Owner/Project/pulls":
					if stage.Load() == 0 {
						fmt.Fprint(w, `[]`)
						return
					}
					fmt.Fprintf(w, `[{"number":4,"html_url":"https://forge.example.com/pulls/4","head":{"ref":%q},"base":{"ref":"trunk"}}]`, taskBranch.Load())
				case "/api/v1/repos/Owner/Project/pulls/4":
					fmt.Fprintf(w, `{"number":4,"state":"open","merged":%t,"base":{"ref":"trunk"}}`, stage.Load() == 2)
				case "/api/v1/repos/Owner/Project/pulls/4/reviews":
					fmt.Fprint(w, `[{"id":8,"state":"REQUEST_CHANGES","user":{"login":"reviewer"}}]`)
				default:
					serverFiles.ServeHTTP(w, req)
				}
			}))
			t.Cleanup(fj.Close)
			root := filepath.Join(t.TempDir(), "workspace")
			folder := "Project"
			if entry == "run" {
				must(t, os.MkdirAll(filepath.Join(root, folder), 0o755))
				folder = "Owner-Project"
			}
			cfg := &config.Config{WorkspaceRoot: root, DefaultAgent: "agy", Forgejo: config.ForgejoConfig{URL: fj.URL}}
			if entry == "new" {
				cfg.Forgejo.CloneProtocol = "https"
			}
			agent := newControlledRunner(t)
			client := forgejo.NewClient(fj.URL, "")
			mx, _ := recordMatrix(t)
			o := workflowOrchestrator(t, cfg, client, mx, agent)
			var id string
			var wantLookups int32 = 1
			switch entry {
			case "new":
				res, err := o.NewTask(ctx, ipc.NewTaskRequest{Repo: "Owner/Project", Goal: "New task"})
				must(t, err)
				id = res.TaskID
			case "run":
				res, err := o.RunTask(ctx, ipc.RunTaskRequest{Repo: "Owner/Project", IssueNumber: 9})
				must(t, err)
				id = res.TaskID
			case "matrix issue":
				cmd, ok := matrix.ParseCommandInContext("!issue Owner/Project --run New task", false, false)
				if !ok || cmd.Kind != matrix.CmdIssue || !cmd.RunIssue {
					t.Fatalf("parsed Matrix command = %+v, %t", cmd, ok)
				}
				must(t, o.handleMatrixIssue(ctx, matrix.IncomingMessage{EventID: "$new-issue"}, cmd, nil))
				id = store.MakeTaskID("Owner/Project", 9)
				wantLookups = 2 // Validate before creating the issue, then look up clone metadata.
			}
			turn := agent.next(t)
			clone := filepath.Join(root, folder)
			if origin := workspaceTestGit(t, clone, "remote", "get-url", "origin"); origin != fj.URL+"/Owner/Project.git" {
				t.Fatalf("origin = %q", origin)
			}
			task := taskFromStore(t, o, id)
			if task.Repo != "Owner/Project" || task.BaseBranch != "trunk" || task.WorktreePath != turn.request.WorktreePath {
				t.Fatalf("task = %+v, runner worktree = %q", task, turn.request.WorktreePath)
			}
			if branch := workspaceTestGit(t, task.WorktreePath, "branch", "--show-current"); branch != task.Branch {
				t.Fatalf("worktree branch = %q, want %q", branch, task.Branch)
			}
			turn.finish(t, "")
			o.wg.Wait()

			// A new orchestrator can resume, poll and clean up tasks with only the workspace on disk.
			o = workflowOrchestrator(t, cfg, client, mx, agent)
			if entry == "run" {
				_, err := o.FreshTask(ctx, id, ipc.FreshRequest{})
				must(t, err)
				agent.next(t).finish(t, "")
				o.wg.Wait()
				_, err = o.CleanupTask(ctx, "Project#9")
				must(t, err)
			} else {
				taskBranch.Store(task.Branch)
				stage.Store(1)
				o.PollForgejoOnce(ctx)
				review := agent.next(t)
				if review.session != "test-session" || !strings.Contains(review.request.Prompt, "reviewer") {
					t.Fatalf("review did not resume the task: %+v", review)
				}
				review.finish(t, "")
				o.wg.Wait()
				if updated := taskFromStore(t, o, id); updated.PRNumber != 4 || updated.Status != store.StatusIdle {
					t.Fatalf("task after review = %+v", updated)
				}

				workspaceTestGit(t, local, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "--allow-empty", "-m", "merged change")
				workspaceTestGit(t, local, "push", "origin", "trunk")
				workspaceTestGit(t, bare, "update-server-info")
				stage.Store(2)
				o.PollForgejoOnce(ctx)
				if got, want := workspaceTestGit(t, clone, "rev-parse", "HEAD"), workspaceTestGit(t, local, "rev-parse", "HEAD"); got != want {
					t.Fatalf("synced trunk = %s, want %s", got, want)
				}
			}
			if cleaned := taskFromStore(t, o, id); cleaned.Status != store.StatusCleaned {
				t.Fatalf("task after cleanup = %+v", cleaned)
			}
			if _, err := os.Stat(task.WorktreePath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("worktree after cleanup: %v", err)
			}
			if lookups := repoLookups.Load(); lookups != wantLookups {
				t.Fatalf("repository lookups = %d, want %d", lookups, wantLookups)
			}
		})
	}
}

func TestConcurrentWorkspaceClone(t *testing.T) {
	ctx := context.Background()
	bare, _ := initTestGitRepo(t)
	workspaceTestGit(t, bare, "update-server-info")
	files := http.StripPrefix("/owner/repo.git/", http.FileServer(http.Dir(bare)))
	var lookups atomic.Int32
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/api/v1/repos/owner/repo" {
			lookups.Add(1)
			fmt.Fprintf(w, `{"clone_url":"http://%s/owner/repo.git"}`, req.Host)
			return
		}
		files.ServeHTTP(w, req)
	}))
	t.Cleanup(fj.Close)
	root := t.TempDir()
	o := workflowOrchestrator(t, &config.Config{WorkspaceRoot: root, Forgejo: config.ForgejoConfig{URL: fj.URL}}, forgejo.NewClient(fj.URL, ""), nil)

	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 8 {
		wg.Go(func() {
			<-start
			repo, err := o.resolveRepo(ctx, "owner/repo", true)
			if err != nil || repo.LocalPath != filepath.Join(root, "repo") || repo.Name != "owner/repo" || repo.DefaultBase != "main" {
				t.Errorf("resolved repository = %+v, %v", repo, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if got := lookups.Load(); got != 1 {
		t.Fatalf("clone metadata fetched %d times", got)
	}
	entries, err := os.ReadDir(root)
	must(t, err)
	if len(entries) != 1 || entries[0].Name() != "repo" {
		t.Fatalf("workspace entries = %v", entries)
	}
}

func TestWorkspaceCloneFailureLeavesNoCheckout(t *testing.T) {
	ctx := context.Background()
	var lookups atomic.Int32
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/v1/repos/owner/unsafe":
			lookups.Add(1)
			fmt.Fprint(w, `{"clone_url":"file:///tmp/unsafe"}`)
		case "/api/v1/repos/owner/missing":
			lookups.Add(1)
			fmt.Fprintf(w, `{"clone_url":"http://%s/owner/missing.git"}`, req.Host)
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(fj.Close)
	root := t.TempDir()
	o := workflowOrchestrator(t, &config.Config{WorkspaceRoot: root}, forgejo.NewClient(fj.URL, ""), nil)

	for _, target := range []string{"../repo", "owner/.repo", "owner/repo/", "/owner/repo", "owner/repo\\path", "owner/repo name"} {
		if _, err := o.resolveRepo(ctx, target, true); !errors.Is(err, errRepoNotFound) {
			t.Errorf("unsafe target %q returned %v", target, err)
		}
	}
	if _, err := o.resolveRepo(ctx, "owner/missing", false); !errors.Is(err, errRepoNotFound) {
		t.Errorf("discovery-only resolution returned %v", err)
	}
	if count := lookups.Load(); count != 0 {
		t.Fatalf("expected no Forgejo lookups, got %d", count)
	}

	if _, err := o.resolveRepo(ctx, "owner/unsafe", true); err == nil || !strings.Contains(err.Error(), "unsafe clone URL") {
		t.Errorf("unsafe clone URL returned %v", err)
	}
	if _, err := o.resolveRepo(ctx, "owner/missing", true); err == nil || !strings.Contains(err.Error(), "clone owner/missing") {
		t.Errorf("missing remote returned %v", err)
	}
	entries, err := os.ReadDir(root)
	must(t, err)
	if len(entries) != 0 {
		t.Fatalf("failed clone left workspace entries: %v", entries)
	}
}
