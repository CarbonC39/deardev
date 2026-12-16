package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func TestLiveConfigAndRepoChanges(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	bin := filepath.Join(dir, "codex")
	argsPath := filepath.Join(dir, "args")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$DEARDEV_TEST_ARGS\"\ncat >/dev/null\n"), 0700); err != nil {
		t.Fatal(err)
	}
	writeBase := func(agent string) {
		t.Helper()
		data := fmt.Sprintf(`
data_dir = %q
socket_path = %q
default_agent = %q
[runners.codex]
bin = %q
model = "toml-model"
[prompts]
initial = "review"
[prompts.presets]
review = "TOML prompt {{.Title}}"
[[repos]]
name = "Owner/Repo"
alias = "original"
local_path = %q
`, dir, filepath.Join(dir, "daemon.sock"), agent, bin, dir)
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeBase("agy")
	base, err := config.LoadBase(path)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.SetConfigOverride(ctx, "default_agent", "opencode"); err != nil {
		t.Fatal(err)
	}
	o, err := New(Options{Config: base, BaseConfig: base, ConfigPath: path, Store: st})
	if err != nil {
		t.Fatal(err)
	}
	get := func(key, value, source string) {
		t.Helper()
		entry, err := o.ConfigGet(ctx, key)
		if err != nil || entry.Value != value || entry.Source != source {
			t.Fatalf("%s = %+v, %v, want %q [%s]", key, entry, err, value, source)
		}
	}
	set := func(key, value string) {
		t.Helper()
		if _, err := o.ConfigSet(ctx, ipc.ConfigSetRequest{Key: key, Value: value}); err != nil {
			t.Fatal(err)
		}
	}
	get("default_agent", "opencode", "db")
	writeBase("codex")
	if err := o.ReloadConfig(ctx); err != nil {
		t.Fatal(err)
	}
	get("default_agent", "opencode", "db")
	if _, err := o.ConfigUnset(ctx, ipc.ConfigKeyRequest{Key: "default_agent"}); err != nil {
		t.Fatal(err)
	}
	get("default_agent", "codex", "toml")
	writeBase("invalid")
	if err := o.ReloadConfig(ctx); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("invalid reload = %v", err)
	}
	get("default_agent", "codex", "toml")
	writeBase("codex")

	set("runners.codex.model", "db-model")
	set("runners.codex.reasoning_effort", "high")
	run := func(model, want string) {
		t.Helper()
		r, err := o.state.Load().runners.Get("codex")
		if err != nil {
			t.Fatal(err)
		}
		proc, err := r.Start(ctx, runner.RunRequest{
			Prompt: "test", Model: model, WorktreePath: dir, LogPath: filepath.Join(dir, "runner.log"),
			ExtraEnv: []string{"DEARDEV_TEST_ARGS=" + argsPath},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := proc.Wait(); err != nil {
			t.Fatal(err)
		}
		args, err := os.ReadFile(argsPath)
		if err != nil || !strings.Contains(string(args), "-m\n"+want+"\n") ||
			!strings.Contains(string(args), "model_reasoning_effort=\"high\"") {
			t.Fatalf("runner arguments = %q, %v", args, err)
		}
	}
	run("", "db-model")
	run("task-model", "task-model")

	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Body: "!config set prompts.presets.review Review  this {{.Title}}"})
	get("prompts.presets.review", "Review  this {{.Title}}", "db")
	cfg := o.state.Load().Config
	if prompt, err := cfg.ResolvePromptTemplate("", "", cfg.Prompts.Initial); err != nil || prompt != "Review  this {{.Title}}" {
		t.Fatalf("effective prompt = %q, %v", prompt, err)
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Body: "!config set forgejo.token forbidden"})
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Body: "!config unset prompts.presets.review"})
	get("prompts.presets.review", "TOML prompt {{.Title}}", "toml")
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{Body: "!config reload"})

	if _, err := o.ConfigSet(ctx, ipc.ConfigSetRequest{Key: "max_concurrent_tasks", Value: "0"}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("invalid concurrency update = %v", err)
	}
	get("max_concurrent_tasks", "2", "default")
	set("max_concurrent_tasks", "1")
	if err := o.sem.Acquire(ctx); err != nil {
		t.Fatal(err)
	}
	queued, cancelQueued := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancelQueued()
	if err := o.sem.Acquire(queued); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second acquisition with limit 1 = %v", err)
	}
	if _, err := o.ConfigUnset(ctx, ipc.ConfigKeyRequest{Key: "max_concurrent_tasks"}); err != nil {
		t.Fatal(err)
	}
	resized, cancelResized := context.WithTimeout(ctx, time.Second)
	defer cancelResized()
	if err := o.sem.Acquire(resized); err != nil {
		t.Fatal(err)
	}
	o.sem.Release()
	o.sem.Release()
	rows, err := st.GetConfigOverrides(ctx)
	if err != nil || len(rows) != 2 || rows["runners.codex.model"] != "db-model" {
		t.Fatalf("persisted keys = %v, %v", rows, err)
	}

	check := func(resp *ipc.ActionResponse, err error) {
		t.Helper()
		if err != nil || !resp.OK {
			t.Fatalf("repo action = %+v, %v", resp, err)
		}
	}
	collision := "original"
	if _, err := o.RepoAdd(ctx, ipc.RepoAddRequest{Name: "owner/other", RepoFields: ipc.RepoFields{Alias: &collision, LocalPath: &dir}}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("duplicate repo alias update = %v", err)
	}
	if rows, err := st.ListRepoOverrides(ctx); err != nil || len(rows) != 0 {
		t.Fatalf("invalid change committed: %+v, %v", rows, err)
	}
	check(o.RepoAdd(ctx, ipc.RepoAddRequest{Name: "owner/other", RepoFields: ipc.RepoFields{LocalPath: &dir}}))
	alias, no := "replacement", false
	check(o.RepoSet(ctx, ipc.RepoSetRequest{Target: "ORIGINAL", RepoFields: ipc.RepoFields{Alias: &alias, AutoCreatePR: &no}}))
	r, ok := o.state.Load().Config.ResolveRepo("replacement")
	if !ok || r.LocalPath != dir || config.BoolVal(r.AutoCreatePR, true) {
		t.Fatalf("partial set = %+v", r)
	}
	repos, _ := o.RepoList(ctx)
	if len(repos.Repos) != 2 || repos.Repos[0].Source != "db-override" || repos.Repos[1].Source != "db" {
		t.Fatalf("repo list = %+v", repos)
	}
	check(o.RepoRemove(ctx, ipc.RepoTargetRequest{Target: "owner/REPO"}))
	if _, ok := o.state.Load().Config.ResolveRepo("Owner/Repo"); ok {
		t.Fatal("removed TOML repo still visible")
	}
	check(o.RepoReset(ctx, ipc.RepoTargetRequest{Target: "replacement"}))
	check(o.RepoReset(ctx, ipc.RepoTargetRequest{Target: "owner/other"}))
	repos, _ = o.RepoList(ctx)
	if len(repos.Repos) != 1 || repos.Repos[0].Source != "toml" || repos.Repos[0].Alias != "original" {
		t.Fatalf("reset repo list = %+v", repos)
	}
}

func TestDynamicSemaphoreResize(t *testing.T) {
	var sem dynamicSemaphore
	sem.SetLimit(2)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for range 2 {
		if err := sem.Acquire(ctx); err != nil {
			t.Fatal(err)
		}
	}
	sem.SetLimit(1)
	wait := make(chan error, 1)
	go func() { wait <- sem.Acquire(ctx) }()
	sem.Release()
	select {
	case err := <-wait:
		t.Fatalf("acquired with active count equal to limit: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	sem.SetLimit(2)
	if err := <-wait; err != nil {
		t.Fatal(err)
	}
	sem.Release()
	sem.Release()
	canceled, stop := context.WithCancel(ctx)
	stop()
	if err := sem.Acquire(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled acquire = %v", err)
	}
}

func TestForgejoPollWakesForRepoAddedAfterStartup(t *testing.T) {
	calls := make(chan struct{}, 1)
	forge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case calls <- struct{}{}:
		default:
		}
		fmt.Fprint(w, "[]")
	}))
	defer forge.Close()
	dir := t.TempDir()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cfg := &config.Config{DataDir: dir, SocketPath: filepath.Join(dir, "daemon.sock")}
	cfg.Forgejo.PollInterval = config.Duration(time.Hour)
	o, err := New(Options{Config: cfg, Store: st, Forgejo: forgejo.NewClient(forge.URL, "test"), Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	done := make(chan error, 1)
	go func() { done <- o.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	client := ipc.NewClient(cfg.SocketPath)
	for {
		_, err := client.RepoList(ctx)
		if err == nil {
			break
		}
		if !ipc.IsDaemonUnavailable(err) || ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := client.RepoAdd(ctx, ipc.RepoAddRequest{Name: "owner/new", RepoFields: ipc.RepoFields{LocalPath: &dir}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-calls:
	case <-ctx.Done():
		t.Fatal("Forgejo poll did not wake after repository was added")
	}
}

func TestMatrixPromptPermissionsAndValidation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	root := filepath.Join(dir, "prompts")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	good := filepath.Join(root, "good.tmpl")
	private := filepath.Join(dir, "private.tmpl")
	bad := filepath.Join(root, "bad.tmpl")
	for path, value := range map[string]string{good: "Issue {{.Title}}", private: "Private", bad: "{{if}}"} {
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(root, "escape.tmpl")
	if err := os.Symlink(private, link); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cfg := &config.Config{DataDir: dir, Prompts: config.PromptsConfig{Presets: map[string]string{"trusted": private}}}
	o, err := New(Options{ConfigPath: filepath.Join(dir, "config.toml"), Config: cfg, Store: st})
	if err != nil {
		t.Fatal(err)
	}
	for _, spec := range []string{good, "trusted", "Issue {{.Title}}", "Issue\nsecond line"} {
		if _, err := o.matrixPromptSpec(ctx, cfg, spec); err != nil {
			t.Errorf("Matrix rejected %q: %v", spec, err)
		}
	}
	for _, spec := range []string{private, link, root, filepath.Join(root, "missing"), bad, private + "\n", "/tmp/{{.Title}}"} {
		if _, err := o.handleMatrixConfig(ctx, matrix.Command{ConfigAction: "set", Target: "prompts.initial", Note: spec}); !errors.Is(err, ipc.ErrBadRequest) {
			t.Errorf("Matrix accepted %q: %v", spec, err)
		}
	}
	if _, err := o.ConfigSet(ctx, ipc.ConfigSetRequest{Key: "prompts.initial", Value: "{{if}}"}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("accepted invalid template syntax: %v", err)
	}
	if _, err := o.ConfigSet(ctx, ipc.ConfigSetRequest{Key: "prompts.initial", Value: "unknown-preset"}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("accepted unknown preset: %v", err)
	}
	if rows, err := st.GetConfigOverrides(ctx); err != nil || len(rows) != 0 {
		t.Fatalf("invalid overrides persisted: %v, %v", rows, err)
	}
}

func TestRepoPatchFollowsTOMLReloadAndCaseInsensitiveOverrides(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	writeBase := func(branch string) {
		t.Helper()
		data := fmt.Sprintf("data_dir = %q\n[prompts.presets]\nReview = 'TOML {{.Title}}'\n[[repos]]\nname = 'owner/repo'\nlocal_path = %q\ndefault_base = %q\n", dir, dir, branch)
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeBase("main")
	st, err := store.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	o, err := New(Options{ConfigPath: path, Store: st})
	if err != nil {
		t.Fatal(err)
	}
	alias := "short"
	if _, err := o.RepoSet(ctx, ipc.RepoSetRequest{Target: "owner/repo", RepoFields: ipc.RepoFields{Alias: &alias}}); err != nil {
		t.Fatal(err)
	}
	writeBase("next")
	if err := o.ReloadConfig(ctx); err != nil {
		t.Fatal(err)
	}
	if repo, ok := o.runtime(ctx).Config.ResolveRepo(alias); !ok || repo.DefaultBase != "next" {
		t.Fatalf("sparse repo after reload = %+v", repo)
	}
	for _, key := range []string{"prompts.presets.REVIEW", "forgejo.label_templates.Ready"} {
		if _, err := o.ConfigSet(ctx, ipc.ConfigSetRequest{Key: key, Value: "DB {{.Title}}"}); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"prompts.presets.ReViEw", "forgejo.label_templates.READY"} {
		entry, err := o.ConfigGet(ctx, key)
		if err != nil || entry.Value != "DB {{.Title}}" || entry.Source != "db" {
			t.Fatalf("case-insensitive get %q = %+v, %v", key, entry, err)
		}
		if _, err := o.ConfigUnset(ctx, ipc.ConfigKeyRequest{Key: key}); err != nil {
			t.Fatal(err)
		}
	}
	if value, ok := o.runtime(ctx).Config.Prompts.Presets["Review"]; !ok || value != "TOML {{.Title}}" {
		t.Fatalf("base preset after unset = %q, %t", value, ok)
	}
}
