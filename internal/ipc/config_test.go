package ipc_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"forge.lomia.uk/CarbonC/deardev/internal/config"
	"forge.lomia.uk/CarbonC/deardev/internal/ipc"
	"forge.lomia.uk/CarbonC/deardev/internal/orchestrator"
	"forge.lomia.uk/CarbonC/deardev/internal/store"
)

func TestConfigAndRepoIPCRoundTrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	socket := filepath.Join(dir, "ipc.sock")
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	o, err := orchestrator.New(orchestrator.Options{
		Config: &config.Config{DataDir: dir, SocketPath: socket}, Store: st,
	})
	if err != nil {
		t.Fatal(err)
	}
	server := ipc.NewServer(socket, o)
	if err := server.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := ipc.NewClient(socket)
	check := func(resp *ipc.ActionResponse, err error) {
		t.Helper()
		if err != nil || !resp.OK {
			t.Fatalf("action = %+v, %v", resp, err)
		}
	}
	key := "forgejo.label_templates.ready & review"
	check(client.ConfigSet(ctx, ipc.ConfigSetRequest{Key: key, Value: "Review {{.Title}}"}))
	show, err := client.ConfigShow(ctx, true)
	if err != nil || len(show.Entries) != 1 || show.Entries[0].Key != key {
		t.Fatalf("config show = %+v, %v", show, err)
	}
	entry, err := client.ConfigGet(ctx, key)
	if err != nil || entry.Value != "Review {{.Title}}" || entry.Source != "db" {
		t.Fatalf("config get = %+v, %v", entry, err)
	}
	if _, err := client.ConfigSet(ctx, ipc.ConfigSetRequest{Key: "forgejo.token", Value: "secret"}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("setting TOML-only key = %v", err)
	}
	check(client.ConfigUnset(ctx, ipc.ConfigKeyRequest{Key: key}))
	check(client.ConfigReload(ctx))

	name, alias, path, agent := "owner/repo", "short", filepath.Join(dir, "local"), "codex"
	check(client.RepoAdd(ctx, ipc.RepoAddRequest{Name: name, RepoFields: ipc.RepoFields{Alias: &alias, LocalPath: &path}}))
	check(client.RepoSet(ctx, ipc.RepoSetRequest{Target: name, RepoFields: ipc.RepoFields{DefaultAgent: &agent}}))
	list, err := client.RepoList(ctx)
	if err != nil || len(list.Repos) != 1 || list.Repos[0].Alias != alias ||
		list.Repos[0].DefaultAgent != agent || list.Repos[0].LocalPath != path || list.Repos[0].Source != "db" {
		t.Fatalf("repo list = %+v, %v", list, err)
	}
	check(client.RepoRemove(ctx, ipc.RepoTargetRequest{Target: name}))
	check(client.RepoReset(ctx, ipc.RepoTargetRequest{Target: name}))
	list, err = client.RepoList(ctx)
	if err != nil || len(list.Repos) != 0 {
		t.Fatalf("repo list after removal = %+v, %v", list, err)
	}
}

func TestTemplateIPCRoundTrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	socket := filepath.Join(dir, "ipc.sock")
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cfg := &config.Config{DataDir: dir, SocketPath: socket}
	cfg.Prompts.Presets = map[string]string{"style": "TOML {{.Goal}}"}
	o, err := orchestrator.New(orchestrator.Options{Config: cfg, Store: st})
	if err != nil {
		t.Fatal(err)
	}
	server := ipc.NewServer(socket, o)
	if err := server.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := ipc.NewClient(socket)
	if _, err := client.TemplateSave(ctx, ipc.TemplateSaveRequest{Name: "style", Body: "README.md"}); err != nil {
		t.Fatal(err)
	}
	list, err := client.TemplateList(ctx)
	if err != nil || len(list.Templates) != 1 || list.Templates[0].Source != "db" || list.Templates[0].Kind != "initial" {
		t.Fatalf("list = %+v, %v", list, err)
	}
	entry, err := client.TemplateGet(ctx, "STYLE")
	if err != nil || entry.Body != "README.md" || entry.Source != "db" {
		t.Fatalf("entry = %+v, %v", entry, err)
	}
	if _, err := client.TemplateSave(ctx, ipc.TemplateSaveRequest{Name: "style", Kind: "supplement", Body: "{{.IssueBody}}"}); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("validation = %v", err)
	}
	if _, err := client.TemplateRemove(ctx, ipc.TemplateRemoveRequest{Name: "style"}); err != nil {
		t.Fatal(err)
	}
	entry, err = client.TemplateGet(ctx, "style")
	if err != nil || entry.Body != "TOML {{.Goal}}" || entry.Source != "toml" {
		t.Fatalf("fallback = %+v, %v", entry, err)
	}
}
