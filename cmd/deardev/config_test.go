package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"forge.lomia.uk/CarbonC/deardev/internal/config"
	"forge.lomia.uk/CarbonC/deardev/internal/ipc"
	"forge.lomia.uk/CarbonC/deardev/internal/orchestrator"
	"forge.lomia.uk/CarbonC/deardev/internal/store"
)

func TestOperationConfigUsesDaemonGeneration(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path, socket := filepath.Join(dir, "config.toml"), filepath.Join(dir, "daemon.sock")
	old := cfgPath
	cfgPath = path
	t.Cleanup(func() { cfgPath = old })
	writeConfig := func(label string) {
		t.Helper()
		raw := fmt.Sprintf("data_dir = %q\nsocket_path = %q\n[forgejo]\ntrigger_label = %q\n[docs]\ngdrive_remote = %q\n[[repos]]\nname = %q\n", dir, socket, label, label, "owner/"+label)
		if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeConfig("online")
	base, err := config.LoadBase(path)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(stateDBPath(base))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	o, err := orchestrator.New(orchestrator.Options{Config: base, Store: st})
	if err != nil {
		t.Fatal(err)
	}
	server := ipc.NewServer(socket, o)
	if err := server.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	writeConfig("offline")
	check := func(want string) {
		t.Helper()
		got, err := loadOperationConfig(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got.Forgejo.TriggerLabel != want || got.Docs.GDriveRemote != want || len(got.Repos) != 1 || got.Repos[0].Name != "owner/"+want {
			t.Fatalf("effective settings for %s = %s, %s, %+v", want, got.Forgejo.TriggerLabel, got.Docs.GDriveRemote, got.Repos)
		}
	}
	check("online")
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	check("offline")
}
