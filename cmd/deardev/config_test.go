package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/orchestrator"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
	"github.com/spf13/cobra"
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

func TestAgentFlagListsRegisteredDrivers(t *testing.T) {
	for _, build := range []func() *cobra.Command{newRunCmd, newReworkCmd} {
		cmd := build()
		usage := cmd.Flags().Lookup("agent").Usage
		if !strings.Contains(usage, runner.FormatDriverList("|")) {
			t.Errorf("%s --agent usage = %q", cmd.Name(), usage)
		}
	}
}

func TestDoctorChecksConfiguredRunnerBinary(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "custom-codex")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	old := cfgPath
	cfgPath = filepath.Join(dir, "config.toml")
	t.Cleanup(func() { cfgPath = old })
	config := fmt.Sprintf("data_dir = %q\n[runners.codex]\nbin = %q\n", dir, bin)
	if err := os.WriteFile(cfgPath, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	cmd := newDoctorCmd()
	cmd.SetOut(&output)
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("[OK  ] %-16s %s", "codex", bin)
	if !strings.Contains(output.String(), want) {
		t.Fatalf("doctor output missing %q: %s", want, output.String())
	}
}
