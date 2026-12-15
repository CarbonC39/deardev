package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"forge.lomia.uk/CarbonC/deardev/internal/ipc"
	"forge.lomia.uk/CarbonC/deardev/internal/orchestrator"
)

func workflowCLIConfig(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	socket := filepath.Join(dir, "daemon.sock")
	old := cfgPath
	cfgPath = filepath.Join(dir, "config.toml")
	t.Cleanup(func() { cfgPath = old })
	if err := os.WriteFile(cfgPath, []byte(fmt.Sprintf("data_dir = %q\nsocket_path = %q\n[prompts.presets]\nstyle = 'TOML {{.Goal}}'\n", dir, socket)), 0600); err != nil {
		t.Fatal(err)
	}
	return socket
}

func TestTemplateCLIOfflineEditor(t *testing.T) {
	workflowCLIConfig(t)
	var out bytes.Buffer
	run := func(args ...string) error {
		t.Helper()
		out.Reset()
		cmd := newTemplateCmd()
		cmd.SetArgs(args)
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		return cmd.Execute()
	}
	editor := filepath.Join(t.TempDir(), "editor")
	t.Setenv("VISUAL", editor)
	setEditor := func(script string) {
		t.Helper()
		if err := os.WriteFile(editor, []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	setEditor(`printf 'README.md' > "$1"`)
	if err := run("edit", "style"); err != nil {
		t.Fatal(err)
	}
	if err := run("show", "style"); err != nil || out.String() != "README.md" {
		t.Fatalf("show = %q, %v", out.String(), err)
	}
	if err := run("list", "--json"); err != nil || !strings.Contains(out.String(), `"source":"db"`) {
		t.Fatalf("list = %q, %v", out.String(), err)
	}
	for _, script := range []string{"exit 0", `: > "$1"`, `printf '{{.Unknown}}' > "$1"`, "exit 2"} {
		setEditor(script)
		_ = run("edit", "style")
		if err := run("show", "style"); err != nil || out.String() != "README.md" {
			t.Fatalf("edit %q overwrote template: %q, %v", script, out.String(), err)
		}
	}
	if err := run("rm", "style"); err != nil || !strings.Contains(out.String(), "TOML preset") {
		t.Fatalf("rm = %q, %v", out.String(), err)
	}
	if err := run("show", "style"); err != nil || out.String() != "TOML {{.Goal}}" {
		t.Fatalf("fallback = %q, %v", out.String(), err)
	}
}

type runCapture struct {
	*orchestrator.Orchestrator
	requests chan ipc.RunTaskRequest
}

func (h runCapture) RunTask(_ context.Context, req ipc.RunTaskRequest) (*ipc.ActionResponse, error) {
	h.requests <- req
	return &ipc.ActionResponse{OK: true}, nil
}

func TestRunCLINoteInputs(t *testing.T) {
	socket := workflowCLIConfig(t)
	handler := runCapture{requests: make(chan ipc.RunTaskRequest, 4)}
	server := ipc.NewServer(socket, handler)
	if err := server.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	note := "Keep changes small\n    preserve indentation"
	path := filepath.Join(t.TempDir(), "note")
	if err := os.WriteFile(path, []byte(note), 0600); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) error {
		t.Helper()
		cmd := newRunCmd()
		cmd.SilenceErrors, cmd.SilenceUsage = true, true
		cmd.SetArgs(append([]string{"owner/repo#42"}, args...))
		cmd.SetIn(strings.NewReader(note))
		return cmd.Execute()
	}
	for _, args := range [][]string{{"--note", note}, {"--note-file", "-"}, {"--note-file", path}} {
		if err := run(args...); err != nil {
			t.Fatal(err)
		}
		select {
		case req := <-handler.requests:
			if req.Note != note {
				t.Fatalf("note = %q", req.Note)
			}
		default:
			t.Fatal("dispatch did not reach IPC")
		}
	}
	if err := run("--note", note, "--note-file", "-"); err == nil {
		t.Fatal("mutually exclusive note flags accepted")
	}
}
