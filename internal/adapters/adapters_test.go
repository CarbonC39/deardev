package adapters

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestInstallCheckAndPreserveUserHooks(t *testing.T) {
	home := t.TempDir()

	installed, missing := CheckInstalled(home)
	if len(installed) != 0 || len(missing) != 3 {
		t.Fatalf("initial CheckInstalled: installed=%+v missing=%+v", installed, missing)
	}

	// Pre-populate ~/.gemini/config/hooks.json with restrictive 0600 mode and an existing user hook.
	hooksPath := filepath.Join(home, ".gemini", "config", "hooks.json")
	if err := os.MkdirAll(filepath.Dir(hooksPath), 0o700); err != nil {
		t.Fatal(err)
	}
	existingHooks := `{"my-lint":{"PostToolUse":[{"matcher":"run_command","hooks":[{"type":"command","command":"echo ok"}]}]}}`
	if err := os.WriteFile(hooksPath, []byte(existingHooks), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := Install(home, nil)
	if err != nil {
		t.Fatalf("Install all: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("installed count = %d, want 3", len(got))
	}

	installed, missing = CheckInstalled(home)
	if len(installed) != 3 || len(missing) != 0 {
		t.Fatalf("after install: installed=%+v missing=%+v", installed, missing)
	}

	// Verify existing user hook in hooks.json was preserved alongside deardev-mx and kept 0600 mode.
	info, err := os.Stat(hooksPath)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("hooks.json permissions = %o, want 600", perm)
	}
	rawHooks, err := os.ReadFile(hooksPath)
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]json.RawMessage
	if err := json.Unmarshal(rawHooks, &parsed); err != nil {
		t.Fatalf("hooks.json invalid JSON: %v", err)
	}
	if _, ok := parsed["my-lint"]; !ok {
		t.Fatalf("user hook my-lint was clobbered: %s", string(rawHooks))
	}
	if _, ok := parsed[agyHookKey]; !ok {
		t.Fatalf("missing %s hook: %s", agyHookKey, string(rawHooks))
	}

	// Tampering with pi extension is detected and fixed by selective reinstall.
	piPath := filepath.Join(home, ".pi", "agent", "extensions", "deardev-mx.ts")
	if err := os.WriteFile(piPath, []byte("// stale"), 0o644); err != nil {
		t.Fatal(err)
	}
	installed, missing = CheckInstalled(home)
	if len(installed) != 2 || len(missing) != 1 || missing[0].Name != "pi" {
		t.Fatalf("after tamper: installed=%+v missing=%+v", installed, missing)
	}
	if _, err := Install(home, []string{"pi", "PI"}); err != nil {
		t.Fatalf("selective install: %v", err)
	}
	installed, missing = CheckInstalled(home)
	if len(installed) != 3 || len(missing) != 0 {
		t.Fatalf("after reinstall: installed=%+v missing=%+v", installed, missing)
	}
}

func TestInstallValidationErrors(t *testing.T) {
	home := t.TempDir()
	if _, err := Install("", nil); err == nil {
		t.Fatal("expected error for empty home")
	}
	if _, err := Install(home, []string{"codex"}); err == nil || !strings.Contains(err.Error(), "codex queue") {
		t.Fatalf("expected clear codex message, got %v", err)
	}
	if _, err := Install(home, []string{"unknown"}); err == nil {
		t.Fatal("expected error for unknown agent")
	}

	// Malformed existing hooks.json must fail rather than overwrite user config.
	hooksPath := filepath.Join(home, ".gemini", "config", "hooks.json")
	if err := os.MkdirAll(filepath.Dir(hooksPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hooksPath, []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Install(home, []string{"agy"}); err == nil {
		t.Fatal("expected error on invalid hooks.json")
	}

	// JSON null root must fail cleanly instead of panicking.
	if err := os.WriteFile(hooksPath, []byte("null\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Install(home, []string{"agy"}); err == nil || !strings.Contains(err.Error(), "must be an object") {
		t.Fatalf("expected non-object error for null hooks.json, got %v", err)
	}

	// Brand-new hooks.json uses restrictive 0600 permissions by default.
	freshHome := t.TempDir()
	if _, err := Install(freshHome, []string{"agy"}); err != nil {
		t.Fatalf("fresh agy install: %v", err)
	}
	freshInfo, err := os.Stat(filepath.Join(freshHome, ".gemini", "config", "hooks.json"))
	if err != nil {
		t.Fatal(err)
	}
	if perm := freshInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("fresh hooks.json permissions = %o, want 600", perm)
	}
}

func TestAdapterStatusLifecycle(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node.js is required for the TypeScript adapter test")
	}
	t.Setenv("DEARDEV_TASK_ID", "")
	t.Setenv("DEARDEV_TASK_TOKEN", "")
	home := t.TempDir()
	if _, err := Install(home, []string{"pi", "opencode"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, node, "--experimental-strip-types", "testdata/mx_lifecycle.mjs",
		filepath.Join(home, ".pi", "agent", "extensions", "deardev-mx.ts"),
		filepath.Join(home, ".config", "opencode", "plugins", "deardev-mx.ts"))
	if out, err := cmd.CombinedOutput(); err != nil {
		if strings.Contains(string(out), "bad option: --experimental-strip-types") {
			t.Skip("Node.js does not support loading TypeScript modules")
		}
		t.Fatalf("adapter lifecycle test: %v\n%s", err, out)
	}
}
