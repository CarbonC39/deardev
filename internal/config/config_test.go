package config

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDurationTextCodec(t *testing.T) {
	var d Duration
	if err := d.UnmarshalText([]byte("20s")); err != nil {
		t.Fatalf("UnmarshalText(20s): %v", err)
	}
	if d.Std() != 20*time.Second {
		t.Fatalf("got %v, want 20s", d.Std())
	}
	got, err := d.MarshalText()
	if err != nil {
		t.Fatalf("MarshalText: %v", err)
	}
	if string(got) != "20s" {
		t.Fatalf("got %q, want %q", string(got), "20s")
	}

	if err := d.UnmarshalText([]byte("")); err != nil {
		t.Fatalf("UnmarshalText(empty): %v", err)
	}
	if d.Std() != 0 {
		t.Fatalf("got %v, want 0", d.Std())
	}

	if err := d.UnmarshalText([]byte("not-a-duration")); err == nil {
		t.Fatal("expected error for invalid duration")
	}
}

func TestDefaultConfigPath(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", "/tmp/custom-xdg")
	want := "/tmp/custom-xdg/deardev/config.toml"
	if got := DefaultConfigPath(); got != want {
		t.Fatalf("DefaultConfigPath() = %q, want %q", got, want)
	}

	t.Setenv("XDG_CONFIG_HOME", "")
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatalf("UserHomeDir: %v", err)
	}
	wantHome := filepath.Join(home, ".config", "deardev", "config.toml")
	if got := DefaultConfigPath(); got != wantHome {
		t.Fatalf("DefaultConfigPath() = %q, want %q", got, wantHome)
	}
}

func TestLoadDefaults(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "config.toml")
	content := `
[forgejo]
url = "https://forge.example.com/"
token = "tok123"

[[repos]]
name = "CarbonC/deardev"
local_path = "~/src/deardev"
`
	if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	t.Setenv("XDG_RUNTIME_DIR", "/run/user/1000")

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	home, _ := os.UserHomeDir()
	wantDataDir := filepath.Join(home, ".local", "share", "deardev")
	if cfg.DataDir != wantDataDir {
		t.Errorf("DataDir = %q, want %q", cfg.DataDir, wantDataDir)
	}
	if cfg.SocketPath != "/run/user/1000/deardev.sock" {
		t.Errorf("SocketPath = %q, want /run/user/1000/deardev.sock", cfg.SocketPath)
	}
	if cfg.MaxConcurrentTasks != 2 {
		t.Errorf("MaxConcurrentTasks = %d, want 2", cfg.MaxConcurrentTasks)
	}
	if cfg.DefaultAgent != "agy" {
		t.Errorf("DefaultAgent = %q, want agy", cfg.DefaultAgent)
	}

	if cfg.Forgejo.URL != "https://forge.example.com" {
		t.Errorf("Forgejo.URL = %q, want trimmed URL", cfg.Forgejo.URL)
	}
	if cfg.Forgejo.PollInterval.Std() != 20*time.Second {
		t.Errorf("Forgejo.PollInterval = %v, want 20s", cfg.Forgejo.PollInterval)
	}
	if cfg.Forgejo.TriggerLabel != "ai" {
		t.Errorf("Forgejo.TriggerLabel = %q, want ai", cfg.Forgejo.TriggerLabel)
	}
	if !BoolVal(cfg.Forgejo.RemoveTriggerLabel, false) {
		t.Errorf("Forgejo.RemoveTriggerLabel should default to true")
	}
	if cfg.Forgejo.SolutionReaction != "rocket" {
		t.Errorf("Forgejo.SolutionReaction = %q, want rocket", cfg.Forgejo.SolutionReaction)
	}
	if len(cfg.Forgejo.IgnoreSections) != 0 {
		t.Errorf("IgnoreSections = %v, want empty slice by default", cfg.Forgejo.IgnoreSections)
	}

	// Verify explicit empty trigger_label disables label triggering instead of reverting to "ai".
	noLabelPath := filepath.Join(tmp, "nolabel.toml")
	if err := os.WriteFile(noLabelPath, []byte("[forgejo]\ntrigger_label = \"\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	noLabelCfg, err := Load(noLabelPath)
	if err != nil {
		t.Fatalf("Load nolabel.toml: %v", err)
	}
	if noLabelCfg.Forgejo.TriggerLabel != "" {
		t.Errorf("explicit empty trigger_label = %q, want empty", noLabelCfg.Forgejo.TriggerLabel)
	}

	if cfg.Docs.RcloneBin != "rclone" || cfg.Docs.GDriveRemote != "gdrive" || cfg.Docs.ExportFormat != "md,xlsx,pptx,svg" {
		t.Errorf("unexpected Docs defaults: %+v", cfg.Docs)
	}

	if cfg.Runners.Agy.Bin != "agy" || cfg.Runners.Agy.Mode != "auto" {
		t.Errorf("unexpected Agy defaults: %+v", cfg.Runners.Agy)
	}
	if cfg.Runners.Codex.Bin != "codex" || !BoolVal(cfg.Runners.Codex.ApproveForMe, false) || cfg.Runners.Codex.Sandbox != "workspace-write" {
		t.Errorf("unexpected Codex defaults: %+v", cfg.Runners.Codex)
	}
	if cfg.Runners.Opencode.Bin != "opencode" || !BoolVal(cfg.Runners.Opencode.Auto, false) {
		t.Errorf("unexpected Opencode defaults: %+v", cfg.Runners.Opencode)
	}

	if !BoolVal(cfg.Power.Enabled, false) {
		t.Errorf("Power.Enabled should default to true")
	}
	if cfg.Power.GracePeriod.Std() != 60*time.Second {
		t.Errorf("Power.GracePeriod = %v, want 60s", cfg.Power.GracePeriod)
	}
	if cfg.Power.IdleThreshold.Std() != 10*time.Minute {
		t.Errorf("Power.IdleThreshold = %v, want 10m", cfg.Power.IdleThreshold)
	}
	if !BoolVal(cfg.Power.CheckSSH, false) || !BoolVal(cfg.Power.CheckDesktopIdle, false) || !BoolVal(cfg.Power.NotifyDesktop, false) {
		t.Errorf("Power bool defaults mismatch: %+v", cfg.Power)
	}
	wantWatch := []string{"agy", "codex", "opencode", "nvim", "rclone", "nix"}
	if !reflect.DeepEqual(cfg.Power.WatchProcesses, wantWatch) {
		t.Errorf("Power.WatchProcesses = %v, want %v", cfg.Power.WatchProcesses, wantWatch)
	}
	if cfg.Power.PoweroffCmd != "systemctl poweroff" {
		t.Errorf("Power.PoweroffCmd = %q", cfg.Power.PoweroffCmd)
	}
	if cfg.Power.AllowAgentShutdown {
		t.Errorf("Power.AllowAgentShutdown should default to false")
	}

	if len(cfg.Repos) != 1 {
		t.Fatalf("len(Repos) = %d, want 1", len(cfg.Repos))
	}
	r := cfg.Repos[0]
	if r.DefaultBase != "main" || r.BranchPrefix != "deardev" || !BoolVal(r.AutoCreatePR, false) {
		t.Errorf("unexpected Repo defaults: %+v", r)
	}
	wantLocal := filepath.Join(home, "src", "deardev")
	if r.LocalPath != wantLocal {
		t.Errorf("Repo.LocalPath = %q, want %q", r.LocalPath, wantLocal)
	}
}

func TestLoadSocketFallbackAndOverrides(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "config.toml")
	content := `
data_dir = "/var/lib/deardev"
max_concurrent_tasks = 4
default_agent = "codex"

[forgejo]
url = "https://git.example.com"
poll_interval = "45s"
remove_trigger_label = false
ignore_sections = []

[matrix]
enabled = true
homeserver_url = "https://matrix.example.com/"
access_token = "m_tok"
room_id = "!room:example.com"
allowed_users = ["@alice:example.com"]

[runners.codex]
approve_for_me = false
sandbox = "read-only"
reasoning_effort = "high"

[runners.opencode]
auto = false
standalone = true

[power]
enabled = false
grace_period = "90s"
idle_threshold = "15m"
check_ssh = false
check_desktop_idle = false
watch_processes = []
allow_agent_shutdown = true
notify_desktop = false

[[repos]]
alias = "dd"
name = "CarbonC/deardev"
default_base = "develop"
default_agent = "opencode"
branch_prefix = "bot"
auto_shutdown = true
auto_create_pr = false
`
	if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	t.Setenv("XDG_RUNTIME_DIR", "")

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	wantSock := fmt.Sprintf("/tmp/deardev-%d.sock", os.Getuid())
	if cfg.SocketPath != wantSock {
		t.Errorf("SocketPath = %q, want %q", cfg.SocketPath, wantSock)
	}
	if BoolVal(cfg.Forgejo.RemoveTriggerLabel, true) {
		t.Errorf("expected RemoveTriggerLabel=false")
	}
	if cfg.Forgejo.IgnoreSections == nil || len(cfg.Forgejo.IgnoreSections) != 0 {
		t.Errorf("expected empty non-nil IgnoreSections, got %#v", cfg.Forgejo.IgnoreSections)
	}
	if cfg.Matrix.HomeserverURL != "https://matrix.example.com" {
		t.Errorf("Matrix.HomeserverURL = %q", cfg.Matrix.HomeserverURL)
	}
	if BoolVal(cfg.Runners.Codex.ApproveForMe, true) {
		t.Errorf("expected Codex.ApproveForMe=false")
	}
	if BoolVal(cfg.Runners.Opencode.Auto, true) || !BoolVal(cfg.Runners.Opencode.Standalone, false) {
		t.Errorf("unexpected Opencode overrides: %+v", cfg.Runners.Opencode)
	}
	if BoolVal(cfg.Power.Enabled, true) || BoolVal(cfg.Power.CheckSSH, true) || BoolVal(cfg.Power.CheckDesktopIdle, true) || BoolVal(cfg.Power.NotifyDesktop, true) {
		t.Errorf("expected power bool overrides to be false: %+v", cfg.Power)
	}
	if cfg.Power.WatchProcesses == nil || len(cfg.Power.WatchProcesses) != 0 {
		t.Errorf("expected empty WatchProcesses, got %#v", cfg.Power.WatchProcesses)
	}
	if !cfg.Power.AllowAgentShutdown {
		t.Errorf("expected AllowAgentShutdown=true")
	}
	if BoolVal(cfg.Repos[0].AutoCreatePR, true) {
		t.Errorf("expected AutoCreatePR=false")
	}
}

func TestLoadValidationErrors(t *testing.T) {
	cases := []struct {
		name    string
		content string
		wantErr string
	}{
		{
			name:    "invalid max_concurrent_tasks",
			content: "max_concurrent_tasks = -1\n",
			wantErr: "max_concurrent_tasks",
		},
		{
			name:    "invalid forgejo url",
			content: "[forgejo]\nurl = \"://bad\"\n",
			wantErr: "forgejo.url",
		},
		{
			name:    "matrix enabled without homeserver",
			content: "[matrix]\nenabled = true\nroom_id = \"!r:x\"\n",
			wantErr: "matrix.homeserver_url",
		},
		{
			name:    "matrix enabled without room_id",
			content: "[matrix]\nenabled = true\nhomeserver_url = \"https://m.example.com\"\n",
			wantErr: "matrix.room_id",
		},
		{
			name:    "repo bad format",
			content: "[[repos]]\nname = \"justname\"\n",
			wantErr: "owner/repo",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.toml")
			if err := os.WriteFile(p, []byte(tc.content), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := Load(p)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestResolveSecretAndTokens(t *testing.T) {
	tmp := t.TempDir()
	tokFile := filepath.Join(tmp, "token.txt")
	if err := os.WriteFile(tokFile, []byte("  file-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyFile := filepath.Join(tmp, "empty.txt")
	if err := os.WriteFile(emptyFile, []byte("   \n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("TEST_DEARDEV_TOK", "env-secret")

	// Direct takes precedence.
	got, err := ResolveSecret("direct-secret", "TEST_DEARDEV_TOK", tokFile)
	if err != nil || got != "direct-secret" {
		t.Fatalf("direct: got (%q, %v)", got, err)
	}

	// Env var next.
	got, err = ResolveSecret("", "TEST_DEARDEV_TOK", tokFile)
	if err != nil || got != "env-secret" {
		t.Fatalf("env: got (%q, %v)", got, err)
	}

	// File next, trimmed.
	got, err = ResolveSecret("", "UNSET_VAR_XYZ", tokFile)
	if err != nil || got != "file-secret" {
		t.Fatalf("file: got (%q, %v)", got, err)
	}

	// Empty file errors.
	if _, err := ResolveSecret("", "", emptyFile); err == nil {
		t.Fatal("expected error for empty secret file")
	}

	// Missing file errors.
	if _, err := ResolveSecret("", "", filepath.Join(tmp, "missing")); err == nil {
		t.Fatal("expected error for missing secret file")
	}

	// Config helpers.
	cfg := &Config{
		Forgejo: ForgejoConfig{Token: "fj-tok"},
		Matrix:  MatrixConfig{AccessTokenFile: tokFile},
	}
	if tok, err := cfg.ForgejoToken(); err != nil || tok != "fj-tok" {
		t.Fatalf("ForgejoToken: got (%q, %v)", tok, err)
	}
	if tok, err := cfg.MatrixToken(); err != nil || tok != "file-secret" {
		t.Fatalf("MatrixToken: got (%q, %v)", tok, err)
	}
}

func TestResolveRepoAndHelpers(t *testing.T) {
	cfg := &Config{
		DataDir:      "/data/deardev",
		DefaultAgent: "agy",
		Repos: []RepoConfig{
			{Alias: "dd", Name: "CarbonC/deardev", DefaultAgent: "codex"},
			{Alias: "notes", Name: "Alice/work-notes"},
		},
	}

	if r, ok := cfg.ResolveRepo("carbonc/deardev"); !ok || r.Alias != "dd" {
		t.Errorf("exact name match failed: (%+v, %v)", r, ok)
	}
	if r, ok := cfg.ResolveRepo("NOTES"); !ok || r.Name != "Alice/work-notes" {
		t.Errorf("alias match failed: (%+v, %v)", r, ok)
	}
	if r, ok := cfg.ResolveRepo("work-notes"); !ok || r.Name != "Alice/work-notes" {
		t.Errorf("short name match failed: (%+v, %v)", r, ok)
	}
	if _, ok := cfg.ResolveRepo("unknown"); ok {
		t.Error("expected unknown repo not to match")
	}
	if _, ok := cfg.ResolveRepo("   "); ok {
		t.Error("expected blank query not to match")
	}

	wantWT := filepath.Join("/data/deardev", "worktrees", "CarbonC", "deardev", "issue-42")
	if got := cfg.WorktreeDir("CarbonC/deardev", 42); got != wantWT {
		t.Errorf("WorktreeDir = %q, want %q", got, wantWT)
	}

	wantTD := filepath.Join("/data/deardev", "tasks", "CarbonC-deardev-42")
	if got := cfg.TaskDir("CarbonC-deardev-42"); got != wantTD {
		t.Errorf("TaskDir = %q, want %q", got, wantTD)
	}

	if got := cfg.Repos[0].EffectiveAgent(cfg.DefaultAgent); got != "codex" {
		t.Errorf("EffectiveAgent = %q, want codex", got)
	}
	if got := cfg.Repos[1].EffectiveAgent(cfg.DefaultAgent); got != "agy" {
		t.Errorf("EffectiveAgent = %q, want agy", got)
	}
	var nilRepo *RepoConfig
	if got := nilRepo.EffectiveAgent(""); got != "agy" {
		t.Errorf("nilRepo.EffectiveAgent = %q, want agy", got)
	}

	bTrue := true
	bFalse := false
	if !BoolVal(nil, true) || BoolVal(nil, false) {
		t.Error("BoolVal(nil) mismatch")
	}
	if !BoolVal(&bTrue, false) || BoolVal(&bFalse, true) {
		t.Error("BoolVal(non-nil) mismatch")
	}
}

func TestTriggerLabelsOrderAndTemplatePresetValidation(t *testing.T) {
	cfg := &Config{
		Forgejo: ForgejoConfig{
			TriggerLabel: "ai",
			LabelTemplates: map[string]string{
				"ai:quick":   "quick",
				"ai:foreman": "foreman",
			},
		},
		Prompts: PromptsConfig{
			Presets: map[string]string{
				"foreman": "Foreman: {{.Goal}}",
				"quick":   "Quick: {{.Goal}}",
			},
		},
	}

	// Specific label_templates keys must come before generic trigger_label so specific templates win.
	wantLabels := []string{"ai:foreman", "ai:quick", "ai"}
	if got := cfg.TriggerLabels(); !reflect.DeepEqual(got, wantLabels) {
		t.Fatalf("TriggerLabels() = %v, want %v", got, wantLabels)
	}

	// Known preset resolves cleanly.
	got, err := cfg.ResolvePromptTemplate("", "foreman", "")
	if err != nil || got != "Foreman: {{.Goal}}" {
		t.Fatalf("ResolvePromptTemplate(repo preset) = (%q, %v)", got, err)
	}

	// Typos in repo/global/explicit presets must all fail fast instead of becoming literal prompt strings.
	for _, tc := range []struct {
		name               string
		explicit, repo, gl string
	}{
		{"explicit typo", "forreman", "", ""},
		{"repo typo", "", "forreman", ""},
		{"global typo", "", "", "forreman"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := cfg.ResolvePromptTemplate(tc.explicit, tc.repo, tc.gl); err == nil || !strings.Contains(err.Error(), "unknown prompt template preset") {
				t.Fatalf("expected unknown preset error, got %v", err)
			}
		})
	}

	// Inline template string with Go template placeholders is still allowed.
	inline, err := cfg.ResolvePromptTemplate("", "Custom {{.Goal}}", "")
	if err != nil || inline != "Custom {{.Goal}}" {
		t.Fatalf("inline template = (%q, %v)", inline, err)
	}
}

func TestRepositoryPathsAndNames(t *testing.T) {
	cfg := &Config{DataDir: t.TempDir(), MaxConcurrentTasks: 1, DefaultAgent: "agy"}
	for _, pair := range [][2]string{{"a-b/c", "a/b-c"}, {"a_b/c", "a/b_c"}} {
		if cfg.WorktreeDir(pair[0], 1) == cfg.WorktreeDir(pair[1], 1) {
			t.Fatalf("worktree path collision for %v", pair)
		}
	}
	for _, name := range []string{"../repo", "owner/.", "owner/a/b", "owner/a\\b", " owner/repo", "owner/re po", "owner/foo\x00bar"} {
		cfg.Repos = []RepoConfig{{Name: name}}
		if err := cfg.validate(); err == nil {
			t.Errorf("accepted malformed repo name %q", name)
		}
		rel, err := filepath.Rel(cfg.DataDir, cfg.WorktreeDir(name, 1))
		if err != nil || strings.HasPrefix(rel, "..") {
			t.Errorf("invalid name escaped data directory: %q", name)
		}
	}
}

func TestMatrixRequiresNonEmptyAllowedUsers(t *testing.T) {
	cfg := &Config{MaxConcurrentTasks: 1, DefaultAgent: "agy", Matrix: MatrixConfig{
		Enabled: true, HomeserverURL: "https://matrix.example", RoomID: "!ops:example", AccessToken: "token",
		AllowedUsers: []string{" ", "\t"},
	}}
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "matrix.allowed_users") {
		t.Fatalf("empty allowlist validation = %v", err)
	}
	cfg.Matrix.AllowedUsers = append(cfg.Matrix.AllowedUsers, " @admin:example ")
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
}
