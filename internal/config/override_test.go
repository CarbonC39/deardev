package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestCloneConfig(t *testing.T) {
	base := &Config{
		defined: map[string]bool{"default_agent": true},
		Forgejo: ForgejoConfig{AllowedAuthors: []string{"a"}, IgnoreSections: []string{"b"}, LabelTemplates: map[string]string{"c": "d"}, RemoveTriggerLabel: new(true)},
		Matrix:  MatrixConfig{AllowedUsers: []string{"e"}},
		Runners: RunnersConfig{
			"agy":      {"extra_args": []string{"f"}},
			"codex":    {"extra_args": []string{"g"}, "approve_for_me": true},
			"opencode": {"extra_args": []string{"h"}, "auto": true, "standalone": true},
		},
		Prompts: PromptsConfig{Presets: map[string]string{"i": "j"}},
		Power:   PowerConfig{Enabled: new(true), CheckSSH: new(true), CheckDesktopIdle: new(true), NotifyDesktop: new(true), WatchProcesses: []string{"k"}},
		Repos:   []RepoConfig{{Name: "owner/repo", AutoCreatePR: new(true)}},
	}
	original, _ := json.Marshal(base)
	clone := base.Clone()
	if !reflect.DeepEqual(base, clone) {
		t.Fatal("clone differs from baseline")
	}
	delete(clone.defined, "default_agent")
	clone.Forgejo.AllowedAuthors[0] = ""
	clone.Forgejo.IgnoreSections[0] = ""
	delete(clone.Forgejo.LabelTemplates, "c")
	*clone.Forgejo.RemoveTriggerLabel = false
	clone.Matrix.AllowedUsers[0] = ""
	clone.Runners["agy"]["extra_args"].([]string)[0] = ""
	clone.Runners["codex"]["extra_args"].([]string)[0] = ""
	clone.Runners["codex"]["approve_for_me"] = false
	clone.Runners["opencode"]["extra_args"].([]string)[0] = ""
	clone.Runners["opencode"]["auto"] = false
	clone.Runners["opencode"]["standalone"] = false
	delete(clone.Prompts.Presets, "i")
	*clone.Power.Enabled = false
	*clone.Power.CheckSSH = false
	*clone.Power.CheckDesktopIdle = false
	*clone.Power.NotifyDesktop = false
	clone.Power.WatchProcesses[0] = ""
	clone.Repos[0].Name = ""
	*clone.Repos[0].AutoCreatePR = false
	if after, _ := json.Marshal(base); string(after) != string(original) || !base.defined["default_agent"] {
		t.Fatal("mutating clone changed baseline")
	}
}

func TestNormalizeOverrideValue(t *testing.T) {
	for _, tc := range []struct{ key, raw, want string }{
		{"default_agent", " CODEX ", "codex"},
		{"max_concurrent_tasks", "02", "2"},
		{"power.check_ssh", "0", "false"},
		{"forgejo.poll_interval", "1000ms", "1s"},
		{"power.grace_period", "0", "0s"},
		{"power.watch_processes", "nvim, rclone", `["nvim","rclone"]`},
		{"forgejo.ignore_sections", `["Long title", "A,B"]`, `["Long title","A,B"]`},
		{"forgejo.ignore_sections", "", "[]"},
		{"prompts.presets.review.v2", "Review this issue", "Review this issue"},
		{"forgejo.label_templates.review ready", "review.v2", "review.v2"},
	} {
		got, err := NormalizeOverrideValue(tc.key, tc.raw)
		if err != nil || got != tc.want {
			t.Errorf("%s = %q, %v, want %q", tc.key, got, err, tc.want)
		}
	}
	for _, tc := range []struct{ key, value string }{
		{"default_agent", "other"}, {"max_concurrent_tasks", "0"},
		{"power.enabled", "yes"}, {"power.idle_threshold", "-1s"},
		{"power.watch_processes", `[null]`}, {"forgejo.ignore_sections", `[1]`},
		{"prompts.presets.", ""}, {"prompts.presets.two words", ""}, {"prompts.presets.x ", ""},
		{"forgejo.label_templates.", ""}, {"docs.rclone_bin", "sh"}, {"runners.codex.extra_args", "x"},
		{"forgejo.token", "secret"}, {"matrix.enabled", "true"}, {"power.poweroff_cmd", "sh"},
		{"socket_path", "/tmp/x"}, {"data_dir", "/tmp/x"},
	} {
		if _, err := NormalizeOverrideValue(tc.key, tc.value); err == nil {
			t.Errorf("accepted invalid override %s=%q", tc.key, tc.value)
		}
	}
}

func TestApplyOverridesAndSources(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte(`
default_agent = "agy"
[forgejo]
trigger_label = ""
token = "secret"
[prompts.presets]
"review.v2" = "TOML template"
[[repos]]
name = "Owner/First"
alias = "original"
[[repos]]
name = "Owner/Hidden"
[[repos]]
name = "Owner/Kept"
`), 0600); err != nil {
		t.Fatal(err)
	}
	base, err := LoadBase(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg, meta, err := ApplyOverrides(base, map[string]string{
		"default_agent": "opencode", "prompts.presets.review.v2": "DB template", "power.watch_processes": "[]",
		"forgejo.label_templates.needs review": "review.v2",
	}, []RepoOverrideInput{
		{NameKey: "owner/first", Name: "OWNER/First", Payload: `{"Alias":"replacement","LocalPath":"."}`},
		{NameKey: "owner/hidden", Name: "owner/hidden", Deleted: true},
		{NameKey: "owner/new", Name: "owner/new", Payload: `{"LocalPath":"."}`},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := meta.KeySources; got["default_agent"] != "db" || got["forgejo.trigger_label"] != "toml" ||
		got["runners.agy.model"] != "default" || got["prompts.presets.review.v2"] != "db" {
		t.Fatalf("incorrect sources: %v", got)
	}
	if len(cfg.Repos) != 3 || cfg.Repos[0].Alias != "replacement" || cfg.Repos[2].DefaultBase != "main" ||
		!filepath.IsAbs(cfg.Repos[2].LocalPath) || !BoolVal(cfg.Repos[2].AutoCreatePR, false) {
		t.Fatalf("incorrect merged repositories: %+v", cfg.Repos)
	}
	if want := map[string]string{"owner/first": "db-override", "owner/new": "db", "owner/kept": "toml"}; !reflect.DeepEqual(want, meta.RepoSources) {
		t.Fatalf("repo sources = %v", meta.RepoSources)
	}
	if rendered, err := cfg.ResolvePromptTemplate("review.v2", "", ""); err != nil || rendered != "DB template" {
		t.Fatalf("preset = %q, %v", rendered, err)
	}
	if e := EffectiveEntries(cfg, meta, true); len(e) != 4 {
		t.Fatalf("override entries = %v", e)
	}
	if _, _, err := GetEffectiveValue(cfg, "forgejo.token"); err == nil {
		t.Fatal("read TOML secret from effective configuration")
	}
	reset, resetMeta, err := ApplyOverrides(base, nil, nil)
	if err != nil || reset.Repos[0].Alias != "original" || reset.Repos[1].Name != "Owner/Hidden" ||
		reset.Prompts.Presets["review.v2"] != "TOML template" || resetMeta.KeySources["prompts.presets.review.v2"] != "toml" {
		t.Fatalf("baseline was not restored: %+v, %v", reset, err)
	}
	if _, _, err := ApplyOverrides(base, map[string]string{"forgejo.token": "other"}, nil); err == nil {
		t.Fatal("applied TOML-only key from DB")
	}
}

func TestMergeDefaultsAndWorkspaceRoot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte("workspace_root = \"~/work\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	base, err := LoadBase(path)
	if err != nil {
		t.Fatal(err)
	}
	if !filepath.IsAbs(base.WorkspaceRoot) || base.Clone().WorkspaceRoot != base.WorkspaceRoot ||
		base.Forgejo.AutoSyncMerged == nil || !*base.Forgejo.AutoSyncMerged ||
		base.Forgejo.AutoCleanupMerged == nil || !*base.Forgejo.AutoCleanupMerged {
		t.Fatalf("unexpected defaults: %+v", base.Forgejo)
	}
	effective, _, err := ApplyOverrides(base, map[string]string{"forgejo.auto_sync_merged": "false", "forgejo.auto_cleanup_merged": "false"}, nil)
	if err != nil || *effective.Forgejo.AutoSyncMerged || *effective.Forgejo.AutoCleanupMerged || !*base.Forgejo.AutoSyncMerged {
		t.Fatalf("unexpected dynamic config: %+v, %v", effective, err)
	}
}
