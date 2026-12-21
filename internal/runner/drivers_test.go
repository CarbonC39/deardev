package runner

import (
	"context"
	"slices"
	"strings"
	"testing"
)

func TestDriverRegistration(t *testing.T) {
	names := DriverNames()
	if !slices.IsSorted(names) || DefaultDriverName() != "agy" {
		t.Fatalf("unexpected driver names or default: %v, %q", names, DefaultDriverName())
	}
	for _, name := range []string{"agy", "codex", "opencode", "pi"} {
		spec, ok := LookupDriver(" " + strings.ToUpper(name) + " ")
		if !ok || spec.Name != name || spec.DefaultBin == "" {
			t.Fatalf("missing or incomplete driver %q: %+v", name, spec)
		}
	}
	for _, name := range []string{" ", " AGY "} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Errorf("RegisterDriver(%q) did not panic", name)
				}
			}()
			RegisterDriver(DriverSpec{Name: name})
		})
	}
}

func TestBuildDriverRegistry(t *testing.T) {
	registry, err := BuildRegistry(map[string]map[string]any{
		"agy":      {"bin": "/custom/agy", "extra_args": []any{"--test"}},
		"codex":    {"approve_for_me": false},
		"opencode": {"auto": false, "standalone": false},
		"pi":       {"provider": "test-provider", "model": "test-model", "thinking": "low", "extra_args": []any{"--no-session"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(registry.Names(), DriverNames()) {
		t.Fatalf("unexpected runtime drivers: %v", registry.Names())
	}
	agy, _ := registry.Get("agy")
	if opts := agy.(*AgyRunner).opts; opts.Bin != "/custom/agy" || opts.Mode != "auto" || !slices.Equal(opts.ExtraArgs, []string{"--test"}) {
		t.Fatalf("unexpected agy options: %+v", opts)
	}
	pi, err := registry.Get("pi")
	if err != nil {
		t.Fatal(err)
	}
	if opts := pi.(*PiRunner).opts; opts.Bin != "pi" || opts.Provider != "test-provider" ||
		opts.Model != "test-model" || opts.Thinking != "low" || !slices.Equal(opts.ExtraArgs, []string{"--no-session"}) {
		t.Fatalf("unexpected pi options: %+v", opts)
	}
	codex, _ := registry.Get("codex")
	opencode, _ := registry.Get("opencode")
	if codex.(*CodexRunner).opts.ApproveForMe || opencode.(*OpencodeRunner).opts.Auto || opencode.(*OpencodeRunner).opts.Standalone {
		t.Fatal("explicit false options were replaced by defaults")
	}
}

func TestBuildDriverRegistryRejectsInvalidConfig(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config map[string]map[string]any
		want   string
	}{
		{"unknown driver", map[string]map[string]any{"missing": {}}, `unknown runner driver "missing"`},
		{"unknown key", map[string]map[string]any{"agy": {"approve_for_me": true}}, "unknown runner option runners.agy.approve_for_me"},
		{"wrong type", map[string]map[string]any{"codex": {"approve_for_me": "true"}}, "expected bool, got string"},
		{"wrong array element", map[string]map[string]any{"opencode": {"extra_args": []any{true}}}, "runners.opencode.extra_args[0]: expected string"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := BuildRegistry(tc.config); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("BuildRegistry error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestBlankConfiguredRunnerBinaryRejected(t *testing.T) {
	for _, key := range []string{"bin", "mode"} {
		if _, err := ResolveOptions(map[string]map[string]any{"agy": {key: " \t"}}); err == nil || !strings.Contains(err.Error(), "runners.agy."+key+" must not be blank") {
			t.Errorf("ResolveOptions with blank %s = %v", key, err)
		}
	}
}

func TestDriverRegistrationRejectsIncompleteSpec(t *testing.T) {
	for _, tc := range []struct {
		want   string
		change func(*DriverSpec)
	}{
		{"blank default bin", func(s *DriverSpec) { s.DefaultBin = " " }},
		{"no DefaultOptions", func(s *DriverSpec) { s.DefaultOptions = nil }},
		{"no Build", func(s *DriverSpec) { s.Build = nil }},
		{"nil default options map", func(s *DriverSpec) { s.DefaultOptions = func() map[string]any { return nil } }},
	} {
		t.Run(tc.want, func(t *testing.T) {
			spec, _ := LookupDriver("agy")
			spec.Name = "incomplete"
			tc.change(&spec)
			defer func() {
				if msg, ok := recover().(string); !ok || !strings.Contains(msg, tc.want) {
					t.Errorf("RegisterDriver panic = %q, want %q", msg, tc.want)
				}
			}()
			RegisterDriver(spec)
		})
	}
}
func TestDriverRegistryPropagatesTaskEnvironment(t *testing.T) {
	t.Setenv("EDITOR", "interactive-editor")
	t.Setenv("VISUAL", "interactive-editor")
	t.Setenv("GIT_TERMINAL_PROMPT", "1")
	dir := t.TempDir()
	bin := writeFakeScript(t, dir, "runner", `
test "$EDITOR" = false
test "$VISUAL" = false
test "$GIT_TERMINAL_PROMPT" = 0
test "$DEARDEV_TASK_TOKEN" = test-token
`)
	registry, err := BuildRegistry(map[string]map[string]any{
		"agy": {"bin": bin}, "codex": {"bin": bin}, "opencode": {"bin": bin}, "pi": {"bin": bin},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"agy", "codex", "opencode", "pi"} {
		t.Run(name, func(t *testing.T) {
			driver, err := registry.Get(name)
			if err != nil {
				t.Fatal(err)
			}
			proc, err := driver.Start(context.Background(), RunRequest{
				WorktreePath: dir, Prompt: "test", ExtraEnv: []string{"DEARDEV_TASK_TOKEN=test-token"},
			})
			if err != nil {
				t.Fatal(err)
			}
			if result, err := proc.Wait(); err != nil || result.ExitCode != 0 {
				t.Fatalf("runner result = %+v, %v", result, err)
			}
		})
	}
}
