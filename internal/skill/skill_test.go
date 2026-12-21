package skill

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"craft.lomia.uk/CarbonC/deardev/skills"
)

func TestSkillMarkdownHasValidFrontmatterAndReferences(t *testing.T) {
	md := SkillMarkdown()
	if !strings.HasPrefix(md, "---\n") {
		t.Fatalf("SKILL.md must start with YAML frontmatter, got:\n%q", md[:min(len(md), 80)])
	}
	parts := strings.SplitN(md, "\n---\n", 2)
	if len(parts) != 2 {
		t.Fatalf("SKILL.md frontmatter is not terminated cleanly")
	}
	frontmatter := parts[0]
	if !strings.Contains(frontmatter, "name: deardev") {
		t.Fatalf("frontmatter missing name: deardev:\n%s", frontmatter)
	}
	if !strings.Contains(frontmatter, "description:") {
		t.Fatalf("frontmatter missing description:\n%s", frontmatter)
	}
	if !strings.Contains(parts[1], "./references/cli-reference.md") {
		t.Fatalf("SKILL.md should link to ./references/cli-reference.md")
	}

	// Confirm the embedded FS contains SKILL.md and references/cli-reference.md, and no dotfiles.
	var found []string
	err := fs.WalkDir(skills.FS, "deardev", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.HasPrefix(d.Name(), ".") {
			t.Errorf("unexpected hidden file embedded: %s", path)
		}
		if !d.IsDir() {
			found = append(found, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir embedded FS: %v", err)
	}
	for _, want := range []string{"deardev/SKILL.md", "deardev/references/cli-reference.md"} {
		if !slices.Contains(found, want) {
			t.Errorf("embedded FS missing %s (got %v)", want, found)
		}
	}
}

func TestDefaultInstallTargets(t *testing.T) {
	home := filepath.Join("/tmp", "fake-home")
	targets := DefaultInstallTargets(home)
	want := []InstallTarget{
		{Name: "agents", Dir: filepath.Join(home, ".agents", "skills", "deardev")},
		{Name: "codex", Dir: filepath.Join(home, ".codex", "skills", "deardev")},
		{Name: "agy", Dir: filepath.Join(home, ".gemini", "config", "skills", "deardev")},
		{Name: "opencode", Dir: filepath.Join(home, ".config", "opencode", "skills", "deardev")},
		{Name: "pi", Dir: filepath.Join(home, ".pi", "agent", "skills", "deardev")},
	}
	if !slices.Equal(targets, want) {
		t.Fatalf("DefaultInstallTargets mismatch:\n got: %+v\nwant: %+v", targets, want)
	}
}

func TestInstallDefaultAndCheckInstalled(t *testing.T) {
	home := t.TempDir()

	// Initially all targets are missing.
	installed, missing := CheckInstalled(home)
	if len(installed) != 0 {
		t.Fatalf("expected 0 installed initially, got %v", installed)
	}
	if len(missing) != 5 {
		t.Fatalf("expected 5 missing initially, got %v", missing)
	}

	// Install into all defaults.
	dirs, err := InstallDefault(home)
	if err != nil {
		t.Fatalf("InstallDefault: %v", err)
	}
	if len(dirs) != 5 {
		t.Fatalf("expected 5 installed dirs, got %v", dirs)
	}

	// Verify file contents and permissions.
	for _, target := range DefaultInstallTargets(home) {
		for _, rel := range []string{"SKILL.md", "references/cli-reference.md"} {
			p := filepath.Join(target.Dir, filepath.FromSlash(rel))
			info, err := os.Stat(p)
			if err != nil {
				t.Fatalf("stat %s: %v", p, err)
			}
			if perm := info.Mode().Perm(); perm != 0o644 {
				t.Errorf("%s permissions = %o, want 644", p, perm)
			}
			got, err := os.ReadFile(p)
			if err != nil {
				t.Fatalf("read %s: %v", p, err)
			}
			want, err := fs.ReadFile(skills.FS, "deardev/"+rel)
			if err != nil {
				t.Fatalf("read embedded %s: %v", rel, err)
			}
			if !slices.Equal(got, want) {
				t.Errorf("%s content mismatch", p)
			}
		}
	}

	// After install, all targets are reported installed.
	installed, missing = CheckInstalled(home)
	if len(installed) != 5 || len(missing) != 0 {
		t.Fatalf("after install: installed=%v missing=%v", installed, missing)
	}

	// Tamper with one SKILL.md and remove one reference file to verify outdated detection.
	targets := DefaultInstallTargets(home)
	if err := os.WriteFile(filepath.Join(targets[0].Dir, "SKILL.md"), []byte("outdated"), 0o644); err != nil {
		t.Fatalf("tamper SKILL.md: %v", err)
	}
	if err := os.Remove(filepath.Join(targets[1].Dir, "references", "cli-reference.md")); err != nil {
		t.Fatalf("remove cli-reference.md: %v", err)
	}

	installed, missing = CheckInstalled(home)
	if len(installed) != 3 || len(missing) != 2 {
		t.Fatalf("after tamper: installed=%v missing=%v", installed, missing)
	}
	if missing[0].Name != "agents" || missing[1].Name != "codex" {
		t.Fatalf("unexpected missing targets: %+v", missing)
	}
	if installed[0].Name != "agy" || installed[1].Name != "opencode" || installed[2].Name != "pi" {
		t.Fatalf("unexpected installed targets: %+v", installed)
	}

	// Re-installing restores outdated targets cleanly.
	if _, err := InstallDefault(home); err != nil {
		t.Fatalf("re-install: %v", err)
	}
	installed, missing = CheckInstalled(home)
	if len(installed) != 5 || len(missing) != 0 {
		t.Fatalf("after re-install: installed=%v missing=%v", installed, missing)
	}
}

func TestInstallToEdgeCases(t *testing.T) {
	if _, err := InstallTo([]string{""}); err == nil {
		t.Fatal("expected error for empty target dir")
	}
	if _, err := InstallDefault(""); err == nil {
		t.Fatal("expected error for empty home dir")
	}
	installed, missing := CheckInstalled("")
	if len(installed) != 0 || len(missing) != 5 {
		t.Fatalf("CheckInstalled empty home: installed=%v missing=%v", installed, missing)
	}

	// Deduplicates repeated directories cleanly.
	dir := filepath.Join(t.TempDir(), "custom", "deardev")
	got, err := InstallTo([]string{dir, dir + "/"})
	if err != nil {
		t.Fatalf("InstallTo dedup: %v", err)
	}
	if len(got) != 1 || got[0] != dir {
		t.Fatalf("InstallTo dedup got %v, want [%s]", got, dir)
	}
	// Ensure no temp files were left behind.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".deardev-skill-") {
			t.Errorf("leftover temp file: %s", e.Name())
		}
	}
}
