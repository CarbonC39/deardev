package skill

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"craft.lomia.uk/CarbonC/deardev/skills"
)

const embedRoot = "deardev"

// InstallTarget identifies a standard directory where the deardev skill lives.
type InstallTarget struct {
	Name string // e.g. "agents", "codex", "agy", "opencode", "pi"
	Dir  string // full path to .../skills/deardev
}

type embeddedFile struct {
	relPath string // slash-separated path relative to skills/deardev/
	data    []byte
}

func loadEmbeddedFiles() ([]embeddedFile, error) {
	var files []embeddedFile
	err := fs.WalkDir(skills.FS, embedRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		rel := strings.TrimPrefix(path, embedRoot+"/")
		if rel == path || rel == "" {
			return fmt.Errorf("unexpected embedded file path %q", path)
		}
		data, err := fs.ReadFile(skills.FS, path)
		if err != nil {
			return fmt.Errorf("read embedded file %s: %w", path, err)
		}
		files = append(files, embeddedFile{
			relPath: rel,
			data:    data,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no embedded skill files found under %s", embedRoot)
	}
	return files, nil
}

// SkillMarkdown returns the embedded deardev SKILL.md content.
func SkillMarkdown() string {
	data, err := fs.ReadFile(skills.FS, embedRoot+"/SKILL.md")
	if err != nil {
		panic(fmt.Sprintf("read embedded %s/SKILL.md: %v", embedRoot, err))
	}
	return string(data)
}

// DefaultInstallTargets returns the standard cross-agent install locations under homeDir.
func DefaultInstallTargets(homeDir string) []InstallTarget {
	return []InstallTarget{
		{Name: "agents", Dir: filepath.Join(homeDir, ".agents", "skills", "deardev")},
		{Name: "codex", Dir: filepath.Join(homeDir, ".codex", "skills", "deardev")},
		{Name: "agy", Dir: filepath.Join(homeDir, ".gemini", "config", "skills", "deardev")},
		{Name: "opencode", Dir: filepath.Join(homeDir, ".config", "opencode", "skills", "deardev")},
		{Name: "pi", Dir: filepath.Join(homeDir, ".pi", "agent", "skills", "deardev")},
	}
}

// InstallTo writes all embedded skill files cleanly into each target directory,
// verifies written content integrity, and returns the installed target directories.
func InstallTo(dirs []string) ([]string, error) {
	files, err := loadEmbeddedFiles()
	if err != nil {
		return nil, err
	}

	var installed []string
	seen := make(map[string]struct{}, len(dirs))
	for _, rawDir := range dirs {
		trimmed := strings.TrimSpace(rawDir)
		if trimmed == "" {
			return nil, fmt.Errorf("install target directory cannot be empty")
		}
		dir := filepath.Clean(trimmed)
		if _, dup := seen[dir]; dup {
			continue
		}
		seen[dir] = struct{}{}

		if err := installFiles(dir, files); err != nil {
			return nil, err
		}
		installed = append(installed, dir)
	}
	return installed, nil
}

func installFiles(targetDir string, files []embeddedFile) error {
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return fmt.Errorf("create skill directory %s: %w", targetDir, err)
	}

	for _, f := range files {
		dstPath := filepath.Join(targetDir, filepath.FromSlash(f.relPath))
		parentDir := filepath.Dir(dstPath)
		if err := os.MkdirAll(parentDir, 0o755); err != nil {
			return fmt.Errorf("create skill subdirectory %s: %w", parentDir, err)
		}

		if err := writeFileAtomic(dstPath, f.data, 0o644); err != nil {
			return fmt.Errorf("write skill file %s: %w", dstPath, err)
		}

		got, err := os.ReadFile(dstPath)
		if err != nil {
			return fmt.Errorf("verify skill file %s: %w", dstPath, err)
		}
		if !bytes.Equal(got, f.data) {
			return fmt.Errorf("integrity check failed for %s: content mismatch", dstPath)
		}
	}
	return nil
}

func writeFileAtomic(dstPath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(dstPath)
	tmp, err := os.CreateTemp(dir, ".deardev-skill-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// InstallDefault installs the embedded skill into all standard agent locations under homeDir.
func InstallDefault(homeDir string) ([]string, error) {
	if strings.TrimSpace(homeDir) == "" {
		return nil, fmt.Errorf("home directory cannot be empty")
	}
	targets := DefaultInstallTargets(homeDir)
	dirs := make([]string, len(targets))
	for i, t := range targets {
		dirs[i] = t.Dir
	}
	return InstallTo(dirs)
}

// CheckInstalled checks each standard install location under homeDir and classifies
// it as installed (all embedded files present and matching) or missing (missing or outdated).
func CheckInstalled(homeDir string) (installed []InstallTarget, missing []InstallTarget) {
	targets := DefaultInstallTargets(homeDir)
	if strings.TrimSpace(homeDir) == "" {
		return nil, targets
	}
	files, err := loadEmbeddedFiles()
	if err != nil {
		return nil, targets
	}

	for _, t := range targets {
		if isTargetCurrent(t.Dir, files) {
			installed = append(installed, t)
		} else {
			missing = append(missing, t)
		}
	}
	return installed, missing
}

func isTargetCurrent(dir string, files []embeddedFile) bool {
	for _, f := range files {
		dstPath := filepath.Join(dir, filepath.FromSlash(f.relPath))
		got, err := os.ReadFile(dstPath)
		if err != nil || !slices.Equal(got, f.data) {
			return false
		}
	}
	return true
}
