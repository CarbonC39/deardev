package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// DefaultConfigPath searches the user configuration directory, then the system directories.
func DefaultConfigPath() string {
	base := os.Getenv("XDG_CONFIG_HOME")
	if !filepath.IsAbs(base) {
		if home, err := userHomeDir(); err == nil {
			base = filepath.Join(home, ".config")
		} else {
			base = "~/.config"
		}
	}
	primary := filepath.Join(base, "deardev", "config.toml")
	if filepath.IsAbs(primary) {
		if _, err := os.Stat(primary); !os.IsNotExist(err) {
			return primary
		}
	}

	dirs := os.Getenv("XDG_CONFIG_DIRS")
	if dirs == "" {
		dirs = "/etc/xdg"
	}
	for _, dir := range filepath.SplitList(dirs) {
		if !filepath.IsAbs(dir) {
			continue
		}
		path := filepath.Join(dir, "deardev", "config.toml")
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			// Let the caller's read surface any filesystem error.
			return path
		}
	}
	return primary
}

// DefaultDataDir returns the application directory under the user data directory.
func DefaultDataDir() string {
	base := os.Getenv("XDG_DATA_HOME")
	if !filepath.IsAbs(base) {
		if home, err := userHomeDir(); err == nil {
			base = filepath.Join(home, ".local", "share")
		} else {
			base = "~/.local/share"
		}
	}
	return filepath.Join(base, "deardev")
}

// DefaultSocketPath returns the per-user daemon socket path.
func DefaultSocketPath() string {
	if dir := os.Getenv("XDG_RUNTIME_DIR"); filepath.IsAbs(dir) {
		return filepath.Join(dir, "deardev.sock")
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("deardev-%d.sock", os.Getuid()))
}

// ExpandAbsPath expands a leading home directory shortcut and resolves an absolute path.
func ExpandAbsPath(p string) string {
	abs, err := ExpandAbsPathStrict(p)
	if err != nil {
		return strings.TrimSpace(p)
	}
	return abs
}

// ExpandAbsPathStrict resolves an absolute path and reports expansion failures.
func ExpandAbsPathStrict(p string) (string, error) {
	p = strings.TrimSpace(p)
	if p == "" {
		return "", nil
	}
	expanded, err := expandHomeStrict(p)
	if err != nil {
		return "", err
	}
	return filepath.Abs(expanded)
}

// ResolveConfigPathStrict selects and resolves the config path.
func ResolveConfigPathStrict(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		path = DefaultConfigPath()
	}
	return ExpandAbsPathStrict(path)
}

// ResolveConfigPath resolves the supplied config path or selects the default.
func ResolveConfigPath(path string) string {
	if strings.TrimSpace(path) == "" {
		path = DefaultConfigPath()
	}
	return ExpandAbsPath(path)
}

func userHomeDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(home) {
		return "", fmt.Errorf("home directory %q is not absolute", home)
	}
	return home, nil
}

func expandHomeStrict(p string) (string, error) {
	if p != "~" && !strings.HasPrefix(p, "~/") && !strings.HasPrefix(p, "~\\") {
		return p, nil
	}
	home, err := userHomeDir()
	if err != nil {
		return "", fmt.Errorf("expand home directory in %q: %w", p, err)
	}
	if p == "~" {
		return home, nil
	}
	return filepath.Join(home, p[2:]), nil
}
