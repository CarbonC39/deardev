package adapters

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	embedded "craft.lomia.uk/CarbonC/deardev/adapters"
)

const agyHookKey = "deardev-mx"

// Target describes a standalone Matrix adapter installation target for an agent.
type Target struct {
	Name string // "pi", "opencode", "agy"
	Kind string // "file" or "hooks"
	Path string
}

type agyHookHandler struct {
	Type    string `json:"type"`
	Command string `json:"command"`
	Timeout int    `json:"timeout"`
}

type agyHookEntry struct {
	PreInvocation  []agyHookHandler `json:"PreInvocation"`
	PostInvocation []agyHookHandler `json:"PostInvocation"`
}

func canonicalAgyHookEntry() agyHookEntry {
	h := agyHookHandler{
		Type:    "command",
		Command: "deardev mx hook agy",
		Timeout: 5,
	}
	return agyHookEntry{
		PreInvocation:  []agyHookHandler{h},
		PostInvocation: []agyHookHandler{h},
	}
}

// DefaultTargets returns the adapter installation locations under homeDir.
// Codex uses native `codex queue` and does not require an installed adapter.
func DefaultTargets(homeDir string) []Target {
	return []Target{
		{Name: "pi", Kind: "file", Path: filepath.Join(homeDir, ".pi", "agent", "extensions", "deardev-mx.ts")},
		{Name: "opencode", Kind: "file", Path: filepath.Join(homeDir, ".config", "opencode", "plugins", "deardev-mx.ts")},
		{Name: "agy", Kind: "hooks", Path: filepath.Join(homeDir, ".gemini", "config", "hooks.json")},
	}
}

func embeddedSource(name string) ([]byte, error) {
	switch name {
	case "pi":
		return fs.ReadFile(embedded.FS, "pi/deardev-mx.ts")
	case "opencode":
		return fs.ReadFile(embedded.FS, "opencode/deardev-mx.ts")
	default:
		return nil, fmt.Errorf("unknown file adapter %q", name)
	}
}

// Install installs standalone Matrix adapters into homeDir for the selected
// agents (or all supported adapter targets when agents is empty).
func Install(homeDir string, agents []string) ([]Target, error) {
	if strings.TrimSpace(homeDir) == "" {
		return nil, errors.New("home directory cannot be empty")
	}
	all := DefaultTargets(homeDir)
	selected, err := filterTargets(all, agents)
	if err != nil {
		return nil, err
	}
	var installed []Target
	for _, target := range selected {
		switch target.Kind {
		case "file":
			data, err := embeddedSource(target.Name)
			if err != nil {
				return nil, err
			}
			if err := installFile(target.Path, data); err != nil {
				return nil, err
			}
		case "hooks":
			if err := installAgyHooks(target.Path); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("unsupported adapter kind %q", target.Kind)
		}
		installed = append(installed, target)
	}
	return installed, nil
}

// CheckInstalled inspects all default adapter locations under homeDir.
func CheckInstalled(homeDir string) (installed []Target, missing []Target) {
	targets := DefaultTargets(homeDir)
	if strings.TrimSpace(homeDir) == "" {
		return nil, targets
	}
	for _, target := range targets {
		if isTargetCurrent(target) {
			installed = append(installed, target)
		} else {
			missing = append(missing, target)
		}
	}
	return installed, missing
}

func filterTargets(all []Target, agents []string) ([]Target, error) {
	if len(agents) == 0 {
		return all, nil
	}
	byName := make(map[string]Target, len(all))
	for _, t := range all {
		byName[t.Name] = t
	}
	seen := make(map[string]struct{}, len(agents))
	var out []Target
	for _, raw := range agents {
		name := strings.ToLower(strings.TrimSpace(raw))
		if name == "codex" {
			return nil, errors.New("codex uses native `codex queue` and does not need an installed adapter")
		}
		target, ok := byName[name]
		if !ok {
			return nil, fmt.Errorf("unknown adapter agent %q (expected pi, opencode, or agy)", raw)
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, target)
	}
	return out, nil
}

func isTargetCurrent(target Target) bool {
	switch target.Kind {
	case "file":
		want, err := embeddedSource(target.Name)
		if err != nil {
			return false
		}
		got, err := os.ReadFile(target.Path)
		return err == nil && slices.Equal(got, want)
	case "hooks":
		return isAgyHooksCurrent(target.Path)
	default:
		return false
	}
}

func installFile(dstPath string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return fmt.Errorf("create adapter directory for %s: %w", dstPath, err)
	}
	if err := writeFileAtomic(dstPath, data, 0o644); err != nil {
		return fmt.Errorf("write adapter %s: %w", dstPath, err)
	}
	got, err := os.ReadFile(dstPath)
	if err != nil {
		return fmt.Errorf("verify adapter %s: %w", dstPath, err)
	}
	if !bytes.Equal(got, data) {
		return fmt.Errorf("integrity check failed for %s: content mismatch", dstPath)
	}
	return nil
}

func installAgyHooks(hooksPath string) error {
	if err := os.MkdirAll(filepath.Dir(hooksPath), 0o700); err != nil {
		return fmt.Errorf("create agy config directory: %w", err)
	}
	perm := os.FileMode(0o600)
	if info, err := os.Stat(hooksPath); err == nil {
		perm = info.Mode().Perm()
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat %s: %w", hooksPath, err)
	}
	existing := make(map[string]json.RawMessage)
	if raw, err := os.ReadFile(hooksPath); err == nil {
		if trimmed := bytes.TrimSpace(raw); len(trimmed) > 0 {
			if err := json.Unmarshal(trimmed, &existing); err != nil {
				return fmt.Errorf("parse existing %s: %w", hooksPath, err)
			}
			if existing == nil {
				return fmt.Errorf("parse existing %s: top-level JSON value must be an object", hooksPath)
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read %s: %w", hooksPath, err)
	}

	entryBytes, err := json.Marshal(canonicalAgyHookEntry())
	if err != nil {
		return err
	}
	existing[agyHookKey] = json.RawMessage(entryBytes)

	out, err := json.MarshalIndent(existing, "", "  ")
	if err != nil {
		return err
	}
	out = append(out, '\n')
	if err := writeFileAtomic(hooksPath, out, perm); err != nil {
		return fmt.Errorf("write %s: %w", hooksPath, err)
	}
	if !isAgyHooksCurrent(hooksPath) {
		return fmt.Errorf("verify %s: deardev-mx hook entry mismatch", hooksPath)
	}
	return nil
}

func isAgyHooksCurrent(hooksPath string) bool {
	raw, err := os.ReadFile(hooksPath)
	if err != nil {
		return false
	}
	var root map[string]json.RawMessage
	if err := json.Unmarshal(raw, &root); err != nil {
		return false
	}
	entryRaw, ok := root[agyHookKey]
	if !ok {
		return false
	}
	var entry agyHookEntry
	if err := json.Unmarshal(entryRaw, &entry); err != nil {
		return false
	}
	return reflect.DeepEqual(entry, canonicalAgyHookEntry())
}

func writeFileAtomic(dstPath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(dstPath)
	tmp, err := os.CreateTemp(dir, ".deardev-adapter-*")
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
