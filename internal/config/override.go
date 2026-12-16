package config

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"craft.lomia.uk/CarbonC/deardev/internal/runner"
)

// Clone returns a configuration that shares no mutable fields with c.
func (c *Config) Clone() *Config {
	out := *c
	out.defined = maps.Clone(c.defined)
	out.Forgejo.HostAliases = slices.Clone(c.Forgejo.HostAliases)
	out.Forgejo.AllowedAuthors = slices.Clone(c.Forgejo.AllowedAuthors)
	out.Forgejo.IgnoreSections = slices.Clone(c.Forgejo.IgnoreSections)
	out.Forgejo.LabelTemplates = maps.Clone(c.Forgejo.LabelTemplates)
	out.Forgejo.AutoSyncMerged = cloneBool(c.Forgejo.AutoSyncMerged)
	out.Forgejo.AutoCleanupMerged = cloneBool(c.Forgejo.AutoCleanupMerged)
	if c.Docs.MaxFileBytes != nil {
		out.Docs.MaxFileBytes = new(*c.Docs.MaxFileBytes)
	}
	if c.Docs.MaxTotalBytes != nil {
		out.Docs.MaxTotalBytes = new(*c.Docs.MaxTotalBytes)
	}
	if c.Docs.MaxFiles != nil {
		out.Docs.MaxFiles = new(*c.Docs.MaxFiles)
	}
	out.Forgejo.RemoveTriggerLabel = cloneBool(c.Forgejo.RemoveTriggerLabel)
	out.Matrix.AllowedUsers = slices.Clone(c.Matrix.AllowedUsers)
	out.Runners = maps.Clone(c.Runners)
	for name, opts := range c.Runners {
		out.Runners[name] = maps.Clone(opts)
		for key, value := range opts {
			switch v := value.(type) {
			case []string:
				out.Runners[name][key] = slices.Clone(v)
			case []any:
				out.Runners[name][key] = slices.Clone(v)
			}
		}
	}
	out.Prompts.Presets = maps.Clone(c.Prompts.Presets)
	out.Power.Enabled = cloneBool(c.Power.Enabled)
	out.Power.CheckSSH = cloneBool(c.Power.CheckSSH)
	out.Power.CheckDesktopIdle = cloneBool(c.Power.CheckDesktopIdle)
	out.Power.NotifyDesktop = cloneBool(c.Power.NotifyDesktop)
	out.Power.WatchProcesses = slices.Clone(c.Power.WatchProcesses)
	out.Repos = slices.Clone(c.Repos)
	for i := range out.Repos {
		out.Repos[i].AutoCreatePR = cloneBool(c.Repos[i].AutoCreatePR)
	}
	return &out
}

func cloneBool(v *bool) *bool {
	if v == nil {
		return nil
	}
	return new(*v)
}

type KeySpec struct {
	Key         string
	Type        string
	Description string
}

type overrideSpec struct {
	KeySpec
	field func(*Config) any
}

var scalarOverrides = []overrideSpec{
	{KeySpec{"docs.max_file_bytes", "non-negative int64", "Docs max file bytes"}, func(c *Config) any { return &c.Docs.MaxFileBytes }},
	{KeySpec{"docs.max_total_bytes", "non-negative int64", "Docs max total bytes"}, func(c *Config) any { return &c.Docs.MaxTotalBytes }},
	{KeySpec{"docs.max_files", "non-negative int", "Docs max files"}, func(c *Config) any { return &c.Docs.MaxFiles }},
	{KeySpec{"docs.fetch_timeout", "duration", "Docs fetch timeout"}, func(c *Config) any { return &c.Docs.FetchTimeout }},
	{KeySpec{"docs.retention", "duration", "Docs retention"}, func(c *Config) any { return &c.Docs.Retention }},
	{KeySpec{"forgejo.host_aliases", "list", "Additional Forgejo hostnames or SSH aliases for remote detection"}, func(c *Config) any { return &c.Forgejo.HostAliases }},
	{KeySpec{"default_agent", "agent", "Default coding agent"}, func(c *Config) any { return &c.DefaultAgent }},
	{KeySpec{"max_concurrent_tasks", "int", "Maximum parallel tasks"}, func(c *Config) any { return &c.MaxConcurrentTasks }},
	{KeySpec{"prompts.initial", "string", "Initial prompt template"}, func(c *Config) any { return &c.Prompts.Initial }},
	{KeySpec{"prompts.rework", "string", "Rework prompt template"}, func(c *Config) any { return &c.Prompts.Rework }},
	{KeySpec{"prompts.supplement", "string", "Supplement prompt template"}, func(c *Config) any { return &c.Prompts.Supplement }},
	{KeySpec{"forgejo.auto_sync_merged", "bool", "Sync the local base after a pull request merges"}, func(c *Config) any { return &c.Forgejo.AutoSyncMerged }},
	{KeySpec{"forgejo.auto_cleanup_merged", "bool", "Remove clean worktrees after a pull request merges"}, func(c *Config) any { return &c.Forgejo.AutoCleanupMerged }},
	{KeySpec{"forgejo.poll_interval", "duration", "Forgejo polling interval"}, func(c *Config) any { return &c.Forgejo.PollInterval }},
	{KeySpec{"forgejo.trigger_label", "string", "Issue dispatch label"}, func(c *Config) any { return &c.Forgejo.TriggerLabel }},
	{KeySpec{"forgejo.remove_trigger_label", "bool", "Remove dispatch labels on success"}, func(c *Config) any { return &c.Forgejo.RemoveTriggerLabel }},
	{KeySpec{"forgejo.solution_reaction", "string", "Solution comment reaction"}, func(c *Config) any { return &c.Forgejo.SolutionReaction }},
	{KeySpec{"forgejo.ignore_sections", "list", "Issue sections to omit"}, func(c *Config) any { return &c.Forgejo.IgnoreSections }},
	{KeySpec{"docs.gdrive_remote", "string", "Google Drive remote"}, func(c *Config) any { return &c.Docs.GDriveRemote }},
	{KeySpec{"docs.export_format", "string", "Document export formats"}, func(c *Config) any { return &c.Docs.ExportFormat }},
	{KeySpec{"power.enabled", "bool", "Enable power management"}, func(c *Config) any { return &c.Power.Enabled }},
	{KeySpec{"power.grace_period", "duration", "Shutdown countdown duration"}, func(c *Config) any { return &c.Power.GracePeriod }},
	{KeySpec{"power.idle_threshold", "duration", "Desktop idle threshold"}, func(c *Config) any { return &c.Power.IdleThreshold }},
	{KeySpec{"power.check_ssh", "bool", "Check SSH sessions"}, func(c *Config) any { return &c.Power.CheckSSH }},
	{KeySpec{"power.check_desktop_idle", "bool", "Check desktop idle time"}, func(c *Config) any { return &c.Power.CheckDesktopIdle }},
	{KeySpec{"power.watch_processes", "list", "Process names to check"}, func(c *Config) any { return &c.Power.WatchProcesses }},
	{KeySpec{"power.allow_agent_shutdown", "bool", "Allow agents to request shutdown"}, func(c *Config) any { return &c.Power.AllowAgentShutdown }},
	{KeySpec{"power.notify_desktop", "bool", "Send desktop notifications"}, func(c *Config) any { return &c.Power.NotifyDesktop }},
}

func runnerOverrideSpecs() []overrideSpec {
	var specs []overrideSpec
	for _, name := range runner.DriverNames() {
		driver, _ := runner.LookupDriver(name)
		for _, field := range driver.OverrideFields {
			specs = append(specs, overrideSpec{KeySpec: KeySpec{
				"runners." + name + "." + field.Key, field.Type, field.Description,
			}})
		}
	}
	return specs
}

type mapOverrideSpec struct {
	prefix string
	spec   KeySpec
	field  func(*Config) *map[string]string
}

var mapOverrides = []mapOverrideSpec{
	{"prompts.presets.", KeySpec{"prompts.presets.<name>", "string", "Named prompt template"}, func(c *Config) *map[string]string { return &c.Prompts.Presets }},
	{"forgejo.label_templates.", KeySpec{"forgejo.label_templates.<label>", "string", "Template for a Forgejo dispatch label"}, func(c *Config) *map[string]string { return &c.Forgejo.LabelTemplates }},
}

func ListOverrideKeys() []KeySpec {
	out := make([]KeySpec, 0, len(scalarOverrides)+len(mapOverrides))
	for _, s := range scalarOverrides {
		out = append(out, s.KeySpec)
	}
	for _, s := range runnerOverrideSpecs() {
		out = append(out, s.KeySpec)
	}
	for _, s := range mapOverrides {
		out = append(out, s.spec)
	}
	return out
}

func findOverride(key string) (scalar *overrideSpec, entry *mapOverrideSpec, name string) {
	for i, spec := range scalarOverrides {
		if spec.Key == key {
			return &scalarOverrides[i], nil, ""
		}
	}
	if path, ok := strings.CutPrefix(key, "runners."); ok {
		driver, field, _ := strings.Cut(path, ".")
		if spec, ok := runner.LookupDriver(driver); ok && spec.Name == driver {
			for _, option := range spec.OverrideFields {
				if option.Key == field {
					return &overrideSpec{KeySpec: KeySpec{key, option.Type, option.Description}}, nil, ""
				}
			}
		}
		return nil, nil, ""
	}
	for i, spec := range mapOverrides {
		name, ok := strings.CutPrefix(key, spec.prefix)
		if !ok || name == "" || strings.TrimSpace(name) != name {
			continue
		}
		if spec.prefix == "prompts.presets." && strings.IndexFunc(name, unicode.IsSpace) >= 0 {
			continue
		}
		return nil, &mapOverrides[i], name
	}
	return nil, nil, ""
}

func NormalizeOverrideKey(key string) string {
	if _, entry, name := findOverride(key); entry != nil {
		return entry.prefix + strings.ToLower(name)
	}
	return key
}

func IsDynamicKey(key string) bool {
	scalar, entry, _ := findOverride(key)
	return scalar != nil || entry != nil
}

func NormalizeOverrideValue(key, raw string) (string, error) {
	value, err := parseOverrideValue(key, raw)
	if err != nil {
		return "", err
	}
	return formatOverrideValue(value), nil
}

func parseOverrideValue(key, raw string) (any, error) {
	scalar, entry, _ := findOverride(key)
	if entry != nil {
		return raw, nil
	}
	if scalar == nil {
		return nil, fmt.Errorf("%q is not an overridable configuration key", key)
	}
	value := strings.TrimSpace(raw)
	switch scalar.Type {
	case "string":
		return raw, nil
	case "agent":
		if !isValidAgentName(value) {
			return nil, fmt.Errorf("invalid agent %q for %s (expected %s)", value, key, runner.FormatDriverList(", "))
		}
		return strings.ToLower(value), nil
	case "int":
		if n, err := strconv.Atoi(value); err == nil && n >= 1 {
			return n, nil
		}
	case "non-negative int":
		if n, err := strconv.Atoi(value); err == nil && n >= 0 {
			return n, nil
		}
	case "non-negative int64":
		if n, err := strconv.ParseInt(value, 10, 64); err == nil && n >= 0 {
			return n, nil
		}
	case "bool":
		if b, err := strconv.ParseBool(value); err == nil {
			return b, nil
		}
	case "duration":
		if d, err := time.ParseDuration(value); err == nil && d >= 0 {
			return Duration(d), nil
		}
	case "list":
		list := []string{}
		if strings.HasPrefix(value, "[") {
			// Decode pointers so JSON null elements cannot silently become empty strings.
			var items []*string
			if err := json.Unmarshal([]byte(value), &items); err != nil {
				break
			}
			for _, item := range items {
				if item == nil {
					return nil, fmt.Errorf("invalid string list for %s", key)
				}
				list = append(list, *item)
			}
		} else if value != "" {
			for item := range strings.SplitSeq(value, ",") {
				if item = strings.TrimSpace(item); item != "" {
					list = append(list, item)
				}
			}
		}
		return list, nil
	}
	return nil, fmt.Errorf("invalid %s value for %s", scalar.Type, key)
}

func formatOverrideValue(value any) string {
	switch v := value.(type) {
	case []string:
		if v == nil {
			return "[]"
		}
		data, _ := json.Marshal(v)
		return string(data)
	case *bool:
		return strconv.FormatBool(BoolVal(v, true))
	default:
		return fmt.Sprint(v)
	}
}

type RepoOverrideInput struct {
	NameKey string
	Name    string
	Payload string
	Deleted bool
}

type OverrideMeta struct {
	KeySources  map[string]string
	RepoSources map[string]string
}

type ConfigEntry struct {
	Key    string `json:"key"`
	Value  string `json:"value"`
	Source string `json:"source"`
}

func RepoNameKey(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}

func ApplyOverrides(base *Config, overrides map[string]string, repoOverrides []RepoOverrideInput) (*Config, *OverrideMeta, error) {
	return ApplyOverridesWithTemplates(base, overrides, repoOverrides, nil)
}

func ApplyOverridesWithTemplates(base *Config, overrides map[string]string, repoOverrides []RepoOverrideInput, dbTemplates map[string]string) (*Config, *OverrideMeta, error) {
	cfg := base.Clone()
	resolved, err := runner.ResolveOptions(cfg.Runners)
	if err != nil {
		return nil, nil, err
	}
	cfg.Runners = resolved
	if cfg.defined == nil {
		cfg.applyDefaults(nil)
	}
	meta := &OverrideMeta{KeySources: map[string]string{}, RepoSources: map[string]string{}}
	for _, entry := range EffectiveEntries(cfg, nil, false) {
		source := "default"
		if base.defined[entry.Key] {
			source = "toml"
		}
		meta.KeySources[NormalizeOverrideKey(entry.Key)] = source
	}
	for _, key := range slices.Sorted(maps.Keys(overrides)) {
		value, err := parseOverrideValue(key, overrides[key])
		if err != nil {
			return nil, nil, err
		}
		scalar, entry, name := findOverride(key)
		if entry != nil {
			dest := entry.field(cfg)
			if *dest == nil {
				*dest = make(map[string]string)
			}
			mapKey := name
			found := false
			for _, existing := range slices.Sorted(maps.Keys(*dest)) {
				if strings.EqualFold(existing, name) {
					if !found {
						mapKey, found = existing, true
					}
					delete(*dest, existing)
				}
			}
			(*dest)[mapKey] = value.(string)
		} else if scalar.field == nil {
			_, path, _ := strings.Cut(key, ".")
			driver, field, _ := strings.Cut(path, ".")
			cfg.Runners[driver][field] = value
		} else {
			switch dest := scalar.field(cfg).(type) {
			case *string:
				*dest = value.(string)
			case *int:
				*dest = value.(int)
			case *bool:
				*dest = value.(bool)
			case **int:
				*dest = new(value.(int))
			case **int64:
				*dest = new(value.(int64))
			case **bool:
				*dest = new(value.(bool))
			case *Duration:
				*dest = value.(Duration)
			case *[]string:
				*dest = value.([]string)
			}
		}
		meta.KeySources[NormalizeOverrideKey(key)] = "db"
	}

	byName := make(map[string]RepoOverrideInput, len(repoOverrides))
	for _, r := range repoOverrides {
		key := RepoNameKey(r.Name)
		if key == "" || key != r.NameKey {
			return nil, nil, fmt.Errorf("invalid repository override name %q", r.Name)
		}
		byName[key] = r
	}
	repos := cfg.Repos[:0]
	for _, r := range cfg.Repos {
		key := RepoNameKey(r.Name)
		override, exists := byName[key]
		delete(byName, key)
		if !exists {
			repos = append(repos, r)
			meta.RepoSources[key] = "toml"
		} else if !override.Deleted {
			replacement, err := DecodeRepoOverride(override, r)
			if err != nil {
				return nil, nil, err
			}
			repos = append(repos, replacement)
			meta.RepoSources[key] = "db-override"
		}
	}
	for _, key := range slices.Sorted(maps.Keys(byName)) {
		override := byName[key]
		if !override.Deleted {
			r, err := DecodeRepoOverride(override, RepoConfig{})
			if err != nil {
				return nil, nil, err
			}
			repos = append(repos, r)
			meta.RepoSources[key] = "db"
		}
	}
	cfg.Repos = repos
	cfg.applyRepoDefaults()
	if err := cfg.expandPaths(); err != nil {
		return nil, nil, err
	}
	if err := cfg.validate(); err != nil {
		return nil, nil, err
	}
	if err := cfg.ValidatePromptTemplatesWithDB(dbTemplates); err != nil {
		return nil, nil, err
	}
	return cfg, meta, nil
}

// RepoPatch holds only fields explicitly changed by repo set.
type RepoPatch struct {
	Alias          *string `json:"alias,omitempty"`
	LocalPath      *string `json:"local_path,omitempty"`
	DefaultBase    *string `json:"default_base,omitempty"`
	DefaultAgent   *string `json:"default_agent,omitempty"`
	BranchPrefix   *string `json:"branch_prefix,omitempty"`
	BootstrapCmd   *string `json:"bootstrap_cmd,omitempty"`
	PromptTemplate *string `json:"prompt_template,omitempty"`
	AutoShutdown   *bool   `json:"auto_shutdown,omitempty"`
	AutoCreatePR   *bool   `json:"auto_create_pr,omitempty"`
}

type RepoOverridePayload struct {
	Full  bool       `json:"full,omitempty"`
	Patch *RepoPatch `json:"patch"`
}

func (p *RepoPatch) Merge(fields RepoPatch) {
	for _, field := range []struct {
		dest **string
		src  *string
	}{
		{&p.Alias, fields.Alias}, {&p.LocalPath, fields.LocalPath}, {&p.DefaultBase, fields.DefaultBase},
		{&p.DefaultAgent, fields.DefaultAgent}, {&p.BranchPrefix, fields.BranchPrefix},
		{&p.BootstrapCmd, fields.BootstrapCmd}, {&p.PromptTemplate, fields.PromptTemplate},
	} {
		if field.src != nil {
			*field.dest = field.src
		}
	}
	if fields.AutoShutdown != nil {
		p.AutoShutdown = fields.AutoShutdown
	}
	if fields.AutoCreatePR != nil {
		p.AutoCreatePR = fields.AutoCreatePR
	}
}

func (p RepoPatch) Apply(r RepoConfig) RepoConfig {
	for _, field := range []struct {
		dest *string
		src  *string
	}{
		{&r.Alias, p.Alias}, {&r.LocalPath, p.LocalPath}, {&r.DefaultBase, p.DefaultBase},
		{&r.DefaultAgent, p.DefaultAgent}, {&r.BranchPrefix, p.BranchPrefix},
		{&r.BootstrapCmd, p.BootstrapCmd}, {&r.PromptTemplate, p.PromptTemplate},
	} {
		if field.src != nil {
			*field.dest = *field.src
		}
	}
	if p.AutoShutdown != nil {
		r.AutoShutdown = *p.AutoShutdown
	}
	if p.AutoCreatePR != nil {
		r.AutoCreatePR = p.AutoCreatePR
	}
	return r
}

func DecodeRepoOverride(input RepoOverrideInput, base RepoConfig) (RepoConfig, error) {
	var payload RepoOverridePayload
	if err := json.Unmarshal([]byte(input.Payload), &payload); err != nil {
		return RepoConfig{}, fmt.Errorf("decode repository override %q: %w", input.Name, err)
	}
	r := base
	switch {
	case payload.Patch == nil:
		// Earlier databases stored complete RepoConfig values.
		r = RepoConfig{}
		if err := json.Unmarshal([]byte(input.Payload), &r); err != nil {
			return r, err
		}
	case payload.Full:
		r = payload.Patch.Apply(RepoConfig{})
	default:
		if base.Name == "" {
			return RepoConfig{}, fmt.Errorf("repository override %q has no TOML repository", input.Name)
		}
		r = payload.Patch.Apply(base)
	}
	r.Name = input.Name
	return r, nil
}

func (c *Config) ValidatePromptTemplates() error {
	return c.ValidatePromptTemplatesWithDB(nil)
}

func (c *Config) ValidatePromptTemplatesWithDB(dbTemplates map[string]string) error {
	lookupDB := func(name string) (string, bool) {
		if len(dbTemplates) == 0 {
			return "", false
		}
		key := strings.ToLower(strings.TrimSpace(name))
		if kind, ok := dbTemplates[key]; ok {
			return kind, true
		}
		for k, kind := range dbTemplates {
			if strings.EqualFold(k, key) {
				return kind, true
			}
		}
		return "", false
	}
	validate := func(key, expectedKind, spec string, resolve bool) error {
		trimmed := strings.TrimSpace(spec)
		if resolve && trimmed != "" {
			if kind, ok := lookupDB(trimmed); ok {
				if kind == "" {
					kind = "initial"
				}
				if expectedKind != "" && kind != expectedKind {
					return fmt.Errorf("%s: database template %q has kind %q (expected %q)", key, trimmed, kind, expectedKind)
				}
				return nil
			}
			value, err := c.ResolvePromptTemplate(spec, "", "")
			if err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			spec = value
		} else if _, ok := c.lookupPreset(trimmed); ok {
			resolved, err := c.ResolvePromptTemplate(spec, "", "")
			if err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			spec = resolved
		}
		if err := runner.ValidateTemplate(spec); err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		return nil
	}
	promptSpecs := []struct {
		key, kind, spec string
	}{
		{"prompts.initial", "initial", c.Prompts.Initial},
		{"prompts.rework", "rework", c.Prompts.Rework},
		{"prompts.supplement", "supplement", c.Prompts.Supplement},
	}
	for _, item := range promptSpecs {
		if err := validate(item.key, item.kind, item.spec, true); err != nil {
			return err
		}
	}
	for name, spec := range c.Prompts.Presets {
		if err := validate("prompts.presets."+name, "", spec, false); err != nil {
			return err
		}
	}
	for label, spec := range c.Forgejo.LabelTemplates {
		if err := validate("forgejo.label_templates."+label, "initial", spec, true); err != nil {
			return err
		}
	}
	for _, r := range c.Repos {
		if err := validate(r.Name+" prompt_template", "initial", r.PromptTemplate, true); err != nil {
			return err
		}
	}
	return nil
}

func GetEffectiveValue(cfg *Config, key string) (string, bool, error) {
	scalar, entry, name := findOverride(key)
	if entry != nil {
		value, found := lookupFold(*entry.field(cfg), name)
		return value, found, nil
	}
	if scalar == nil {
		return "", false, fmt.Errorf("%q is not an overridable configuration key", key)
	}
	if scalar.field == nil {
		_, path, _ := strings.Cut(key, ".")
		driver, field, _ := strings.Cut(path, ".")
		return formatOverrideValue(cfg.Runners[driver][field]), true, nil
	}
	var value any
	switch p := scalar.field(cfg).(type) {
	case *string:
		value = *p
	case *int:
		value = *p
	case *bool:
		value = *p
	case **int:
		if *p != nil {
			value = **p
		} else {
			value = 50
		}
	case **int64:
		opts := cfg.Docs.FetcherOptions()
		value = opts.MaxTotalBytes
		if key == "docs.max_file_bytes" {
			value = opts.MaxFileBytes
		}
	case **bool:
		value = *p
	case *Duration:
		value = *p
	case *[]string:
		value = *p
	}
	return formatOverrideValue(value), true, nil
}

func EffectiveEntries(cfg *Config, meta *OverrideMeta, onlyOverrides bool) []ConfigEntry {
	keys := make([]string, 0, len(scalarOverrides))
	for _, spec := range scalarOverrides {
		keys = append(keys, spec.Key)
	}
	for _, spec := range runnerOverrideSpecs() {
		keys = append(keys, spec.Key)
	}
	for _, spec := range mapOverrides {
		for name := range *spec.field(cfg) {
			keys = append(keys, spec.prefix+name)
		}
	}
	slices.Sort(keys)
	entries := make([]ConfigEntry, 0, len(keys))
	for _, key := range keys {
		source := "default"
		if meta != nil && meta.KeySources[NormalizeOverrideKey(key)] != "" {
			source = meta.KeySources[NormalizeOverrideKey(key)]
		}
		if onlyOverrides && source != "db" {
			continue
		}
		if value, ok, _ := GetEffectiveValue(cfg, key); ok {
			entries = append(entries, ConfigEntry{Key: key, Value: value, Source: source})
		}
	}
	return entries
}
