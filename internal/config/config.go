package config

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"craft.lomia.uk/CarbonC/deardev/internal/docs"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"github.com/BurntSushi/toml"
)

// Duration wraps time.Duration to support human-readable TOML text decoding and encoding.
type Duration time.Duration

// UnmarshalText parses a Go duration string such as "20s" or "10m".
func (d *Duration) UnmarshalText(text []byte) error {
	s := strings.TrimSpace(string(text))
	if s == "" {
		*d = 0
		return nil
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	*d = Duration(parsed)
	return nil
}

// MarshalText formats the duration as a Go duration string.
func (d Duration) MarshalText() ([]byte, error) {
	return []byte(time.Duration(d).String()), nil
}

// Std returns the underlying time.Duration value.
func (d Duration) Std() time.Duration {
	return time.Duration(d)
}

// String returns the string representation of the duration.
func (d Duration) String() string {
	return time.Duration(d).String()
}

// Config is the top-level configuration for deardev.
type Config struct {
	WorkspaceRoot      string `toml:"workspace_root"`
	defined            map[string]bool
	DataDir            string        `toml:"data_dir"`
	SocketPath         string        `toml:"socket_path"`
	MaxConcurrentTasks int           `toml:"max_concurrent_tasks"`
	DefaultAgent       string        `toml:"default_agent"`
	Forgejo            ForgejoConfig `toml:"forgejo"`
	Docs               DocsConfig    `toml:"docs"`
	Matrix             MatrixConfig  `toml:"matrix"`
	Runners            RunnersConfig `toml:"runners"`
	Prompts            PromptsConfig `toml:"prompts"`
	Power              PowerConfig   `toml:"power"`
	Repos              []RepoConfig  `toml:"repos"`
}

// PromptsConfig configures custom Go text/template prompt templates.
// Values may be a preset name from Presets, a file path (supports ~), or an inline template string.
type PromptsConfig struct {
	Initial    string            `toml:"initial"`
	Rework     string            `toml:"rework"`
	Supplement string            `toml:"supplement"`
	Presets    map[string]string `toml:"presets"`
}

// ForgejoConfig configures Forgejo polling and issue/PR interactions.
type ForgejoConfig struct {
	HostAliases        []string          `toml:"host_aliases"`
	AutoSyncMerged     *bool             `toml:"auto_sync_merged"`
	AutoCleanupMerged  *bool             `toml:"auto_cleanup_merged"`
	URL                string            `toml:"url"`
	Token              string            `toml:"token"`
	TokenEnv           string            `toml:"token_env"`
	TokenFile          string            `toml:"token_file"`
	PollInterval       Duration          `toml:"poll_interval"`
	AllowedAuthors     []string          `toml:"allowed_authors"`
	TriggerLabel       string            `toml:"trigger_label"`
	LabelTemplates     map[string]string `toml:"label_templates"`
	RemoveTriggerLabel *bool             `toml:"remove_trigger_label"`
	SolutionReaction   string            `toml:"solution_reaction"`
	IgnoreSections     []string          `toml:"ignore_sections"`
}

// DocsConfig configures external documentation export via rclone.
type DocsConfig struct {
	MaxFileBytes  *int64   `toml:"max_file_bytes"`
	MaxTotalBytes *int64   `toml:"max_total_bytes"`
	MaxFiles      *int     `toml:"max_files"`
	FetchTimeout  Duration `toml:"fetch_timeout"`
	Retention     Duration `toml:"retention"`
	RcloneBin     string   `toml:"rclone_bin"`
	GDriveRemote  string   `toml:"gdrive_remote"`
	ExportFormat  string   `toml:"export_format"`
}

// MatrixConfig configures the Matrix bot integration.
type MatrixConfig struct {
	Enabled         bool     `toml:"enabled"`
	HomeserverURL   string   `toml:"homeserver_url"`
	AccessToken     string   `toml:"access_token"`
	AccessTokenEnv  string   `toml:"access_token_env"`
	AccessTokenFile string   `toml:"access_token_file"`
	RoomID          string   `toml:"room_id"`
	AllowedUsers    []string `toml:"allowed_users"`
}

// RunnersConfig groups per-agent runner settings.
type RunnersConfig map[string]map[string]any

// PowerConfig configures idle detection and automatic shutdown behavior.
type PowerConfig struct {
	Enabled             *bool    `toml:"enabled"`
	GracePeriod         Duration `toml:"grace_period"`
	IdleThreshold       Duration `toml:"idle_threshold"`
	CheckSSH            *bool    `toml:"check_ssh"`
	CheckDesktopIdle    *bool    `toml:"check_desktop_idle"`
	WatchProcesses      []string `toml:"watch_processes"`
	PreShutdownCheckCmd string   `toml:"pre_shutdown_check_cmd"`
	PoweroffCmd         string   `toml:"poweroff_cmd"`
	AllowAgentShutdown  bool     `toml:"allow_agent_shutdown"`
	NotifyDesktop       *bool    `toml:"notify_desktop"`
}

// RepoConfig configures a managed repository.
type RepoConfig struct {
	Alias          string `toml:"alias"`
	Name           string `toml:"name"`
	LocalPath      string `toml:"local_path"`
	DefaultBase    string `toml:"default_base"`
	DefaultAgent   string `toml:"default_agent"`
	BranchPrefix   string `toml:"branch_prefix"`
	BootstrapCmd   string `toml:"bootstrap_cmd"`
	PromptTemplate string `toml:"prompt_template"`
	AutoShutdown   bool   `toml:"auto_shutdown"`
	AutoCreatePR   *bool  `toml:"auto_create_pr"`
}

// Load reads, parses, applies defaults, expands paths, and validates a TOML configuration file.
func Load(path string) (*Config, error) {
	cfg, err := LoadBase(path)
	if err != nil {
		return nil, err
	}
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("validate config %s: %w", path, err)
	}
	return cfg, nil
}

// LoadBase loads TOML and defaults before validation of the merged configuration.
func LoadBase(path string) (*Config, error) {
	path, err := ResolveConfigPathStrict(path)
	if err != nil {
		return nil, fmt.Errorf("config path: %w", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}

	cfg := &Config{}
	md, err := toml.Decode(string(data), cfg)
	if err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}

	if undecoded := md.Undecoded(); len(undecoded) > 0 {
		keys := make([]string, len(undecoded))
		for i, k := range undecoded {
			keys[i] = k.String()
		}
		return nil, fmt.Errorf("parse config %s: unknown configuration key(s): %s", path, strings.Join(keys, ", "))
	}

	cfg.Runners, err = runner.ResolveOptions(cfg.Runners)
	if err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	cfg.applyDefaults(&md)
	if err := cfg.expandPaths(); err != nil {
		return nil, err
	}

	cfg.defined = make(map[string]bool)
	for _, key := range md.Keys() {
		if len(key) >= 2 && key[0] == "runners" {
			spec, _ := runner.LookupDriver(key[1])
			cfg.defined[strings.Join(append([]string{"runners", spec.Name}, key[2:]...), ".")] = true
		} else {
			cfg.defined[strings.Join(key, ".")] = true
		}
	}
	return cfg, nil
}

func (c *Config) applyDefaults(md *toml.MetaData) {
	if strings.TrimSpace(c.DataDir) == "" {
		c.DataDir = DefaultDataDir()
	}
	if strings.TrimSpace(c.SocketPath) == "" {
		c.SocketPath = DefaultSocketPath()
	}
	if c.MaxConcurrentTasks == 0 {
		c.MaxConcurrentTasks = 2
	}
	if strings.TrimSpace(c.DefaultAgent) == "" {
		c.DefaultAgent = runner.DefaultDriverName()
	}

	// Forgejo defaults.
	if c.Forgejo.AutoSyncMerged == nil {
		c.Forgejo.AutoSyncMerged = new(true)
	}
	if c.Forgejo.AutoCleanupMerged == nil {
		c.Forgejo.AutoCleanupMerged = new(true)
	}
	c.Forgejo.URL = strings.TrimRight(strings.TrimSpace(c.Forgejo.URL), "/")
	if c.Forgejo.PollInterval == 0 {
		c.Forgejo.PollInterval = Duration(20 * time.Second)
	}
	if (md == nil || !md.IsDefined("forgejo", "trigger_label")) && strings.TrimSpace(c.Forgejo.TriggerLabel) == "" {
		c.Forgejo.TriggerLabel = "ai"
	}
	if c.Forgejo.RemoveTriggerLabel == nil {
		c.Forgejo.RemoveTriggerLabel = new(true)
	}
	if strings.TrimSpace(c.Forgejo.SolutionReaction) == "" {
		c.Forgejo.SolutionReaction = "rocket"
	}
	if c.Forgejo.HostAliases == nil {
		c.Forgejo.HostAliases = []string{}
	}
	if c.Forgejo.IgnoreSections == nil {
		c.Forgejo.IgnoreSections = []string{}
	}

	// Docs defaults.
	if c.Docs.MaxFileBytes == nil {
		c.Docs.MaxFileBytes = new(int64(50 << 20))
	}
	if c.Docs.MaxTotalBytes == nil {
		c.Docs.MaxTotalBytes = new(int64(200 << 20))
	}
	if c.Docs.MaxFiles == nil {
		c.Docs.MaxFiles = new(int(50))
	}
	if (md == nil || !md.IsDefined("docs", "fetch_timeout")) && c.Docs.FetchTimeout == 0 {
		c.Docs.FetchTimeout = Duration(2 * time.Minute)
	}
	if (md == nil || !md.IsDefined("docs", "retention")) && c.Docs.Retention == 0 {
		c.Docs.Retention = Duration(7 * 24 * time.Hour)
	}
	if strings.TrimSpace(c.Docs.RcloneBin) == "" {
		c.Docs.RcloneBin = "rclone"
	}
	if strings.TrimSpace(c.Docs.GDriveRemote) == "" {
		c.Docs.GDriveRemote = "gdrive"
	}
	if strings.TrimSpace(c.Docs.ExportFormat) == "" {
		c.Docs.ExportFormat = "md,xlsx,pptx,svg"
	}

	// Matrix normalization.
	c.Matrix.HomeserverURL = strings.TrimRight(strings.TrimSpace(c.Matrix.HomeserverURL), "/")

	// Runners defaults.

	// Power defaults.
	if c.Power.Enabled == nil {
		c.Power.Enabled = new(true)
	}
	if c.Power.GracePeriod == 0 {
		c.Power.GracePeriod = Duration(60 * time.Second)
	}
	if c.Power.IdleThreshold == 0 {
		c.Power.IdleThreshold = Duration(10 * time.Minute)
	}
	if c.Power.CheckSSH == nil {
		c.Power.CheckSSH = new(true)
	}
	if c.Power.CheckDesktopIdle == nil {
		c.Power.CheckDesktopIdle = new(true)
	}
	if c.Power.WatchProcesses == nil {
		c.Power.WatchProcesses = append(runner.DriverNames(), "vim", "nvim", "nano", "vi", "emacs", "rclone")
	}
	if strings.TrimSpace(c.Power.PoweroffCmd) == "" {
		c.Power.PoweroffCmd = "systemctl poweroff"
	}
	if c.Power.NotifyDesktop == nil {
		c.Power.NotifyDesktop = new(true)
	}

	c.applyRepoDefaults()
}

func (c *Config) applyRepoDefaults() {
	for i := range c.Repos {
		if strings.TrimSpace(c.Repos[i].DefaultBase) == "" {
			c.Repos[i].DefaultBase = "main"
		}
		if strings.TrimSpace(c.Repos[i].BranchPrefix) == "" {
			c.Repos[i].BranchPrefix = "deardev"
		}
		if c.Repos[i].AutoCreatePR == nil {
			c.Repos[i].AutoCreatePR = new(true)
		}
	}
}

type configPath struct {
	key      string
	value    *string
	required bool
}

func (c *Config) absolutePaths() []configPath {
	paths := []configPath{
		{"workspace_root", &c.WorkspaceRoot, false},
		{"data_dir", &c.DataDir, true},
		{"socket_path", &c.SocketPath, true},
		{"forgejo.token_file", &c.Forgejo.TokenFile, false},
		{"matrix.access_token_file", &c.Matrix.AccessTokenFile, false},
	}
	for i := range c.Repos {
		paths = append(paths, configPath{fmt.Sprintf("repos[%d].local_path", i), &c.Repos[i].LocalPath, false})
	}
	return paths
}

func (c *Config) expandPaths() error {
	expand := func(key string, value *string, fn func(string) (string, error)) error {
		path, err := fn(*value)
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		*value = path
		return nil
	}
	for _, path := range c.absolutePaths() {
		if err := expand(path.key, path.value, ExpandAbsPathStrict); err != nil {
			return err
		}
	}
	if err := expand("docs.rclone_bin", &c.Docs.RcloneBin, expandBinaryPath); err != nil {
		return err
	}
	for name, opts := range c.Runners {
		key := "runners." + name + ".bin"
		bin, ok := opts["bin"].(string)
		if !ok || strings.TrimSpace(bin) == "" {
			return fmt.Errorf("%s must be a non-blank string", key)
		}
		if err := expand(key, &bin, expandBinaryPath); err != nil {
			return err
		}
		opts["bin"] = bin
	}
	templates := []configPath{
		{"prompts.initial", &c.Prompts.Initial, false},
		{"prompts.rework", &c.Prompts.Rework, false},
		{"prompts.supplement", &c.Prompts.Supplement, false},
	}
	for i := range c.Repos {
		templates = append(templates, configPath{fmt.Sprintf("repos[%d].prompt_template", i), &c.Repos[i].PromptTemplate, false})
	}
	for _, path := range templates {
		if err := expand(path.key, path.value, expandTemplatePath); err != nil {
			return err
		}
	}
	for prefix, group := range map[string]map[string]string{
		"prompts.presets.":         c.Prompts.Presets,
		"forgejo.label_templates.": c.Forgejo.LabelTemplates,
	} {
		for key, value := range group {
			if err := expand(prefix+key, &value, expandTemplatePath); err != nil {
				return err
			}
			group[key] = value
		}
	}
	return nil
}

func expandTemplatePath(s string) (string, error) {
	trimmed := strings.TrimSpace(s)
	if strings.HasPrefix(trimmed, "~/") || strings.HasPrefix(trimmed, "~\\") || trimmed == "~" {
		return expandHomeStrict(trimmed)
	}
	return s, nil
}

func expandBinaryPath(p string) (string, error) {
	return expandHomeStrict(strings.TrimSpace(p))
}

func (c *Config) validate() error {
	for _, path := range c.absolutePaths() {
		if (path.required || *path.value != "") && (!filepath.IsAbs(*path.value) || strings.Contains(*path.value, "~/")) {
			return fmt.Errorf("%s must be an absolute path without an unexpanded home shortcut", path.key)
		}
	}
	if c.Docs.MaxFileBytes != nil && *c.Docs.MaxFileBytes < 0 {
		return errors.New("docs.max_file_bytes must be >= 0")
	}
	if c.Docs.MaxTotalBytes != nil && *c.Docs.MaxTotalBytes < 0 {
		return errors.New("docs.max_total_bytes must be >= 0")
	}
	if c.Docs.MaxFiles != nil && *c.Docs.MaxFiles < 0 {
		return errors.New("docs.max_files must be >= 0")
	}
	if c.Docs.FetchTimeout < 0 {
		return errors.New("docs.fetch_timeout must be >= 0")
	}
	if c.Docs.Retention < 0 {
		return errors.New("docs.retention must be >= 0")
	}
	if c.MaxConcurrentTasks < 1 {
		return fmt.Errorf("max_concurrent_tasks must be >= 1, got %d", c.MaxConcurrentTasks)
	}
	if !isValidAgentName(c.DefaultAgent) {
		return fmt.Errorf("default_agent %q must be one of %s", c.DefaultAgent, runner.FormatDriverList(", "))
	}
	if c.Forgejo.PollInterval < 0 {
		return fmt.Errorf("forgejo.poll_interval must be >= 0, got %s", c.Forgejo.PollInterval)
	}
	if c.Forgejo.URL != "" {
		if err := validateHTTPURL(c.Forgejo.URL); err != nil {
			return fmt.Errorf("forgejo.url: %w", err)
		}
	}
	if c.Matrix.Enabled {

		if c.Matrix.HomeserverURL == "" {
			return errors.New("matrix.homeserver_url is required when matrix.enabled is true")
		}
		if err := validateHTTPURL(c.Matrix.HomeserverURL); err != nil {
			return fmt.Errorf("matrix.homeserver_url: %w", err)
		}
		if strings.TrimSpace(c.Matrix.RoomID) == "" {
			return errors.New("matrix.room_id is required when matrix.enabled is true")
		}
		if strings.TrimSpace(c.Matrix.AccessToken) == "" &&
			strings.TrimSpace(c.Matrix.AccessTokenEnv) == "" &&
			strings.TrimSpace(c.Matrix.AccessTokenFile) == "" {
			return errors.New("matrix access token (access_token, access_token_env, or access_token_file) is required when matrix.enabled is true")
		}
		if !slices.ContainsFunc(c.Matrix.AllowedUsers, func(user string) bool { return strings.TrimSpace(user) != "" }) {
			return errors.New("matrix.allowed_users requires at least one user when matrix.enabled is true")
		}
	} else if c.Matrix.HomeserverURL != "" {
		if err := validateHTTPURL(c.Matrix.HomeserverURL); err != nil {
			return fmt.Errorf("matrix.homeserver_url: %w", err)
		}
	}
	if c.Power.GracePeriod < 0 {
		return fmt.Errorf("power.grace_period must be >= 0, got %s", c.Power.GracePeriod)
	}
	if c.Power.IdleThreshold < 0 {
		return fmt.Errorf("power.idle_threshold must be >= 0, got %s", c.Power.IdleThreshold)
	}
	seenNames := make(map[string]struct{}, len(c.Repos))
	seenAliases := make(map[string]struct{}, len(c.Repos))
	for i, r := range c.Repos {
		name := strings.TrimSpace(r.Name)
		if name == "" {
			return fmt.Errorf("repos[%d].name is required", i)
		}
		if _, _, ok := repoSegments(r.Name); !ok {
			return fmt.Errorf("repos[%d].name %q must be in owner/repo format", i, r.Name)
		}
		lowerName := strings.ToLower(name)
		if _, dup := seenNames[lowerName]; dup {
			return fmt.Errorf("repos[%d].name %q is duplicated", i, r.Name)
		}
		seenNames[lowerName] = struct{}{}
		if alias := strings.TrimSpace(r.Alias); alias != "" {
			lowerAlias := strings.ToLower(alias)
			if _, dup := seenAliases[lowerAlias]; dup {
				return fmt.Errorf("repos[%d].alias %q is duplicated", i, r.Alias)
			}
			seenAliases[lowerAlias] = struct{}{}
		}
		if strings.TrimSpace(r.DefaultAgent) != "" && !isValidAgentName(r.DefaultAgent) {
			return fmt.Errorf("repos[%d].default_agent %q must be one of %s", i, r.DefaultAgent, runner.FormatDriverList(", "))
		}
	}
	return nil
}

func isValidAgentName(name string) bool {
	return runner.IsKnownDriver(name)
}

func validateHTTPURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("parse url %q: %w", raw, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid http(s) url %q", raw)
	}
	return nil
}

// ResolveSecret resolves a secret from a direct value, an environment variable, or a file.
// Whitespace is trimmed from file contents.
func ResolveSecret(direct, envVar, filePath string) (string, error) {
	if s := strings.TrimSpace(direct); s != "" {
		return s, nil
	}
	if envVar = strings.TrimPrefix(strings.TrimSpace(envVar), "$"); envVar != "" {
		if v := strings.TrimSpace(os.Getenv(envVar)); v != "" {
			return v, nil
		}
	}
	if filePath = strings.TrimSpace(filePath); filePath != "" {
		expanded, err := expandHomeStrict(filePath)
		if err != nil {
			return "", err
		}
		data, err := os.ReadFile(expanded)
		if err != nil {
			return "", fmt.Errorf("read secret file %s: %w", expanded, err)
		}
		if v := strings.TrimSpace(string(data)); v != "" {
			return v, nil
		}
		return "", fmt.Errorf("secret file %s is empty", expanded)
	}
	if envVar != "" {
		return "", fmt.Errorf("secret not configured (env var %s is empty)", envVar)
	}
	return "", errors.New("secret not configured")
}

// ForgejoToken resolves the configured Forgejo API token.
func (c *Config) ForgejoToken() (string, error) {
	return ResolveSecret(c.Forgejo.Token, c.Forgejo.TokenEnv, c.Forgejo.TokenFile)
}

// MatrixToken resolves the configured Matrix access token.
func (c *Config) MatrixToken() (string, error) {
	return ResolveSecret(c.Matrix.AccessToken, c.Matrix.AccessTokenEnv, c.Matrix.AccessTokenFile)
}

// ResolveRepo finds a configured repository by exact owner/repo name, alias, or short repo name
// (case-insensitive).
func (c *Config) ResolveRepo(query string) (*RepoConfig, bool) {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, false
	}

	// 1. Exact Name match.
	for i := range c.Repos {
		if strings.EqualFold(strings.TrimSpace(c.Repos[i].Name), q) {
			return &c.Repos[i], true
		}
	}
	// 2. Exact Alias match.
	for i := range c.Repos {
		if alias := strings.TrimSpace(c.Repos[i].Alias); alias != "" && strings.EqualFold(alias, q) {
			return &c.Repos[i], true
		}
	}
	// 3. Short repo name match (after "/") — only if unambiguous.
	var shortMatches []*RepoConfig
	for i := range c.Repos {
		name := strings.TrimSpace(c.Repos[i].Name)
		if _, short, ok := strings.Cut(name, "/"); ok && strings.EqualFold(short, q) {
			shortMatches = append(shortMatches, &c.Repos[i])
		}
	}
	if len(shortMatches) == 1 {
		return shortMatches[0], true
	}

	return nil, false
}

func repoSegments(name string) (owner, repo string, ok bool) {
	owner, repo, ok = strings.Cut(name, "/")
	valid := func(segment string) bool {
		return segment != "" && segment != "." && segment != ".." && !strings.ContainsAny(segment, "/\\") &&
			strings.IndexFunc(segment, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) < 0
	}
	return owner, repo, ok && valid(owner) && valid(repo)
}

// WorktreeDir returns <DataDir>/worktrees/<owner>/<repo>/issue-<num>.
func (c *Config) WorktreeDir(repo string, issueNum int) string {
	owner, name, ok := repoSegments(repo)
	if !ok {
		return filepath.Join(c.DataDir, "invalid-repos", fmt.Sprintf("%x", sha256.Sum256([]byte(repo))), fmt.Sprintf("issue-%d", issueNum))
	}
	return filepath.Join(c.DataDir, "worktrees", owner, name, fmt.Sprintf("issue-%d", issueNum))
}

// TaskDir returns <DataDir>/tasks/<taskID>.
func (c *Config) TaskDir(taskID string) string {
	return filepath.Join(c.DataDir, "tasks", taskID)
}

// TriggerLabels returns all configured Forgejo trigger labels, placing specific
// LabelTemplates keys BEFORE the generic TriggerLabel so a specific template label
// wins if both are attached to the same issue.
func (c *Config) TriggerLabels() []string {
	seen := make(map[string]struct{})
	var out []string
	add := func(lbl string) {
		lbl = strings.TrimSpace(lbl)
		if lbl == "" {
			return
		}
		key := strings.ToLower(lbl)
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		out = append(out, lbl)
	}
	var extra []string
	for k := range c.Forgejo.LabelTemplates {
		extra = append(extra, k)
	}
	sort.Strings(extra)
	for _, k := range extra {
		add(k)
	}
	add(c.Forgejo.TriggerLabel)
	return out
}

// LabelTemplateFor returns the template preset/spec mapped to labelName in [forgejo.label_templates].
func (c *Config) LabelTemplateFor(labelName string) (string, bool) {
	for k, v := range c.Forgejo.LabelTemplates {
		if strings.EqualFold(strings.TrimSpace(k), strings.TrimSpace(labelName)) {
			return v, true
		}
	}
	return "", false
}

// ResolvePromptTemplate resolves a prompt template specification using precedence:
// override > repoTemplate > globalDefault. Named presets in [prompts.presets] are expanded.
func (c *Config) ResolvePromptTemplate(override, repoTemplate, globalDefault string) (string, error) {
	pick := strings.TrimSpace(override)
	explicit := pick != ""
	if !explicit {
		pick = strings.TrimSpace(repoTemplate)
	}
	if pick == "" {
		pick = strings.TrimSpace(globalDefault)
	}
	if pick == "" {
		return "", nil
	}

	seen := make(map[string]bool)
	for {
		preset, ok := c.lookupPreset(strings.TrimSpace(pick))
		if !ok {
			break
		}
		key := strings.ToLower(strings.TrimSpace(pick))
		if seen[key] {
			return "", fmt.Errorf("cyclic prompt preset reference %q", pick)
		}
		seen[key] = true
		pick = preset
	}
	if len(seen) == 0 && !looksLikePathOrInlineTemplate(pick) {
		return "", fmt.Errorf("unknown prompt template preset %q", pick)
	}
	return pick, nil
}

func (c *Config) HasPromptPreset(name string) bool {
	_, ok := c.lookupPreset(strings.TrimSpace(name))
	return ok
}

func (c *Config) lookupPreset(name string) (string, bool) {
	return lookupFold(c.Prompts.Presets, name)
}

func lookupFold(values map[string]string, name string) (string, bool) {
	if v, ok := values[name]; ok {
		return v, true
	}
	for key, value := range values {
		if strings.EqualFold(key, name) {
			return value, true
		}
	}
	return "", false
}

func looksLikePathOrInlineTemplate(s string) bool {
	if strings.ContainsAny(s, "\r\n") || strings.Contains(s, "{{") {
		return true
	}
	return strings.ContainsAny(s, "/\\") ||
		strings.HasPrefix(s, "~/") ||
		strings.HasPrefix(s, "./") ||
		strings.HasPrefix(s, "../") ||
		strings.HasSuffix(s, ".tmpl") ||
		strings.HasSuffix(s, ".md") ||
		strings.HasSuffix(s, ".txt")
}

// EffectiveAgent returns the repository's default agent, falling back to globalDefault or the registry default.
func (r *RepoConfig) EffectiveAgent(globalDefault string) string {
	if r != nil {
		if a := strings.TrimSpace(r.DefaultAgent); a != "" {
			return a
		}
	}
	if a := strings.TrimSpace(globalDefault); a != "" {
		return a
	}
	return runner.DefaultDriverName()
}

// BoolVal dereferences ptr if non-nil, otherwise returns fallback.
func BoolVal(ptr *bool, fallback bool) bool {
	if ptr == nil {
		return fallback
	}
	return *ptr
}

func (c DocsConfig) FetcherOptions() docs.FetcherOptions {
	opts := docs.DefaultFetcherOptions()
	opts.RcloneBin, opts.GDriveRemote, opts.ExportFormat = c.RcloneBin, c.GDriveRemote, c.ExportFormat
	opts.FetchTimeout = time.Duration(c.FetchTimeout)
	if c.MaxFileBytes != nil {
		opts.MaxFileBytes = *c.MaxFileBytes
	}
	if c.MaxTotalBytes != nil {
		opts.MaxTotalBytes = *c.MaxTotalBytes
	}
	if c.MaxFiles != nil {
		opts.MaxFiles = *c.MaxFiles
	}
	return opts
}
