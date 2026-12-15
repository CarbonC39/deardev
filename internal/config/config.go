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
	RcloneBin    string `toml:"rclone_bin"`
	GDriveRemote string `toml:"gdrive_remote"`
	ExportFormat string `toml:"export_format"`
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
type RunnersConfig struct {
	Agy      AgyConfig      `toml:"agy"`
	Codex    CodexConfig    `toml:"codex"`
	Opencode OpencodeConfig `toml:"opencode"`
}

// AgyConfig configures the agy coding agent CLI.
type AgyConfig struct {
	Bin       string   `toml:"bin"`
	Mode      string   `toml:"mode"`
	Model     string   `toml:"model"`
	Effort    string   `toml:"effort"`
	Agent     string   `toml:"agent"`
	ExtraArgs []string `toml:"extra_args"`
}

// CodexConfig configures the codex coding agent CLI.
type CodexConfig struct {
	Bin             string   `toml:"bin"`
	Model           string   `toml:"model"`
	ApproveForMe    *bool    `toml:"approve_for_me"`
	Sandbox         string   `toml:"sandbox"`
	ReasoningEffort string   `toml:"reasoning_effort"`
	ExtraArgs       []string `toml:"extra_args"`
}

// OpencodeConfig configures the opencode coding agent CLI.
type OpencodeConfig struct {
	Bin        string   `toml:"bin"`
	Model      string   `toml:"model"`
	Agent      string   `toml:"agent"`
	Auto       *bool    `toml:"auto"`
	Standalone *bool    `toml:"standalone"`
	ExtraArgs  []string `toml:"extra_args"`
}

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

// DefaultConfigPath returns the default configuration file path using XDG_CONFIG_HOME or ~/.config.
func DefaultConfigPath() string {
	if xdg := strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")); xdg != "" {
		return filepath.Join(expandHome(xdg), "deardev", "config.toml")
	}
	return expandHome("~/.config/deardev/config.toml")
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
	path = ResolveConfigPath(path)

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

	cfg.applyDefaults(&md)
	cfg.expandPaths()

	cfg.defined = make(map[string]bool)
	for _, key := range md.Keys() {
		cfg.defined[strings.Join(key, ".")] = true
	}
	return cfg, nil
}

// ResolveConfigPath expands the selected config path.
func ResolveConfigPath(path string) string {
	if strings.TrimSpace(path) == "" {
		path = DefaultConfigPath()
	}
	return absExpand(path)
}

func (c *Config) applyDefaults(md *toml.MetaData) {
	if strings.TrimSpace(c.DataDir) == "" {
		c.DataDir = "~/.local/share/deardev"
	}
	if strings.TrimSpace(c.SocketPath) == "" {
		if runtimeDir := strings.TrimSpace(os.Getenv("XDG_RUNTIME_DIR")); runtimeDir != "" {
			c.SocketPath = filepath.Join(runtimeDir, "deardev.sock")
		} else {
			c.SocketPath = fmt.Sprintf("/tmp/deardev-%d.sock", os.Getuid())
		}
	}
	if c.MaxConcurrentTasks == 0 {
		c.MaxConcurrentTasks = 2
	}
	if strings.TrimSpace(c.DefaultAgent) == "" {
		c.DefaultAgent = "agy"
	}

	// Forgejo defaults.
	if c.Forgejo.AutoSyncMerged == nil {
		c.Forgejo.AutoSyncMerged = boolPtr(true)
	}
	if c.Forgejo.AutoCleanupMerged == nil {
		c.Forgejo.AutoCleanupMerged = boolPtr(true)
	}
	c.Forgejo.URL = strings.TrimRight(strings.TrimSpace(c.Forgejo.URL), "/")
	if c.Forgejo.PollInterval == 0 {
		c.Forgejo.PollInterval = Duration(20 * time.Second)
	}
	if (md == nil || !md.IsDefined("forgejo", "trigger_label")) && strings.TrimSpace(c.Forgejo.TriggerLabel) == "" {
		c.Forgejo.TriggerLabel = "ai"
	}
	if c.Forgejo.RemoveTriggerLabel == nil {
		c.Forgejo.RemoveTriggerLabel = boolPtr(true)
	}
	if strings.TrimSpace(c.Forgejo.SolutionReaction) == "" {
		c.Forgejo.SolutionReaction = "rocket"
	}
	if c.Forgejo.IgnoreSections == nil {
		c.Forgejo.IgnoreSections = []string{}
	}

	// Docs defaults.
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
	if strings.TrimSpace(c.Runners.Agy.Bin) == "" {
		c.Runners.Agy.Bin = "agy"
	}
	if strings.TrimSpace(c.Runners.Agy.Mode) == "" {
		c.Runners.Agy.Mode = "auto"
	}
	if strings.TrimSpace(c.Runners.Codex.Bin) == "" {
		c.Runners.Codex.Bin = "codex"
	}
	if c.Runners.Codex.ApproveForMe == nil {
		c.Runners.Codex.ApproveForMe = boolPtr(true)
	}
	if strings.TrimSpace(c.Runners.Codex.Sandbox) == "" {
		c.Runners.Codex.Sandbox = "workspace-write"
	}
	if strings.TrimSpace(c.Runners.Opencode.Bin) == "" {
		c.Runners.Opencode.Bin = "opencode"
	}
	if c.Runners.Opencode.Auto == nil {
		c.Runners.Opencode.Auto = boolPtr(true)
	}
	if c.Runners.Opencode.Standalone == nil {
		c.Runners.Opencode.Standalone = boolPtr(true)
	}

	// Power defaults.
	if c.Power.Enabled == nil {
		c.Power.Enabled = boolPtr(true)
	}
	if c.Power.GracePeriod == 0 {
		c.Power.GracePeriod = Duration(60 * time.Second)
	}
	if c.Power.IdleThreshold == 0 {
		c.Power.IdleThreshold = Duration(10 * time.Minute)
	}
	if c.Power.CheckSSH == nil {
		c.Power.CheckSSH = boolPtr(true)
	}
	if c.Power.CheckDesktopIdle == nil {
		c.Power.CheckDesktopIdle = boolPtr(true)
	}
	if c.Power.WatchProcesses == nil {
		c.Power.WatchProcesses = []string{"agy", "codex", "opencode", "nvim", "rclone", "nix"}
	}
	if strings.TrimSpace(c.Power.PoweroffCmd) == "" {
		c.Power.PoweroffCmd = "systemctl poweroff"
	}
	if c.Power.NotifyDesktop == nil {
		c.Power.NotifyDesktop = boolPtr(true)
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
			c.Repos[i].AutoCreatePR = boolPtr(true)
		}
	}
}

func (c *Config) expandPaths() {
	c.WorkspaceRoot = absExpand(c.WorkspaceRoot)
	c.DataDir = absExpand(c.DataDir)
	c.SocketPath = absExpand(c.SocketPath)
	c.Forgejo.TokenFile = absExpand(c.Forgejo.TokenFile)
	c.Matrix.AccessTokenFile = absExpand(c.Matrix.AccessTokenFile)
	c.Docs.RcloneBin = expandBinaryPath(c.Docs.RcloneBin)
	c.Runners.Agy.Bin = expandBinaryPath(c.Runners.Agy.Bin)
	c.Runners.Codex.Bin = expandBinaryPath(c.Runners.Codex.Bin)
	c.Runners.Opencode.Bin = expandBinaryPath(c.Runners.Opencode.Bin)
	c.Prompts.Initial = expandTemplatePath(c.Prompts.Initial)
	c.Prompts.Rework = expandTemplatePath(c.Prompts.Rework)
	c.Prompts.Supplement = expandTemplatePath(c.Prompts.Supplement)
	for k, v := range c.Prompts.Presets {
		c.Prompts.Presets[k] = expandTemplatePath(v)
	}
	for k, v := range c.Forgejo.LabelTemplates {
		c.Forgejo.LabelTemplates[k] = expandTemplatePath(v)
	}
	for i := range c.Repos {
		c.Repos[i].LocalPath = absExpand(c.Repos[i].LocalPath)
		c.Repos[i].PromptTemplate = expandTemplatePath(c.Repos[i].PromptTemplate)
	}
}

func expandTemplatePath(s string) string {
	trimmed := strings.TrimSpace(s)
	if strings.HasPrefix(trimmed, "~/") {
		return expandHome(trimmed)
	}
	return s
}

func absExpand(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	p = expandHome(p)
	if abs, err := filepath.Abs(p); err == nil {
		return abs
	}
	return p
}

func expandBinaryPath(p string) string {
	p = strings.TrimSpace(p)
	if strings.HasPrefix(p, "~") {
		return expandHome(p)
	}
	return p
}

func (c *Config) validate() error {
	if c.MaxConcurrentTasks < 1 {
		return fmt.Errorf("max_concurrent_tasks must be >= 1, got %d", c.MaxConcurrentTasks)
	}
	if !isValidAgentName(c.DefaultAgent) {
		return fmt.Errorf("default_agent %q must be one of agy, codex, opencode", c.DefaultAgent)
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
			return fmt.Errorf("repos[%d].default_agent %q must be one of agy, codex, opencode", i, r.DefaultAgent)
		}
	}
	return nil
}

func isValidAgentName(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "agy", "codex", "opencode":
		return true
	default:
		return false
	}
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
		expanded := expandHome(filePath)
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

// EffectiveAgent returns the repository's default agent, falling back to globalDefault or "agy".
func (r *RepoConfig) EffectiveAgent(globalDefault string) string {
	if r != nil {
		if a := strings.TrimSpace(r.DefaultAgent); a != "" {
			return a
		}
	}
	if a := strings.TrimSpace(globalDefault); a != "" {
		return a
	}
	return "agy"
}

// BoolVal dereferences ptr if non-nil, otherwise returns fallback.
func BoolVal(ptr *bool, fallback bool) bool {
	if ptr == nil {
		return fallback
	}
	return *ptr
}

func boolPtr(b bool) *bool {
	return &b
}

func expandHome(p string) string {
	if p == "" {
		return ""
	}
	if p == "~" {
		home, err := os.UserHomeDir()
		if err != nil {
			return p
		}
		return home
	}
	if strings.HasPrefix(p, "~/") || strings.HasPrefix(p, "~\\") {
		home, err := os.UserHomeDir()
		if err != nil {
			return p
		}
		return filepath.Join(home, p[2:])
	}
	return p
}
