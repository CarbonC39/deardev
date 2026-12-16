package orchestrator

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"unicode"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/docs"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/settings"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

type runtimeState struct {
	settings.Effective
	runners *runner.Registry
	docs    *docs.Fetcher
}

type runtimeContextKey struct{}

func (o *Orchestrator) runtime(ctx context.Context) *runtimeState {
	if state, ok := ctx.Value(runtimeContextKey{}).(*runtimeState); ok {
		return state
	}
	return o.state.Load()
}

func (o *Orchestrator) pinRuntime(ctx context.Context) context.Context {
	if _, ok := ctx.Value(runtimeContextKey{}).(*runtimeState); ok {
		return ctx
	}
	return context.WithValue(ctx, runtimeContextKey{}, o.state.Load())
}

func (o *Orchestrator) makeRuntimeState(effective settings.Effective) (*runtimeState, error) {
	cfg := effective.Config
	registry := o.injectedRunners
	if registry == nil {
		var err error
		registry, err = buildDefaultRegistry(cfg)
		if err != nil {
			return nil, err
		}
	}
	fetcher := o.injectedDocs
	if fetcher == nil {
		fetcher = docs.NewFetcherWithOptions(cfg.Docs.FetcherOptions())
	}
	return &runtimeState{Effective: effective, runners: registry, docs: fetcher}, nil
}

func (o *Orchestrator) publishConfig(effective settings.Effective) error {
	state, err := o.makeRuntimeState(effective)
	if err != nil {
		return err
	}
	previous := o.state.Load().Config
	o.sem.SetLimit(effective.Config.MaxConcurrentTasks)
	if !reflect.DeepEqual(previous.Power, effective.Config.Power) {
		o.power.UpdateOptions(power.OptionsFromConfig(effective.Config.Power))
	}
	o.configMu.Lock()
	o.state.Store(state)
	o.configMu.Unlock()
	select {
	case o.cfgChangedCh <- struct{}{}:
	default:
	}
	return nil
}

// ReloadConfig re-reads the baseline (when a path is configured) and SQLite overrides.
func (o *Orchestrator) ReloadConfig(ctx context.Context) error {
	select {
	case o.configUpdates <- struct{}{}:
		defer func() { <-o.configUpdates }()
	case <-ctx.Done():
		return ctx.Err()
	}
	base := o.baseConfig
	if o.configPath != "" {
		var err error
		base, err = config.LoadBase(o.configPath)
		if err != nil {
			return fmt.Errorf("%w: %v", ipc.ErrBadRequest, err)
		}
		current := o.baseConfig
		if base.DataDir != current.DataDir || base.SocketPath != current.SocketPath ||
			base.Forgejo.URL != current.Forgejo.URL || base.Forgejo.Token != current.Forgejo.Token ||
			base.Forgejo.TokenEnv != current.Forgejo.TokenEnv || base.Forgejo.TokenFile != current.Forgejo.TokenFile ||
			!reflect.DeepEqual(base.Matrix, current.Matrix) {
			return fmt.Errorf("%w: changing bootstrap or Forgejo/Matrix connection settings requires a daemon restart", ipc.ErrBadRequest)
		}
	}
	effective, err := settings.Load(ctx, base, o.store)
	if err != nil {
		return err
	}
	if err := o.publishConfig(effective); err != nil {
		return err
	}
	o.baseConfig = base
	return nil
}

func (o *Orchestrator) ConfigShow(_ context.Context, onlyOverrides bool) (*ipc.ConfigShowResponse, error) {
	state := o.state.Load()
	response := &ipc.ConfigShowResponse{Entries: config.EffectiveEntries(state.Config, state.Meta, onlyOverrides)}
	if !onlyOverrides {
		response.OperationSettings = &ipc.OperationSettings{
			Docs: state.Config.Docs, Repos: state.Config.Repos, TriggerLabel: state.Config.Forgejo.TriggerLabel,
		}
	}
	return response, nil
}

func (o *Orchestrator) ConfigGet(_ context.Context, key string) (*config.ConfigEntry, error) {
	return o.state.Load().ConfigGet(key)
}

func (o *Orchestrator) ConfigReload(ctx context.Context) (*ipc.ActionResponse, error) {
	if err := o.ReloadConfig(ctx); err != nil {
		return nil, err
	}
	return &ipc.ActionResponse{OK: true, Message: "Configuration reloaded"}, nil
}

func (o *Orchestrator) RepoList(_ context.Context) (*ipc.RepoListResponse, error) {
	return o.state.Load().RepoList(), nil
}

func updateConfig[T any](ctx context.Context, o *Orchestrator, req T, change func(context.Context, *config.Config, *store.Store, T) (settings.Effective, error), message string) (*ipc.ActionResponse, error) {
	select {
	case o.configUpdates <- struct{}{}:
		defer func() { <-o.configUpdates }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer o.tracker.endRepoRemoval()
	effective, err := change(ctx, o.baseConfig, o.store, req)
	if err != nil {
		return nil, err
	}
	if err := o.publishConfig(effective); err != nil {
		return nil, err
	}
	return &ipc.ActionResponse{OK: true, Message: message}, nil
}

func (o *Orchestrator) ConfigSet(ctx context.Context, req ipc.ConfigSetRequest) (*ipc.ActionResponse, error) {
	return updateConfig(ctx, o, req, settings.SetConfig, "Configuration override set")
}

func (o *Orchestrator) ConfigUnset(ctx context.Context, req ipc.ConfigKeyRequest) (*ipc.ActionResponse, error) {
	return updateConfig(ctx, o, req, settings.UnsetConfig, "Configuration override cleared")
}

func (o *Orchestrator) RepoAdd(ctx context.Context, req ipc.RepoAddRequest) (*ipc.ActionResponse, error) {
	return updateConfig(ctx, o, req, settings.AddRepo, "Repository added")
}

func (o *Orchestrator) RepoSet(ctx context.Context, req ipc.RepoSetRequest) (*ipc.ActionResponse, error) {
	return updateConfig(ctx, o, req, settings.SetRepo, "Repository updated")
}

func (o *Orchestrator) RepoRemove(ctx context.Context, req ipc.RepoTargetRequest) (*ipc.ActionResponse, error) {
	return updateConfig(ctx, o, req, func(ctx context.Context, base *config.Config, st *store.Store, req ipc.RepoTargetRequest) (settings.Effective, error) {
		if repo, ok := o.state.Load().Config.ResolveRepo(req.Target); ok {
			if !o.tracker.beginRepoRemoval(repo.Name) {
				return settings.Effective{}, fmt.Errorf("%w: repository %s has active or queued tasks", ipc.ErrBadRequest, repo.Name)
			}
			busy, err := o.repoHasActiveTasks(ctx, repo.Name)
			if err != nil {
				return settings.Effective{}, err
			}
			if busy {
				return settings.Effective{}, fmt.Errorf("%w: repository %s has active or queued tasks", ipc.ErrBadRequest, repo.Name)
			}
		}
		return settings.RemoveRepo(ctx, base, st, req)
	}, "Repository removed")
}

func (o *Orchestrator) RepoReset(ctx context.Context, req ipc.RepoTargetRequest) (*ipc.ActionResponse, error) {
	return updateConfig(ctx, o, req, settings.ResetRepo, "Repository override cleared")
}

func (o *Orchestrator) handleMatrixConfig(ctx context.Context, cmd matrix.Command) (string, error) {
	var resp *ipc.ActionResponse
	var err error
	switch cmd.ConfigAction {
	case "show":
		show, _ := o.ConfigShow(ctx, false)
		var lines []string
		for _, entry := range show.Entries {
			if entry.Source == "db" || entry.Key == "default_agent" || entry.Key == "max_concurrent_tasks" ||
				entry.Key == "power.enabled" || entry.Key == "forgejo.poll_interval" {
				lines = append(lines, formatMatrixConfigEntry(entry))
			}
		}
		return strings.Join(lines, "\n"), nil
	case "get":
		entry, err := o.ConfigGet(ctx, cmd.Target)
		if err != nil {
			return "", err
		}
		return formatMatrixConfigEntry(*entry), nil
	case "set":
		value := cmd.Note
		if strings.HasPrefix(cmd.Target, "prompts.") || strings.HasPrefix(cmd.Target, "forgejo.label_templates.") {
			value, err = o.matrixPromptSpec(ctx, o.runtime(ctx).Config, value)
			if err != nil {
				return "", err
			}
		}
		resp, err = o.ConfigSet(ctx, ipc.ConfigSetRequest{Key: cmd.Target, Value: value})
	case "unset":
		resp, err = o.ConfigUnset(ctx, ipc.ConfigKeyRequest{Key: cmd.Target})
	case "reload":
		resp, err = o.ConfigReload(ctx)
	default:
		return "", ipc.ErrBadRequest
	}
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

func formatMatrixConfigEntry(entry config.ConfigEntry) string {
	return fmt.Sprintf("%s = %s [%s]", entry.Key, entry.Value, entry.Source)
}

// matrixPromptSpec authorizes filesystem paths before handing them to the template loader.
func (o *Orchestrator) matrixPromptSpec(ctx context.Context, cfg *config.Config, spec string) (string, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" || cfg.HasPromptPreset(trimmed) {
		return spec, nil
	}
	if _, err := o.store.GetTemplate(ctx, trimmed); err == nil {
		return spec, nil
	}

	startsPath := filepath.IsAbs(trimmed) || strings.HasPrefix(trimmed, "./") ||
		strings.HasPrefix(trimmed, "../") || strings.HasPrefix(trimmed, "~/")
	singleToken := strings.IndexFunc(trimmed, unicode.IsSpace) < 0
	pathLike := startsPath || singleToken && strings.ContainsAny(trimmed, "/\\")
	inline := strings.Contains(trimmed, "{{") || strings.ContainsAny(trimmed, "\r\n")
	if inline && !pathLike {
		return spec, nil
	}

	deny := func() (string, error) {
		return "", fmt.Errorf("%w: Matrix prompt requires a configured preset, an inline template, or a regular file inside the configuration prompts directory", ipc.ErrBadRequest)
	}
	if inline {
		return deny()
	}
	cfgDir, err := filepath.Abs(filepath.Dir(config.ResolveConfigPath(o.configPath)))
	if err != nil {
		return deny()
	}
	cfgDir, err = filepath.EvalSymlinks(cfgDir)
	if err != nil {
		return deny()
	}
	root := filepath.Join(cfgDir, "prompts")
	if strings.HasPrefix(trimmed, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return deny()
		}
		trimmed = filepath.Join(home, trimmed[2:])
	}
	if !filepath.IsAbs(trimmed) {
		base := root
		if strings.HasPrefix(filepath.Clean(trimmed), "prompts"+string(filepath.Separator)) {
			base = cfgDir
		}
		trimmed = filepath.Join(base, trimmed)
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return deny()
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil || strings.Contains(resolved, "{{") || strings.ContainsAny(resolved, "\r\n") {
		return deny()
	}
	rel, err := filepath.Rel(root, resolved)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return deny()
	}
	info, err := os.Stat(resolved)
	if err != nil || !info.Mode().IsRegular() {
		return deny()
	}
	if err := runner.ValidateTemplate(resolved); err != nil {
		return "", fmt.Errorf("%w: %v", ipc.ErrBadRequest, err)
	}
	return resolved, nil
}
