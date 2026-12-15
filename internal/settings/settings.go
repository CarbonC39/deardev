// Package settings joins the configuration engine with SQLite for daemon and offline clients.
package settings

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"forge.lomia.uk/CarbonC/deardev/internal/config"
	"forge.lomia.uk/CarbonC/deardev/internal/ipc"
	"forge.lomia.uk/CarbonC/deardev/internal/store"
)

type Effective struct {
	Config *config.Config
	Meta   *config.OverrideMeta
}

func (e Effective) ConfigGet(key string) (*config.ConfigEntry, error) {
	value, ok, err := config.GetEffectiveValue(e.Config, key)
	if err != nil {
		return nil, badRequest(err)
	}
	if !ok {
		return nil, fmt.Errorf("%w: configuration key %q", ipc.ErrNotFound, key)
	}
	return &config.ConfigEntry{Key: key, Value: value, Source: e.Meta.KeySources[config.NormalizeOverrideKey(key)]}, nil
}

func (e Effective) RepoList() *ipc.RepoListResponse {
	cfg := e.Config
	out := &ipc.RepoListResponse{Repos: make([]ipc.RepoEntry, 0, len(cfg.Repos))}
	for _, r := range cfg.Repos {
		out.Repos = append(out.Repos, ipc.RepoEntry{
			Alias: r.Alias, Name: r.Name, LocalPath: r.LocalPath, DefaultBase: r.DefaultBase,
			DefaultAgent: r.EffectiveAgent(cfg.DefaultAgent), PromptTemplate: r.PromptTemplate,
			Source: e.Meta.RepoSources[config.RepoNameKey(r.Name)],
		})
	}
	return out
}

func Load(ctx context.Context, base *config.Config, st *store.Store) (Effective, error) {
	if st == nil {
		return layers{}.apply(base)
	}
	var effective Effective
	err := st.ReadOverrides(ctx, func(q store.OverrideQueries) error {
		l, err := readLayers(ctx, q)
		if err != nil {
			return err
		}
		effective, err = l.apply(base)
		return err
	})
	return effective, err
}

type layers struct {
	keys      map[string]string
	repos     []store.RepoOverride
	templates map[string]string
}

func readLayers(ctx context.Context, q store.OverrideQueries) (layers, error) {
	keys, err := q.GetConfigOverrides(ctx)
	if err != nil {
		return layers{}, err
	}
	repos, err := q.ListRepoOverrides(ctx)
	if err != nil {
		return layers{}, err
	}
	templates, err := q.ListTemplateKinds(ctx)
	return layers{keys: keys, repos: repos, templates: templates}, err
}

func (l layers) apply(base *config.Config) (Effective, error) {
	repos := make([]config.RepoOverrideInput, len(l.repos))
	for i, r := range l.repos {
		repos[i] = config.RepoOverrideInput{NameKey: r.NameKey, Name: r.Name, Payload: r.Payload, Deleted: r.Deleted}
	}
	cfg, meta, err := config.ApplyOverridesWithTemplates(base, l.keys, repos, l.templates)
	if err != nil {
		return Effective{}, badRequest(err)
	}
	return Effective{Config: cfg, Meta: meta}, nil
}

func badRequest(err error) error {
	return fmt.Errorf("%w: %v", ipc.ErrBadRequest, err)
}

type persist func(context.Context, store.OverrideQueries) error

func update(ctx context.Context, base *config.Config, st *store.Store, change func(*layers) (persist, error)) (Effective, error) {
	var effective Effective
	err := st.UpdateOverrides(ctx, func(q store.OverrideQueries) error {
		l, err := readLayers(ctx, q)
		if err != nil {
			return err
		}
		save, err := change(&l)
		if err != nil {
			return err
		}
		effective, err = l.apply(base)
		if err != nil {
			return err
		}
		return save(ctx, q)
	})
	return effective, err
}

func SetConfig(ctx context.Context, base *config.Config, st *store.Store, req ipc.ConfigSetRequest) (Effective, error) {
	value, err := config.NormalizeOverrideValue(req.Key, req.Value)
	if err != nil {
		return Effective{}, badRequest(err)
	}
	return update(ctx, base, st, func(l *layers) (persist, error) {
		key := config.NormalizeOverrideKey(req.Key)
		for old := range l.keys {
			if config.NormalizeOverrideKey(old) == key {
				delete(l.keys, old)
			}
		}
		l.keys[key] = value
		return func(ctx context.Context, q store.OverrideQueries) error {
			if _, err := q.DeleteConfigOverride(ctx, req.Key); err != nil {
				return err
			}
			return q.SetConfigOverride(ctx, key, value)
		}, nil
	})
}

func UnsetConfig(ctx context.Context, base *config.Config, st *store.Store, req ipc.ConfigKeyRequest) (Effective, error) {
	if !config.IsDynamicKey(req.Key) {
		return Effective{}, fmt.Errorf("%w: %q is not an overridable configuration key", ipc.ErrBadRequest, req.Key)
	}
	return update(ctx, base, st, func(l *layers) (persist, error) {
		for old := range l.keys {
			if config.NormalizeOverrideKey(old) == config.NormalizeOverrideKey(req.Key) {
				delete(l.keys, old)
			}
		}
		return func(ctx context.Context, q store.OverrideQueries) error {
			_, err := q.DeleteConfigOverride(ctx, req.Key)
			return err
		}, nil
	})
}

func AddRepo(ctx context.Context, base *config.Config, st *store.Store, req ipc.RepoAddRequest) (Effective, error) {
	if req.LocalPath == nil || strings.TrimSpace(*req.LocalPath) == "" {
		return Effective{}, fmt.Errorf("%w: repository local_path is required", ipc.ErrBadRequest)
	}
	name := strings.TrimSpace(req.Name)
	owner, repo, ok := strings.Cut(name, "/")
	if !ok || owner == "" || repo == "" || strings.Contains(repo, "/") ||
		strings.ContainsAny(name, " \t\r\n") || owner == "." || owner == ".." || repo == "." || repo == ".." {
		return Effective{}, fmt.Errorf("%w: repository name must be in owner/repo format", ipc.ErrBadRequest)
	}
	return updateRepo(ctx, base, st, &req.RepoFields, true, func(cfg *config.Config) (config.RepoConfig, bool, error) {
		if found, ok := cfg.ResolveRepo(name); ok && config.RepoNameKey(found.Name) == config.RepoNameKey(name) {
			return config.RepoConfig{}, false, fmt.Errorf("%w: repository %q already exists", ipc.ErrBadRequest, name)
		}
		return config.RepoConfig{Name: name}, false, nil
	})
}

func SetRepo(ctx context.Context, base *config.Config, st *store.Store, req ipc.RepoSetRequest) (Effective, error) {
	if req.RepoFields == (ipc.RepoFields{}) {
		return Effective{}, fmt.Errorf("%w: specify at least one repository field", ipc.ErrBadRequest)
	}
	if req.LocalPath != nil && strings.TrimSpace(*req.LocalPath) == "" {
		return Effective{}, fmt.Errorf("%w: repository local_path is required", ipc.ErrBadRequest)
	}
	return updateRepo(ctx, base, st, &req.RepoFields, false, func(cfg *config.Config) (config.RepoConfig, bool, error) {
		r, ok := cfg.ResolveRepo(req.Target)
		if !ok {
			return config.RepoConfig{}, false, repoNotFound(req.Target)
		}
		return *r, false, nil
	})
}

func RemoveRepo(ctx context.Context, base *config.Config, st *store.Store, req ipc.RepoTargetRequest) (Effective, error) {
	return updateRepo(ctx, base, st, nil, false, func(cfg *config.Config) (config.RepoConfig, bool, error) {
		r, ok := cfg.ResolveRepo(req.Target)
		if !ok {
			return config.RepoConfig{}, false, repoNotFound(req.Target)
		}
		return *r, true, nil
	})
}

func ResetRepo(ctx context.Context, base *config.Config, st *store.Store, req ipc.RepoTargetRequest) (Effective, error) {
	return update(ctx, base, st, func(l *layers) (persist, error) {
		key := config.RepoNameKey(req.Target)
		index := repoIndex(l.repos, key)
		if index < 0 {
			// Resolve aliases and short names, including hidden repos. Prefer active repos.
			if current, err := l.apply(base); err == nil {
				if r, ok := current.Config.ResolveRepo(req.Target); ok {
					index = repoIndex(l.repos, config.RepoNameKey(r.Name))
					if index < 0 {
						return nil, repoNotFound(req.Target)
					}
				}
			}
			if index < 0 {
				candidates := &config.Config{}
				for _, row := range l.repos {
					var r config.RepoConfig
					if err := json.Unmarshal([]byte(row.Payload), &r); err != nil {
						continue
					}
					r.Name = row.Name
					candidates.Repos = append(candidates.Repos, r)
				}
				if r, ok := candidates.ResolveRepo(req.Target); ok {
					index = repoIndex(l.repos, config.RepoNameKey(r.Name))
				} else if r, ok := base.ResolveRepo(req.Target); ok {
					index = repoIndex(l.repos, config.RepoNameKey(r.Name))
				}
			}
		}
		if index < 0 {
			return nil, repoNotFound(req.Target)
		}
		key = l.repos[index].NameKey
		l.repos = slices.Delete(l.repos, index, index+1)
		return func(ctx context.Context, q store.OverrideQueries) error {
			_, err := q.DeleteRepoOverride(ctx, key)
			return err
		}, nil
	})
}

func updateRepo(ctx context.Context, base *config.Config, st *store.Store, fields *config.RepoPatch, adding bool, change func(*config.Config) (config.RepoConfig, bool, error)) (Effective, error) {
	return update(ctx, base, st, func(l *layers) (persist, error) {
		current, err := l.apply(base)
		if err != nil {
			return nil, err
		}
		r, deleted, err := change(current.Config)
		if err != nil {
			return nil, err
		}
		var payload any = r
		key := config.RepoNameKey(r.Name)
		index := repoIndex(l.repos, key)
		if fields != nil {
			patch := config.RepoOverridePayload{Full: adding, Patch: &config.RepoPatch{}}
			if !adding && index >= 0 {
				patch.Patch = nil
				if err := json.Unmarshal([]byte(l.repos[index].Payload), &patch); err != nil {
					return nil, err
				}
			}
			if patch.Patch == nil {
				payload = fields.Apply(r)
			} else {
				patch.Patch.Merge(*fields)
				payload = patch
			}
		}
		data, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		row := store.RepoOverride{NameKey: key, Name: r.Name, Payload: string(data), Deleted: deleted}

		if index := repoIndex(l.repos, row.NameKey); index >= 0 {
			l.repos[index] = row
		} else {
			l.repos = append(l.repos, row)
		}
		return func(ctx context.Context, q store.OverrideQueries) error {
			return q.UpsertRepoOverride(ctx, row)
		}, nil
	})
}

func repoIndex(repos []store.RepoOverride, key string) int {
	return slices.IndexFunc(repos, func(r store.RepoOverride) bool { return r.NameKey == key })
}

func repoNotFound(target string) error {
	return fmt.Errorf("%w: repository or override %q", ipc.ErrNotFound, target)
}
