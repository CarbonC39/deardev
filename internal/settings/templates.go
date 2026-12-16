package settings

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func TemplateList(ctx context.Context, cfg *config.Config, st *store.Store) (*ipc.TemplateListResponse, error) {
	entries := make(map[string]ipc.TemplateEntry)
	for name := range cfg.Prompts.Presets {
		entries[store.TemplateKey(name)] = ipc.TemplateEntry{Name: name, Kind: "initial", Source: "toml"}
	}
	if st != nil {
		templates, err := st.ListTemplates(ctx)
		if err != nil {
			return nil, err
		}
		for _, t := range templates {
			entries[store.TemplateKey(t.Name)] = ipc.TemplateEntry{Name: t.Name, Kind: t.Kind, Source: "db"}
		}
	}
	resp := &ipc.TemplateListResponse{Templates: make([]ipc.TemplateEntry, 0, len(entries))}
	for _, entry := range entries {
		resp.Templates = append(resp.Templates, entry)
	}
	slices.SortFunc(resp.Templates, func(a, b ipc.TemplateEntry) int {
		return strings.Compare(store.TemplateKey(a.Name), store.TemplateKey(b.Name))
	})
	return resp, nil
}

func TemplateGet(ctx context.Context, cfg *config.Config, st *store.Store, name string) (*ipc.TemplateEntry, error) {
	if st != nil {
		t, err := st.GetTemplate(ctx, name)
		if err == nil {
			return &ipc.TemplateEntry{Name: t.Name, Kind: t.Kind, Source: "db", Body: t.Body}, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
	}
	for preset := range cfg.Prompts.Presets {
		if store.TemplateKey(preset) != store.TemplateKey(name) {
			continue
		}
		spec, err := cfg.ResolvePromptTemplate(preset, "", "")
		if err != nil {
			return nil, err
		}
		body, err := runner.LoadTemplateSource(spec)
		if err != nil {
			return nil, err
		}
		return &ipc.TemplateEntry{Name: preset, Kind: "initial", Source: "toml", Body: body}, nil
	}
	return nil, fmt.Errorf("%w: template %q", ipc.ErrNotFound, name)
}

func TemplateSave(ctx context.Context, st *store.Store, req ipc.TemplateSaveRequest) (*ipc.ActionResponse, error) {
	err := st.UpsertTemplate(ctx, store.Template{Name: req.Name, Kind: req.Kind, Body: req.Body})
	if err != nil {
		return nil, badRequest(err)
	}
	return &ipc.ActionResponse{OK: true, Message: "Saved template " + strings.TrimSpace(req.Name)}, nil
}

func TemplateRemove(ctx context.Context, cfg *config.Config, st *store.Store, req ipc.TemplateRemoveRequest) (*ipc.ActionResponse, error) {
	deleted, err := st.DeleteTemplate(ctx, req.Name)
	if err != nil {
		return nil, err
	}
	if !deleted {
		return nil, fmt.Errorf("%w: DB template %q", ipc.ErrNotFound, req.Name)
	}
	message := "Removed template " + req.Name
	if cfg.HasPromptPreset(req.Name) {
		message += " (using TOML preset again)"
	}
	return &ipc.ActionResponse{OK: true, Message: message}, nil
}
