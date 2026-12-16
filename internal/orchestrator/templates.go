package orchestrator

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/settings"
)

func (o *Orchestrator) TemplateList(ctx context.Context) (*ipc.TemplateListResponse, error) {
	return settings.TemplateList(ctx, o.runtime(ctx).Config, o.store)
}

func (o *Orchestrator) TemplateGet(ctx context.Context, name string) (*ipc.TemplateEntry, error) {
	return settings.TemplateGet(ctx, o.runtime(ctx).Config, o.store, name)
}

func (o *Orchestrator) TemplateSave(ctx context.Context, req ipc.TemplateSaveRequest) (*ipc.ActionResponse, error) {
	return settings.TemplateSave(ctx, o.store, req)
}

func (o *Orchestrator) TemplateRemove(ctx context.Context, req ipc.TemplateRemoveRequest) (*ipc.ActionResponse, error) {
	return settings.TemplateRemove(ctx, o.runtime(ctx).Config, o.store, req)
}

func (o *Orchestrator) resolveInitialTemplate(ctx context.Context, name string, repo *config.RepoConfig, fromMatrix bool) (runner.TemplateSpec, error) {
	cfg := o.runtime(ctx).Config
	if fromMatrix && name != "" {
		if spec, found, err := o.dbTemplate(ctx, "initial", name); found || err != nil {
			return spec, err
		}
		name, err := o.matrixPromptSpec(ctx, cfg, name)
		if err != nil {
			return runner.TemplateSpec{}, err
		}
		body, err := cfg.ResolvePromptTemplate(name, "", "")
		return runner.TemplateSpec{Body: body}, err
	}
	return o.resolveTemplate(ctx, "initial", name, repo.PromptTemplate, cfg.Prompts.Initial)
}

func (o *Orchestrator) dbTemplate(ctx context.Context, kind, name string) (runner.TemplateSpec, bool, error) {
	t, err := o.store.GetTemplate(ctx, name)
	if errors.Is(err, sql.ErrNoRows) {
		return runner.TemplateSpec{}, false, nil
	}
	if err != nil {
		return runner.TemplateSpec{}, false, err
	}
	if t.Kind != kind {
		return runner.TemplateSpec{}, true, fmt.Errorf("template %q has kind %s, expected %s", t.Name, t.Kind, kind)
	}
	return runner.TemplateSpec{Body: t.Body, Literal: true}, true, nil
}

func (o *Orchestrator) resolveTemplate(ctx context.Context, kind string, specs ...string) (runner.TemplateSpec, error) {
	for _, name := range specs {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if spec, found, err := o.dbTemplate(ctx, kind, name); found || err != nil {
			return spec, err
		}
		body, err := o.runtime(ctx).Config.ResolvePromptTemplate(name, "", "")
		return runner.TemplateSpec{Body: body}, err
	}
	return runner.TemplateSpec{}, nil
}

func (o *Orchestrator) handleMatrixTemplate(ctx context.Context, cmd matrix.Command) (string, error) {
	switch cmd.Action {
	case "list":
		resp, err := o.TemplateList(ctx)
		if err != nil {
			return "", err
		}
		if len(resp.Templates) == 0 {
			return "No templates found. Use !template save <name> -- <body> to create one.", nil
		}
		lines := []string{"Templates:"}
		for _, t := range resp.Templates {
			lines = append(lines, fmt.Sprintf("• %s  [%s]  (%s)", t.Name, t.Kind, t.Source))
		}
		return strings.Join(lines, "\n"), nil
	case "show":
		t, err := o.TemplateGet(ctx, cmd.Target)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("Template: %s [%s] (%s)\n---\n%s", t.Name, t.Kind, t.Source, t.Body), nil
	case "save":
		r, err := o.TemplateSave(ctx, ipc.TemplateSaveRequest{Name: cmd.Target, Kind: cmd.TemplateKind, Body: stripTemplateFence(cmd.Note)})
		if err != nil {
			return "", err
		}
		return r.Message, nil
	case "rm":
		r, err := o.TemplateRemove(ctx, ipc.TemplateRemoveRequest{Name: cmd.Target})
		if err != nil {
			return "", err
		}
		return r.Message, nil
	}
	return "", ipc.ErrBadRequest
}

func stripTemplateFence(body string) string {
	const backtick = "`"
	lines := strings.Split(strings.Trim(body, "\r\n"), "\n")
	for len(lines) > 0 && strings.TrimSpace(lines[0]) == "" {
		lines = lines[1:]
	}
	for len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1]) == "" {
		lines = lines[:len(lines)-1]
	}
	if len(lines) < 2 {
		return body
	}
	first := strings.TrimSpace(lines[0])
	fence := first[:len(first)-len(strings.TrimLeft(first, backtick))]
	if len(fence) < 3 || strings.Contains(first[len(fence):], backtick) {
		return body
	}
	for i, line := range lines[1:] {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, fence) && strings.Trim(line, backtick) == "" {
			if i == len(lines)-2 {
				return strings.Join(lines[1:len(lines)-1], "\n")
			}
			break
		}
	}
	return body
}
