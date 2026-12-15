package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"forge.lomia.uk/CarbonC/deardev/internal/config"
	"forge.lomia.uk/CarbonC/deardev/internal/ipc"
	"forge.lomia.uk/CarbonC/deardev/internal/settings"
	"forge.lomia.uk/CarbonC/deardev/internal/store"
)

func newTemplateCmd() *cobra.Command {
	root := &cobra.Command{Use: "template", Short: "Manage prompt templates"}
	var jsonOutput bool
	list := &cobra.Command{Use: "list", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		resp, err := templateOperation(cmd.Context(), false, (*ipc.Client).TemplateList, settings.TemplateList)
		if err != nil {
			return err
		}
		if jsonOutput {
			return json.NewEncoder(cmd.OutOrStdout()).Encode(resp)
		}
		w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
		for _, t := range resp.Templates {
			fmt.Fprintf(w, "%s\t%s\t%s\n", t.Name, t.Kind, t.Source)
		}
		return w.Flush()
	}}
	list.Flags().BoolVar(&jsonOutput, "json", false, "output JSON")
	show := &cobra.Command{Use: "show <name>", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		entry, err := getTemplate(cmd.Context(), args[0])
		if err != nil {
			return err
		}
		_, err = fmt.Fprint(cmd.OutOrStdout(), entry.Body)
		return err
	}}
	var kind string
	edit := &cobra.Command{Use: "edit <name>", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		name := args[0]
		existing, err := getTemplate(ctx, name)
		if err != nil && !errors.Is(err, ipc.ErrNotFound) {
			return err
		}
		selected := kind
		if selected == "" && existing != nil {
			selected = existing.Kind
		}
		if selected == "" {
			selected = "initial"
		}
		starter, ok := map[string]string{"initial": "{{.Goal}}\n", "rework": "{{.Reviews}}\n{{.Note}}\n", "supplement": "{{.Content}}\n"}[selected]
		if !ok {
			return fmt.Errorf("invalid template kind %q", selected)
		}
		if existing != nil {
			starter = existing.Body
		}
		body, err := editTemplateBody(cmd, starter)
		if err != nil {
			return err
		}
		if strings.TrimSpace(body) == "" || body == starter {
			return nil
		}
		req := ipc.TemplateSaveRequest{Name: name, Kind: selected, Body: body}
		resp, err := templateOperation(ctx, true, func(c *ipc.Client, ctx context.Context) (*ipc.ActionResponse, error) {
			return c.TemplateSave(ctx, req)
		}, func(ctx context.Context, _ *config.Config, st *store.Store) (*ipc.ActionResponse, error) {
			return settings.TemplateSave(ctx, st, req)
		})
		if err != nil {
			return err
		}
		cmd.Println(resp.Message)
		return nil
	}}
	edit.Flags().StringVar(&kind, "kind", "", "template kind (initial, rework, supplement)")
	rm := &cobra.Command{Use: "rm <name>", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		req := ipc.TemplateRemoveRequest{Name: args[0]}
		resp, err := templateOperation(cmd.Context(), true, func(c *ipc.Client, ctx context.Context) (*ipc.ActionResponse, error) {
			return c.TemplateRemove(ctx, req)
		}, func(ctx context.Context, cfg *config.Config, st *store.Store) (*ipc.ActionResponse, error) {
			return settings.TemplateRemove(ctx, cfg, st, req)
		})
		if err != nil {
			return err
		}
		cmd.Println(resp.Message)
		return nil
	}}
	root.AddCommand(list, show, edit, rm)
	return root
}

func getTemplate(ctx context.Context, name string) (*ipc.TemplateEntry, error) {
	return templateOperation(ctx, false, func(c *ipc.Client, ctx context.Context) (*ipc.TemplateEntry, error) {
		entry, err := c.TemplateGet(ctx, name)
		if err != nil {
			return nil, err
		}
		return entry, nil
	}, func(ctx context.Context, cfg *config.Config, st *store.Store) (*ipc.TemplateEntry, error) {
		return settings.TemplateGet(ctx, cfg, st, name)
	})
}

func templateOperation[T any](ctx context.Context, write bool, online func(*ipc.Client, context.Context) (T, error), offline func(context.Context, *config.Config, *store.Store) (T, error)) (T, error) {
	base, err := config.LoadBase(cfgPath)
	if err != nil {
		var zero T
		return zero, err
	}
	result, err := online(newIPCClient(base), ctx)
	if !ipc.IsDaemonUnavailable(err) {
		return result, err
	}
	path := stateDBPath(base)
	if !write {
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			return offline(ctx, base, nil)
		} else if err != nil {
			return result, err
		}
	}
	st, err := store.Open(path)
	if err != nil {
		return result, err
	}
	defer st.Close()
	effective, err := settings.Load(ctx, base, st)
	if err != nil {
		return result, err
	}
	return offline(ctx, effective.Config, st)
}

func editTemplateBody(cmd *cobra.Command, starter string) (string, error) {
	editor := os.Getenv("VISUAL")
	if editor == "" {
		editor = os.Getenv("EDITOR")
	}
	if editor == "" {
		editor = "nvim"
	}
	file, err := os.CreateTemp("", "deardev-template-*.tmpl")
	if err != nil {
		return "", err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.WriteString(starter)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return "", err
	}
	process := exec.CommandContext(cmd.Context(), "sh", "-c", editor+` "$1"`, "--", file.Name())
	process.Stdin = cmd.InOrStdin()
	process.Stdout = cmd.OutOrStdout()
	process.Stderr = cmd.ErrOrStderr()
	if err := process.Run(); err != nil {
		return "", fmt.Errorf("editor exited: %w", err)
	}
	body, err := os.ReadFile(file.Name())
	return string(body), err
}
