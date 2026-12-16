package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/settings"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func stateDBPath(cfg *config.Config) string {
	return filepath.Join(cfg.DataDir, "state.db")
}

func loadEffectiveConfig(ctx context.Context) (*config.Config, error) {
	base, err := config.LoadBase(cfgPath)
	if err != nil {
		return nil, err
	}
	effective, err := loadEffective(ctx, base)
	return effective.Config, err
}

func loadOperationConfig(ctx context.Context) (*config.Config, error) {
	base, err := config.LoadBase(cfgPath)
	if err != nil {
		return nil, err
	}
	show, err := newIPCClient(base).ConfigShow(ctx, false)
	if err == nil {
		if show.OperationSettings == nil {
			return nil, errors.New("daemon did not provide effective operation settings")
		}
		base.Docs = show.OperationSettings.Docs
		base.Repos = show.OperationSettings.Repos
		base.Forgejo.TriggerLabel = show.OperationSettings.TriggerLabel
		return base, nil
	}
	if !ipc.IsDaemonUnavailable(err) {
		return nil, err
	}
	effective, err := loadEffective(ctx, base)
	return effective.Config, err
}

func loadEffective(ctx context.Context, base *config.Config) (settings.Effective, error) {
	path := stateDBPath(base)
	if _, err := os.Stat(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return settings.Load(ctx, base, nil)
		}
		return settings.Effective{}, err
	}
	st, err := store.Open(path)
	if err != nil {
		return settings.Effective{}, err
	}
	defer st.Close()
	return settings.Load(ctx, base, st)
}

func readSettings[T any](cmd *cobra.Command, online func(context.Context, *ipc.Client) (T, error), offline func(settings.Effective) (T, error)) (T, error) {
	base, err := config.LoadBase(cfgPath)
	if err != nil {
		var zero T
		return zero, err
	}
	ctx := cmd.Context()
	result, err := online(ctx, newIPCClient(base))
	if !ipc.IsDaemonUnavailable(err) {
		return result, err
	}
	effective, err := loadEffective(ctx, base)
	if err != nil {
		return result, err
	}
	return offline(effective)
}

func editSettings[T any](cmd *cobra.Command, req T, online func(*ipc.Client, context.Context, T) (*ipc.ActionResponse, error), offline func(context.Context, *config.Config, *store.Store, T) (settings.Effective, error)) error {
	base, err := config.LoadBase(cfgPath)
	if err != nil {
		return err
	}
	ctx := cmd.Context()
	resp, err := online(newIPCClient(base), ctx, req)
	if err == nil {
		cmd.Println(resp.Message)
		return nil
	}
	if !ipc.IsDaemonUnavailable(err) {
		return err
	}
	st, err := store.Open(stateDBPath(base))
	if err != nil {
		return err
	}
	defer st.Close()
	if _, err := offline(ctx, base, st, req); err != nil {
		return err
	}
	cmd.Println("Saved to state.db. Changes will apply on next daemon start.")
	return nil
}

func newConfigCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "config", Short: "View and change effective configuration"}
	var onlyOverrides, asJSON bool
	show := &cobra.Command{
		Use: "show", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := readSettings(cmd,
				func(ctx context.Context, c *ipc.Client) (*ipc.ConfigShowResponse, error) {
					return c.ConfigShow(ctx, onlyOverrides)
				},
				func(e settings.Effective) (*ipc.ConfigShowResponse, error) {
					return &ipc.ConfigShowResponse{Entries: config.EffectiveEntries(e.Config, e.Meta, onlyOverrides)}, nil
				})
			if err != nil {
				return err
			}
			if asJSON {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(resp.Entries)
			}
			for _, entry := range resp.Entries {
				printConfigEntry(cmd, entry)
			}
			return nil
		},
	}
	show.Flags().BoolVar(&onlyOverrides, "overrides", false, "show SQLite overrides")
	show.Flags().BoolVar(&asJSON, "json", false, "output JSON")
	cmd.AddCommand(show,
		&cobra.Command{
			Use: "get <key>", Args: cobra.ExactArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				entry, err := readSettings(cmd,
					func(ctx context.Context, c *ipc.Client) (*config.ConfigEntry, error) {
						return c.ConfigGet(ctx, args[0])
					},
					func(e settings.Effective) (*config.ConfigEntry, error) { return e.ConfigGet(args[0]) })
				if err != nil {
					return err
				}
				printConfigEntry(cmd, *entry)
				return nil
			},
		},
		&cobra.Command{
			Use: "set <key> <value>", Args: cobra.ExactArgs(2),
			RunE: func(cmd *cobra.Command, args []string) error {
				return editSettings(cmd, ipc.ConfigSetRequest{Key: args[0], Value: args[1]}, (*ipc.Client).ConfigSet, settings.SetConfig)
			},
		},
		&cobra.Command{
			Use: "unset <key>", Args: cobra.ExactArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				return editSettings(cmd, ipc.ConfigKeyRequest{Key: args[0]}, (*ipc.Client).ConfigUnset, settings.UnsetConfig)
			},
		},
		&cobra.Command{
			Use: "keys", Args: cobra.NoArgs,
			RunE: func(cmd *cobra.Command, _ []string) error {
				w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
				for _, spec := range config.ListOverrideKeys() {
					fmt.Fprintf(w, "%s\t%s\t%s\n", spec.Key, spec.Type, spec.Description)
				}
				return w.Flush()
			},
		},
		&cobra.Command{
			Use: "reload", Args: cobra.NoArgs,
			RunE: func(cmd *cobra.Command, _ []string) error {
				cfg, err := config.LoadBase(cfgPath)
				if err != nil {
					return err
				}
				resp, err := newIPCClient(cfg).ConfigReload(cmd.Context())
				if err != nil {
					return err
				}
				cmd.Println(resp.Message)
				return nil
			},
		},
		&cobra.Command{
			Use: "path", Args: cobra.NoArgs,
			RunE: func(cmd *cobra.Command, _ []string) error {
				cfg, err := config.LoadBase(cfgPath)
				if err != nil {
					return err
				}
				path, err := config.ResolveConfigPathStrict(cfgPath)
				if err != nil {
					return err
				}
				fmt.Fprintln(cmd.OutOrStdout(), path)
				fmt.Fprintln(cmd.OutOrStdout(), stateDBPath(cfg))
				return nil
			},
		},
	)
	return cmd
}

func printConfigEntry(cmd *cobra.Command, entry config.ConfigEntry) {
	fmt.Fprintf(cmd.OutOrStdout(), "%s = %q [%s]\n", entry.Key, entry.Value, entry.Source)
}

func newRepoCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "repo", Short: "Manage tracked repositories"}
	var asJSON bool
	list := &cobra.Command{
		Use: "list", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := readSettings(cmd,
				func(ctx context.Context, c *ipc.Client) (*ipc.RepoListResponse, error) { return c.RepoList(ctx) },
				func(e settings.Effective) (*ipc.RepoListResponse, error) { return e.RepoList(), nil })
			if err != nil {
				return err
			}
			if asJSON {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(resp.Repos)
			}
			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			fmt.Fprintln(w, "ALIAS\tNAME\tLOCAL PATH\tAGENT\tPROMPT TEMPLATE\tSOURCE")
			for _, r := range resp.Repos {
				fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%q\t[%s]\n", r.Alias, r.Name, r.LocalPath, r.DefaultAgent, r.PromptTemplate, r.Source)
			}
			return w.Flush()
		},
	}
	list.Flags().BoolVar(&asJSON, "json", false, "output JSON")
	add := &cobra.Command{
		Use: "add <owner/repo>", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			fields, err := repoFields(cmd)
			if err != nil {
				return err
			}
			req := ipc.RepoAddRequest{Name: args[0], RepoFields: fields}
			return editSettings(cmd, req, (*ipc.Client).RepoAdd, settings.AddRepo)
		},
	}
	set := &cobra.Command{
		Use: "set <target>", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			fields, err := repoFields(cmd)
			if err != nil {
				return err
			}
			req := ipc.RepoSetRequest{Target: args[0], RepoFields: fields}
			return editSettings(cmd, req, (*ipc.Client).RepoSet, settings.SetRepo)
		},
	}
	for _, c := range []*cobra.Command{add, set} {
		f := c.Flags()
		f.String("alias", "", "repository alias")
		f.String("path", "", "local checkout path")
		f.String("base", "", "default base branch")
		f.String("agent", "", "default coding agent")
		f.String("branch-prefix", "", "task branch prefix")
		f.String("prompt-template", "", "prompt template or preset")
		f.String("bootstrap-cmd", "", "worktree setup command")
		f.Bool("auto-shutdown", false, "allow task-triggered shutdown")
		f.Bool("auto-create-pr", true, "open pull requests automatically")
	}
	_ = add.MarkFlagRequired("path")
	cmd.AddCommand(list, add, set,
		&cobra.Command{
			Use: "remove <target>", Args: cobra.ExactArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				return editSettings(cmd, ipc.RepoTargetRequest{Target: args[0]}, (*ipc.Client).RepoRemove, settings.RemoveRepo)
			},
		},
		&cobra.Command{
			Use: "reset <target>", Args: cobra.ExactArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				return editSettings(cmd, ipc.RepoTargetRequest{Target: args[0]}, (*ipc.Client).RepoReset, settings.ResetRepo)
			},
		},
	)
	return cmd
}

func repoFields(cmd *cobra.Command) (ipc.RepoFields, error) {
	flags := cmd.Flags()
	text := func(name string) *string {
		if !flags.Changed(name) {
			return nil
		}
		value, _ := flags.GetString(name)
		return &value
	}
	boolean := func(name string) *bool {
		if !flags.Changed(name) {
			return nil
		}
		value, _ := flags.GetBool(name)
		return &value
	}
	path := text("path")
	if path != nil {
		expanded, err := config.ExpandAbsPathStrict(*path)
		if err != nil {
			return ipc.RepoFields{}, fmt.Errorf("--path: %w", err)
		}
		*path = expanded
	}
	return ipc.RepoFields{
		Alias: text("alias"), LocalPath: path, DefaultBase: text("base"),
		DefaultAgent: text("agent"), BranchPrefix: text("branch-prefix"), PromptTemplate: text("prompt-template"),
		BootstrapCmd: text("bootstrap-cmd"), AutoShutdown: boolean("auto-shutdown"), AutoCreatePR: boolean("auto-create-pr"),
	}, nil
}
