package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"craft.lomia.uk/CarbonC/deardev/internal/adapters"
	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/docs"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/orchestrator"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/skill"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

var (
	version = "0.1.0"
	cfgPath string
)

func main() {
	if err := newRootCmd().Execute(); err != nil {
		var exit commandExit
		if errors.As(err, &exit) {
			if exit.message != "" {
				fmt.Fprintln(os.Stderr, exit.message)
			}
			os.Exit(exit.code)
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newRootCmd() *cobra.Command {
	rootCmd := &cobra.Command{
		Use:              "deardev",
		Short:            "Clean Forgejo-driven AI coding workflow CLI and daemon",
		Long:             "deardev connects Forgejo issues/PRs, Google Docs (via rclone), isolated git worktrees, " + runner.FormatDriverList("/") + " runners, Matrix ops notifications/commands, and activity-aware safe shutdown.",
		Version:          version,
		SilenceUsage:     true,
		SilenceErrors:    true,
		TraverseChildren: true,
	}

	rootCmd.PersistentFlags().StringVarP(&cfgPath, "config", "c", config.DefaultConfigPath(), "path to deardev config.toml")

	rootCmd.AddCommand(
		newDaemonCmd(),
		newStatusCmd(),
		newLogsCmd(),
		newRunCmd(),
		newNewCmd(),
		newFreshCmd(),
		newAppendCmd(),
		newSteerCmd(),
		newStopCmd(),
		newCleanupCmd(),
		newGCCmd(),
		newDocCmd(),
		newIssueCmd(),
		newShutdownCmd(),
		newDoctorCmd(),
		newMXCmd(),
		newFJCmd(),
		newFJAPICmd(),
		newFJDownloadCmd(),
		newSkillCmd(),
	)

	return rootCmd
}

func loadConfig() (*config.Config, error) {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return nil, fmt.Errorf("load config %s: %w", cfgPath, err)
	}
	return cfg, nil
}

func stateDBPath(cfg *config.Config) string {
	return filepath.Join(cfg.DataDir, "state.db")
}

func newIPCClient(cfg *config.Config) *ipc.Client {
	return ipc.NewClient(cfg.SocketPath)
}

func newDaemonCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "daemon",
		Short: "Start the background deardev daemon",
		RunE: func(cmd *cobra.Command, args []string) error {
			path, err := config.ResolveConfigPathStrict(cfgPath)
			if err != nil {
				return fmt.Errorf("config path: %w", err)
			}
			cfg, err := config.Load(path)
			if err != nil {
				return err
			}

			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			return orchestrator.WithDaemonLock(ctx, cfg.DataDir, func(ctx context.Context) error {
				dbPath := stateDBPath(cfg)
				st, err := store.Open(dbPath)
				if err != nil {
					return fmt.Errorf("open state db: %w", err)
				}
				defer st.Close()

				var fjClient *forgejo.Client
				if strings.TrimSpace(cfg.Forgejo.URL) != "" {
					tok, err := cfg.ForgejoToken()
					if err != nil {
						return fmt.Errorf("resolve forgejo token: %w", err)
					}
					fjClient = forgejo.NewClient(cfg.Forgejo.URL, tok)
				}

				var mxClient *matrix.Client
				if cfg.Matrix.Enabled {
					tok, err := cfg.MatrixToken()
					if err != nil {
						return fmt.Errorf("resolve matrix token: %w", err)
					}
					mxClient = matrix.NewClient(cfg.Matrix.HomeserverURL, tok, cfg.Matrix.RoomID, cfg.Matrix.AllowedUsers)
				}

				logger := log.New(os.Stderr, "[deardev] ", log.LstdFlags)
				orch, err := orchestrator.New(orchestrator.Options{
					Config:     cfg,
					ConfigPath: path,
					Store:      st,
					Forgejo:    fjClient,
					Matrix:     mxClient,
					Logger:     logger,
				})
				if err != nil {
					return err
				}

				logger.Printf("deardev daemon v%s starting", version)
				return orch.Run(ctx)
			})
		},
	}
}

func newStatusCmd() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show tasks, standalone connections, and power guard status",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			st, err := newIPCClient(cfg).Status(ctx)
			if err != nil {
				return fmt.Errorf("query daemon status (is `deardev daemon` running?): %w", err)
			}
			if asJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(st)
			}

			out := cmd.OutOrStdout()
			for _, group := range []struct {
				label string
				tasks []*store.Task
			}{{"Active", st.ActiveTasks}, {"Waiting", st.WaitingTasks}, {"Recent", st.RecentTasks}} {
				fmt.Fprintf(out, "%s tasks (%d)\n", group.label, len(group.tasks))
				for _, task := range group.tasks {
					target := task.Repo
					if task.IssueNumber > 0 {
						target += fmt.Sprintf("#%d", task.IssueNumber)
					}
					fmt.Fprintf(out, "  #%-4d %-24s %-8s %-10s %s  %s\n",
						task.ShortID, task.ID, task.Status, task.Agent, target, task.IssueTitle)
				}
			}
			fmt.Fprintf(out, "Connections (%d)\n", len(st.Connections))
			for _, connection := range st.Connections {
				fmt.Fprintln(out, "  "+mxStatusLine(connection))
			}
			fmt.Fprintf(out, "\nSystem: %s\n", st.ActivitySummary)
			switch {
			case st.ShutdownPending:
				fmt.Fprintf(out, "Power: shutdown in %ds (run deardev shutdown --cancel to abort)\n", st.ShutdownRemainingSec)
			case st.ShutdownWhenIdle:
				fmt.Fprintln(out, "Power: shutdown armed when idle")
			default:
				fmt.Fprintln(out, "Power: no shutdown pending")
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "output status as JSON")
	return cmd
}

func newLogsCmd() *cobra.Command {
	var lines int
	var follow bool
	cmd := &cobra.Command{
		Use:   "logs <task-id>",
		Short: "Show or follow logs for a task",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			resp, err := newIPCClient(cfg).TaskLogs(ctx, args[0], lines)
			if err != nil {
				return err
			}
			for _, line := range resp.Lines {
				fmt.Println(line)
			}
			if !follow || resp.LogPath == "" {
				return nil
			}
			return followFile(resp.LogPath)
		},
	}
	cmd.Flags().IntVarP(&lines, "lines", "n", 50, "number of trailing lines to show")
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "follow log file output")
	return cmd
}

func followFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	buf := make([]byte, 4096)
	ticker := time.NewTicker(300 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			for {
				n, err := f.Read(buf)
				if n > 0 {
					_, _ = os.Stdout.Write(buf[:n])
				}
				if errors.Is(err, io.EOF) || n == 0 {
					break
				}
				if err != nil {
					return err
				}
			}
		}
	}
}

func newRunCmd() *cobra.Command {
	var agent, model, note, noteFile string
	var autoShutdown bool
	cmd := &cobra.Command{
		Use:   "run <repo#issue | forgejo-issue-url>",
		Short: "Dispatch an open Forgejo issue to an agent",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dispatchNote := note
			if cmd.Flags().Changed("note-file") {
				var body []byte
				var err error
				if noteFile == "-" {
					body, err = io.ReadAll(cmd.InOrStdin())
				} else {
					body, err = os.ReadFile(noteFile)
				}
				if err != nil {
					return fmt.Errorf("read dispatch note: %w", err)
				}
				dispatchNote = string(body)
			}
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			parsed, err := forgejo.ParseIssueTarget(args[0])
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()

			resp, err := newIPCClient(cfg).RunTask(ctx, ipc.RunTaskRequest{
				Repo:         parsed.Repo,
				IssueNumber:  parsed.IssueNumber,
				Agent:        agent,
				Model:        model,
				Note:         parsed.NoteWithCommentFocus(dispatchNote),
				AutoShutdown: autoShutdown,
			})
			if err != nil {
				return err
			}
			fmt.Println(resp.Message)
			return nil
		},
	}
	cmd.Flags().StringVar(&agent, "agent", "", "override agent runner ("+runner.FormatDriverList("|")+")")
	cmd.Flags().StringVar(&model, "model", "", "override model name")
	cmd.Flags().BoolVar(&autoShutdown, "auto-shutdown", false, "allow agent-initiated shutdown for this task")
	cmd.Flags().StringVar(&note, "note", "", "dispatch guidance")
	cmd.Flags().StringVar(&noteFile, "note-file", "", "read dispatch guidance from a file or stdin (-)")
	cmd.MarkFlagsMutuallyExclusive("note", "note-file")
	return cmd
}

func newNewCmd() *cobra.Command {
	var agent, model string
	var autoShutdown bool
	cmd := &cobra.Command{
		Use:   "new <repo> <goal...>",
		Short: "Start a freeform task in a managed repository",
		Args:  cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.NewTask(cmd.Context(), ipc.NewTaskRequest{
				Repo: args[0], Goal: strings.Join(args[1:], " "), Agent: agent, Model: model, AutoShutdown: autoShutdown,
			})
			if err == nil {
				fmt.Fprintln(cmd.OutOrStdout(), resp.Message)
			}
			return err
		},
	}
	cmd.Flags().StringVar(&agent, "agent", "", "override agent runner")
	cmd.Flags().StringVar(&model, "model", "", "override model name")
	cmd.Flags().BoolVar(&autoShutdown, "auto-shutdown", false, "arm safe shutdown after successful completion")
	return cmd
}

func newFreshCmd() *cobra.Command {
	var agent, model string
	cmd := &cobra.Command{
		Use:   "fresh <task-id> [note...]",
		Short: "Start a fresh agent session in the existing worktree",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.FreshTask(cmd.Context(), args[0], ipc.FreshRequest{
				Agent: agent, Model: model, Note: strings.Join(args[1:], " "),
			})
			if err == nil {
				fmt.Fprintln(cmd.OutOrStdout(), resp.Message)
			}
			return err
		},
	}
	cmd.Flags().StringVar(&agent, "agent", "", "switch agent runner")
	cmd.Flags().StringVar(&model, "model", "", "override model name")
	return cmd
}

func newAppendCmd() *cobra.Command {
	var afterTurn bool
	cmd := &cobra.Command{
		Use:   "append <task-id> <message...>",
		Short: "Inject a follow-up instruction immediately (or queue with --after-turn)",
		Args:  cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			resp, err := newIPCClient(cfg).AppendTask(ctx, args[0], ipc.SupplementRequest{
				Content:   strings.Join(args[1:], " "),
				AfterTurn: afterTurn,
			})
			if err != nil {
				return err
			}
			fmt.Println(resp.Message)
			return nil
		},
	}
	cmd.Flags().BoolVar(&afterTurn, "after-turn", false, "wait for the current turn to finish before feeding the supplement")
	return cmd
}

func newSteerCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "steer <task-id> <message...>",
		Short: "Gracefully interrupt the current turn and resume immediately with a new instruction",
		Args:  cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			resp, err := newIPCClient(cfg).SteerTask(ctx, args[0], strings.Join(args[1:], " "))
			if err != nil {
				return err
			}
			fmt.Println(resp.Message)
			return nil
		},
	}
}

func newStopCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "stop <task-id>",
		Short: "Stop a running task while preserving its worktree and session",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			resp, err := newIPCClient(cfg).StopTask(ctx, args[0])
			if err != nil {
				return err
			}
			fmt.Println(resp.Message)
			return nil
		},
	}
}

func newCleanupCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "clean <task-id>",
		Aliases: []string{"cleanup"},
		Short:   "Remove the local worktree and artifacts for a finished task",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			resp, err := newIPCClient(cfg).CleanupTask(ctx, args[0])
			if err != nil {
				return err
			}
			fmt.Println(resp.Message)
			return nil
		},
	}
}

func newDocCmd() *cobra.Command {
	docCmd := &cobra.Command{
		Use:   "doc",
		Short: "Google Drive / rclone document helpers",
	}

	var outPath string
	var remote string
	pullCmd := &cobra.Command{
		Use:   "pull <google-doc-url | gdrive:path>",
		Short: "Export a Google Doc or Drive file as Markdown via rclone",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			auth := agentAuth()
			if auth.TaskID != "" && auth.TaskToken != "" {
				if remote != "" {
					return errors.New("--remote is only available for standalone document pulls")
				}
				client, err := daemonClient()
				if err != nil {
					return err
				}
				resp, err := client.ToolDocPull(cmd.Context(), auth, ipc.ToolDocPullRequest{Ref: args[0], OutputPath: outPath})
				if err == nil {
					fmt.Fprintln(cmd.OutOrStdout(), resp.Path)
				}
				return err
			}

			opts := docs.DefaultFetcherOptions()
			if cfg, err := loadConfig(); err == nil {
				opts = cfg.Docs.FetcherOptions()
			} else if cmd.Flags().Changed("config") || !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("load config %s: %w", cfgPath, err)
			}
			if remote != "" {
				opts.GDriveRemote = remote
			}
			fetcher := docs.NewFetcherWithOptions(opts)
			ctx := cmd.Context()

			finalPath, err := fetcher.PullSingle(ctx, args[0], outPath)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Exported: %s\n", finalPath)
			return nil
		},
	}
	pullCmd.Flags().StringVarP(&outPath, "out", "o", "", "output file or directory path")
	pullCmd.Flags().StringVar(&remote, "remote", "", "override rclone Google Drive remote name")
	docCmd.AddCommand(pullCmd)
	return docCmd
}

func newIssueCmd() *cobra.Command {
	issueCmd := &cobra.Command{
		Use:   "issue",
		Short: "Create clean Forgejo issues from your editor",
	}

	var repoQuery, title string
	var withAI bool
	newCmd := &cobra.Command{
		Use:   "new",
		Short: "Draft a clean Forgejo issue in $EDITOR and submit it",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			if repoQuery == "" {
				if len(cfg.Repos) == 1 {
					repoQuery = cfg.Repos[0].Name
				} else {
					return errors.New("--repo is required when multiple repositories are configured")
				}
			}
			repoCfg, ok := cfg.ResolveRepo(repoQuery)
			if !ok {
				return fmt.Errorf("repository %q not found in config", repoQuery)
			}
			parts := strings.Split(repoCfg.Name, "/")
			if len(parts) != 2 {
				return fmt.Errorf("invalid repository name %q", repoCfg.Name)
			}
			tok, err := cfg.ForgejoToken()
			if err != nil {
				return fmt.Errorf("resolve forgejo token: %w", err)
			}

			draftTitle, draftBody, err := editIssueInEditor(cmd.Context(), title)
			if err != nil {
				return err
			}
			if strings.TrimSpace(draftTitle) == "" {
				return errors.New("aborted: issue title is empty")
			}

			var labels []string
			if withAI && cfg.Forgejo.TriggerLabel != "" {
				labels = append(labels, cfg.Forgejo.TriggerLabel)
			}

			fj := forgejo.NewClient(cfg.Forgejo.URL, tok)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			created, err := fj.CreateIssue(ctx, parts[0], parts[1], draftTitle, draftBody, labels)
			if err != nil {
				return fmt.Errorf("create forgejo issue: %w", err)
			}
			fmt.Printf("Created %s#%d: %s\n", repoCfg.Name, created.Number, created.HTMLURL)
			return nil
		},
	}
	newCmd.Flags().StringVarP(&repoQuery, "repo", "r", "", "target repository alias or owner/repo")
	newCmd.Flags().StringVarP(&title, "title", "t", "", "initial issue title")
	newCmd.Flags().BoolVar(&withAI, "ai", false, "attach trigger label to dispatch immediately")
	issueCmd.AddCommand(newCmd)
	return issueCmd
}

func editIssueInEditor(ctx context.Context, initialTitle string) (string, string, error) {
	tmp, err := os.CreateTemp("", "deardev-issue-*.md")
	if err != nil {
		return "", "", err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)

	template := fmt.Sprintf("# %s\n\n<!-- First line (# Title) becomes the Forgejo issue title. Lines starting with <!-- are stripped. -->\n\n", initialTitle)
	_, writeErr := tmp.WriteString(template)
	if err := errors.Join(writeErr, tmp.Close()); err != nil {
		return "", "", err
	}
	if err := runEditor(ctx, os.Stdin, os.Stdout, os.Stderr, tmpPath); err != nil {
		return "", "", err
	}

	raw, err := os.ReadFile(tmpPath)
	if err != nil {
		return "", "", err
	}
	var title string
	var titleSeen bool
	var inComment bool
	var bodyLines []string
	for _, line := range strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n") {
		trimmed := strings.TrimSpace(line)
		if inComment {
			if strings.Contains(trimmed, "-->") {
				inComment = false
			}
			continue
		}
		if strings.HasPrefix(trimmed, "<!--") {
			if !strings.Contains(trimmed, "-->") {
				inComment = true
			}
			continue
		}
		if !titleSeen {
			if trimmed == "" {
				continue
			}
			if trimmed == "#" {
				titleSeen = true
				continue
			}

			if rest, ok := strings.CutPrefix(trimmed, "# "); ok {
				title = strings.TrimSpace(rest)
				titleSeen = true
				continue
			}

			titleSeen = true
		}
		bodyLines = append(bodyLines, line)
	}
	return title, strings.TrimSpace(strings.Join(bodyLines, "\n")), nil
}

func newShutdownCmd() *cobra.Command {
	var whenIdle, cancelFlag, dryRun, force bool
	var fromTask, fromConnection, connectionToken, afterTask string
	cmd := &cobra.Command{
		Use:   "shutdown",
		Args:  cobra.NoArgs,
		Short: "Check machine activity and safely power off, or arm shutdown after active work",
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("connection-token") && !cmd.Flags().Changed("from-connection") {
				return errors.New("--connection-token requires --from-connection")
			}
			if cmd.Flags().Changed("from-connection") {
				if hasManagedTaskEnv() {
					return errors.New("--from-connection is only available in standalone mode")
				}
				fromConnection = strings.TrimSpace(fromConnection)
				if !ipc.ValidMXConnectionID(fromConnection) {
					return errors.New("--from-connection requires the connection ID printed by mx connect")
				}
				if !cmd.Flags().Changed("connection-token") {
					connectionToken = os.Getenv("DEARDEV_CONNECTION_TOKEN")
				}
				connectionToken = strings.TrimSpace(connectionToken)
				if !ipc.ValidMXConnectionID(connectionToken) {
					return errors.New("--from-connection requires a shutdown token from mx connect --json (pass --connection-token or set DEARDEV_CONNECTION_TOKEN)")
				}
			}
			client, err := daemonClient()
			if err != nil {
				return err
			}
			auth := agentAuth()
			taskID := fromTask
			if taskID == "" {
				taskID = auth.TaskID
				if taskID != "" && auth.TaskToken == "" {
					return ipc.ErrUnauthorized
				}
			}
			req := ipc.ShutdownRequest{
				WhenIdle:        whenIdle,
				Cancel:          cancelFlag,
				DryRun:          dryRun,
				Force:           force,
				FromTask:        taskID,
				FromConnection:  fromConnection,
				ConnectionToken: connectionToken,
				TaskToken:       auth.TaskToken,
				AfterTask:       afterTask,
				CallerPID:       os.Getpid(),
				Source:          "cli",
			}
			if taskID != "" {
				req.Source = "agent:" + taskID
			}

			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()

			// Try talking to running daemon first.
			resp, err := client.Shutdown(ctx, req)
			if err == nil {
				fmt.Fprintln(cmd.OutOrStdout(), resp.Message)
				for _, r := range resp.Reasons {
					fmt.Fprintf(cmd.OutOrStdout(), "  - %s\n", r)
				}
				if (!resp.Accepted || (resp.Busy && !resp.ArmedWhenIdle)) && !dryRun {
					return errors.New("shutdown was not accepted")
				}
				return nil
			}

			// Only fall back to standalone mode when no daemon is listening on the socket.
			// Never bypass a running daemon on HTTP errors or timeouts.
			if !ipc.IsDaemonUnavailable(err) || whenIdle || cancelFlag || taskID != "" ||
				auth.TaskToken != "" || afterTask != "" || fromConnection != "" {
				return fmt.Errorf("deardev daemon shutdown request: %w", err)
			}

			cfg, err := loadConfig()
			if err != nil {
				return err
			}

			if !config.BoolVal(cfg.Power.Enabled, true) && !dryRun {
				return errors.New("power guard is disabled in config")
			}

			powerOpts := power.OptionsFromConfig(cfg.Power)
			guard := power.NewGuard(powerOpts, nil, nil)
			guard.UpdateOptions(powerOpts)

			if dryRun {
				report := guard.CheckActivity(ctx, "", os.Getpid())
				if report.Idle {
					fmt.Println("Idle: machine is safe to shut down.")
				} else {
					fmt.Println("Busy: shutdown would be blocked:")
					for _, r := range report.Reasons {
						fmt.Fprintf(cmd.OutOrStdout(), "  - %s\n", r)
					}
				}
				return nil
			}

			report := guard.CheckActivity(ctx, "", os.Getpid())
			if !force && !report.Idle {
				fmt.Println("Shutdown blocked:")
				for _, r := range report.Reasons {
					fmt.Fprintf(cmd.OutOrStdout(), "  - %s\n", r)
				}
				return errors.New("machine is busy")
			}

			grace := cfg.Power.GracePeriod.Std()
			fmt.Printf("Machine is idle. Powering off in %s (Ctrl-C to cancel)...\n", grace)
			sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			select {
			case <-sigCtx.Done():
				fmt.Println("Shutdown cancelled.")
				return nil
			case <-time.After(grace):
			}

			if !force {
				recheck := guard.CheckActivity(context.Background(), "", os.Getpid())
				if !recheck.Idle {
					fmt.Println("Shutdown aborted after grace period; activity detected:")
					for _, r := range recheck.Reasons {
						fmt.Fprintf(cmd.OutOrStdout(), "  - %s\n", r)
					}
					return errors.New("machine became busy during grace period")
				}
			}

			powerCmd := cfg.Power.PoweroffCmd
			if powerCmd == "" {
				powerCmd = "systemctl poweroff"
			}
			return exec.Command("sh", "-c", powerCmd).Run()
		},
	}
	cmd.Flags().BoolVar(&whenIdle, "when-idle", false, "arm daemon to power off once all tasks finish and machine is idle")
	cmd.Flags().BoolVar(&cancelFlag, "cancel", false, "cancel a pending shutdown countdown or when-idle latch")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "check activity without shutting down")
	cmd.Flags().BoolVar(&force, "force", false, "bypass activity checks")
	cmd.Flags().StringVar(&fromTask, "from-task", "", "task ID when invoked by an AI agent")
	cmd.Flags().StringVar(&fromConnection, "from-connection", "", "standalone connection ID to arm shutdown after mx done")
	cmd.Flags().StringVar(&connectionToken, "connection-token", "", "shutdown token from mx connect --json (defaults to DEARDEV_CONNECTION_TOKEN)")
	cmd.Flags().StringVar(&afterTask, "after", "", "arm safe shutdown after a task or standalone connection finishes")
	for _, flag := range []string{"from-task", "force", "cancel", "dry-run", "after", "when-idle"} {
		cmd.MarkFlagsMutuallyExclusive("from-connection", flag)
	}
	cmd.MarkFlagsMutuallyExclusive("cancel", "when-idle", "dry-run", "force", "after")
	cmd.MarkFlagsMutuallyExclusive("dry-run", "when-idle", "force", "after")
	cmd.MarkFlagsMutuallyExclusive("force", "when-idle", "after")
	cmd.MarkFlagsMutuallyExclusive("when-idle", "after")
	return cmd
}

func newDoctorCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "doctor",
		Short: "Verify local tools, configuration, Forgejo, Matrix, rclone, and power readiness",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			check := func(name string, ok bool, detail string) {
				badge := "OK  "
				if !ok {
					badge = "WARN"
				}
				fmt.Fprintf(cmd.OutOrStdout(), "[%s] %-16s %s\n", badge, name, detail)
			}

			cfg, cfgErr := loadConfig()
			if cfgErr != nil {
				check("on-disk config", false, fmt.Sprintf("%s (%v)", cfgPath, cfgErr))
			} else {
				check("on-disk config", true, fmt.Sprintf("%s (%d repos)", cfgPath, len(cfg.Repos)))
			}

			rcloneBin, fjBin := "rclone", "fj"
			if cfgErr == nil {
				rcloneBin, fjBin = cfg.Docs.RcloneBin, cfg.Forgejo.FJBin
			}
			for _, tool := range []struct{ label, bin string }{{"git", "git"}, {"rclone", rcloneBin}, {"fj", fjBin}} {
				if p, err := exec.LookPath(tool.bin); err == nil {
					check(tool.label, true, p)
				} else {
					check(tool.label, false, fmt.Sprintf("%s (%v)", tool.bin, err))
				}
			}

			if cfgErr == nil {
				fj := cfg.Forgejo
				fjCtx := childenv.WithSecrets(ctx, fj.TokenEnv, cfg.Matrix.AccessTokenEnv)
				identity, err := forgejo.RunFJ(fjCtx, forgejo.FJExecOptions{
					Bin: fj.FJBin, Args: []string{"whoami"}, FallbackHost: cfg.ForgejoHost(),
					DataDir: fj.FJDataDir, Timeout: 5 * time.Second,
				})
				switch {
				case err != nil:
					check("fj auth", false, err.Error())
				case identity.ExitCode != 0:
					check("fj auth", false, fmt.Sprintf("fj whoami exited with status %d", identity.ExitCode))
				default:
					check("fj auth", true, strings.TrimSpace(identity.Stdout))
				}
			}

			if client, err := daemonClient(); err != nil {
				check("daemon", false, err.Error())
			} else if _, err := client.Status(ctx); err != nil {
				check("daemon", false, err.Error())
			} else {
				check("daemon", true, "socket reachable")
			}

			if info, err := power.CheckPoweroffPermission(ctx); err == nil {
				check("power", true, info)
			} else {
				check("power", false, err.Error())
			}

			if home, err := os.UserHomeDir(); err != nil {
				check("skill", false, err.Error())
			} else {
				installed, missing := skill.CheckInstalled(home)
				for _, target := range installed {
					check("skill "+target.Name, true, target.Dir)
				}
				for _, target := range missing {
					check("skill "+target.Name, false, target.Dir)
				}
				mxInstalled, mxMissing := adapters.CheckInstalled(home)
				for _, target := range mxInstalled {
					check("mx "+target.Name, true, target.Path)
				}
				for _, target := range mxMissing {
					check("mx "+target.Name, false, target.Path)
				}
			}

			if cfgErr != nil {
				return cfgErr
			}

			for _, name := range runner.DriverNames() {
				bin, ok := cfg.Runners[name]["bin"].(string)
				if !ok || strings.TrimSpace(bin) == "" {
					check(name, false, "configured bin must be a non-blank string")
					continue
				}
				if path, err := exec.LookPath(bin); err == nil {
					check(name, true, path)
				} else {
					check(name, false, fmt.Sprintf("%s (%v)", bin, err))
				}
			}

			// Check rclone remote if configured (exact line match).
			if cfg.Docs.GDriveRemote != "" {
				out, err := exec.CommandContext(ctx, cfg.Docs.RcloneBin, "listremotes").Output()
				if err != nil {
					check("rclone remote", false, err.Error())
				} else {
					want := cfg.Docs.GDriveRemote + ":"
					found := false
					for _, line := range strings.Split(string(out), "\n") {
						if strings.TrimSpace(line) == want {
							found = true
							break
						}
					}
					if found {
						check("rclone remote", true, want+" configured")
					} else {
						check("rclone remote", false, fmt.Sprintf("%s not listed in `rclone listremotes`", want))
					}
				}
			}

			for _, repo := range cfg.Repos {
				if repo.LocalPath == "" {
					continue
				}
				label := "git:" + repo.Name
				info, err := os.Stat(repo.LocalPath)
				if err != nil {
					check(label, false, err.Error())
					continue
				}
				if !info.IsDir() {
					check(label, false, repo.LocalPath+" is not a directory")
					continue
				}
				gitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				output, err := exec.CommandContext(gitCtx, "git", "-C", repo.LocalPath, "ls-remote", "--exit-code", "origin", "HEAD").CombinedOutput()
				cancel()
				if err != nil {
					check(label, false, fmt.Sprintf("git ls-remote origin HEAD: %v %s", err, strings.TrimSpace(string(output))))
				} else {
					check(label, true, "origin HEAD reachable")
				}
			}

			if cfg.Forgejo.URL != "" {
				tok, err := cfg.ForgejoToken()
				if err != nil {
					check("forgejo", false, err.Error())
				} else {
					client := forgejo.NewClient(cfg.Forgejo.URL, tok)
					user, err := client.Ping(ctx)
					if err != nil {
						check("forgejo", false, err.Error())
					} else {
						check("forgejo", true, fmt.Sprintf("authenticated as %s (%s)", user, cfg.Forgejo.URL))
					}
				}
			}

			// Check Matrix connectivity.
			if cfg.Matrix.Enabled {
				tok, err := cfg.MatrixToken()
				if err != nil {
					check("matrix", false, err.Error())
				} else if user, err := matrix.NewClient(cfg.Matrix.HomeserverURL, tok, cfg.Matrix.RoomID, cfg.Matrix.AllowedUsers).WhoAmI(ctx); err != nil {
					check("matrix", false, err.Error())
				} else {
					check("matrix", true, fmt.Sprintf("authenticated as %s (room %s)", user, cfg.Matrix.RoomID))
				}
			}

			return nil
		},
	}
}

func newGCCmd() *cobra.Command {
	var dryRun bool
	cmd := &cobra.Command{
		Use: "gc", Short: "Collect expired task artifacts", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cfgPath)
			if err != nil {
				return err
			}
			ctx := cmd.Context()
			result, err := newIPCClient(cfg).GC(ctx, dryRun)
			if ipc.IsDaemonUnavailable(err) {
				err = orchestrator.WithDaemonLock(ctx, cfg.DataDir, func(ctx context.Context) error {
					st, err := store.Open(stateDBPath(cfg))
					if err != nil {
						return err
					}
					defer st.Close()
					o, err := orchestrator.New(orchestrator.Options{Config: cfg, Store: st})
					if err != nil {
						return err
					}
					result, err = o.GC(ctx, dryRun)
					return err
				})
			}
			if result != nil {
				for _, path := range result.Removed {
					fmt.Fprintln(cmd.OutOrStdout(), path)
				}
				fmt.Fprintln(cmd.OutOrStdout(), result.Message)
			}
			return err
		},
	}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Show what would be removed")
	return cmd
}
