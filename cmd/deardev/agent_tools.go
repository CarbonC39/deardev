package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/skill"
)

type commandExit struct {
	code    int
	message string
}

func (e commandExit) Error() string {
	if e.message != "" {
		return e.message
	}
	return fmt.Sprintf("command exited with status %d", e.code)
}

func daemonClient() (*ipc.Client, error) {
	if socket := os.Getenv("DEARDEV_SOCKET"); socket != "" {
		return ipc.NewClient(socket), nil
	}
	cfg, err := loadConfig()
	if err != nil {
		return nil, err
	}
	return newIPCClient(cfg), nil
}

func agentAuth() ipc.ToolAuth {
	return ipc.ToolAuth{TaskID: os.Getenv("DEARDEV_TASK_ID"), TaskToken: os.Getenv("DEARDEV_TASK_TOKEN")}
}

func hasManagedTaskEnv() bool {
	return os.Getenv("DEARDEV_TASK_ID") != "" || os.Getenv("DEARDEV_TASK_TOKEN") != ""
}

func mxConnectionID(flagVal string) string {
	if v := strings.TrimSpace(flagVal); v != "" {
		return v
	}
	return strings.TrimSpace(os.Getenv("DEARDEV_CONNECTION"))
}

func readMXMessage(cmd *cobra.Command, args []string) (string, error) {
	if len(args) == 1 && args[0] == "-" {
		body, err := io.ReadAll(cmd.InOrStdin())
		if err != nil {
			return "", err
		}
		return string(body), nil
	}
	return strings.Join(args, " "), nil
}

func writeMXJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

var callMX = func(ctx context.Context, client *ipc.Client, req ipc.MXRequest) (*ipc.MXResponse, error) {
	return client.MX(ctx, req)
}

func newMXCmd() *cobra.Command {
	var asJSON bool
	mx := &cobra.Command{
		Use:   "mx",
		Short: "Communicate over Matrix (managed task thread or standalone connection)",
		Long: "When DEARDEV_TASK_ID or DEARDEV_TASK_TOKEN is set, send/ask/done stay in managed task mode " +
			"and post to the current task's Matrix thread without falling back to standalone mode.\n" +
			"Outside a managed task, connect/inbox/send/ask/done/disconnect talk to the daemon for standalone " +
			"Matrix messaging (24h binding; no task or git repository required). inbox does not auto-wake an agent.",
	}
	mx.PersistentFlags().BoolVar(&asJSON, "json", false, "output response as JSON")

	var codex bool
	connectCmd := &cobra.Command{
		Use:   "connect",
		Short: "Create a standalone Matrix connection (valid for 24h)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := daemonClient()
			if err != nil {
				return err
			}
			req := ipc.MXRequest{Action: "connect"}
			if codex {
				cwd, err := os.Getwd()
				if err != nil {
					return err
				}
				req.Agent = "codex"
				req.SessionID = os.Getenv("CODEX_THREAD_ID")
				req.Directory = cwd
			}
			resp, err := callMX(cmd.Context(), client, req)
			if err != nil {
				return err
			}
			if asJSON {
				return writeMXJSON(cmd.OutOrStdout(), resp)
			}
			if resp != nil {
				fmt.Fprintln(cmd.OutOrStdout(), resp.ConnectionID)
				if resp.Mode != "" {
					fmt.Fprintf(cmd.ErrOrStderr(), "mode: %s (valid for 24h)\n", resp.Mode)
				}
			}
			return nil
		},
	}
	connectCmd.Flags().BoolVar(&codex, "codex", false, "use Codex native queue delivery via CODEX_THREAD_ID (no resume; falls back to inbox)")
	mx.AddCommand(connectCmd)

	var inboxConn string
	inboxCmd := &cobra.Command{
		Use:   "inbox",
		Short: "Read and consume unread replies for a standalone Matrix connection",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			connID := mxConnectionID(inboxConn)
			if connID == "" {
				return errors.New("connection ID is required (pass --connection or set DEARDEV_CONNECTION)")
			}
			client, err := daemonClient()
			if err != nil {
				return err
			}
			resp, err := callMX(cmd.Context(), client, ipc.MXRequest{
				Action:       "inbox",
				ConnectionID: connID,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return writeMXJSON(cmd.OutOrStdout(), resp)
			}
			if resp != nil {
				for _, msg := range resp.Messages {
					fmt.Fprintln(cmd.OutOrStdout(), msg)
				}
			}
			return nil
		},
	}
	inboxCmd.Flags().StringVar(&inboxConn, "connection", "", "standalone connection ID (defaults to DEARDEV_CONNECTION)")
	mx.AddCommand(inboxCmd)

	var disconnectConn string
	disconnectCmd := &cobra.Command{
		Use:   "disconnect",
		Short: "Close a standalone Matrix connection",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			connID := mxConnectionID(disconnectConn)
			if connID == "" {
				return errors.New("connection ID is required (pass --connection or set DEARDEV_CONNECTION)")
			}
			client, err := daemonClient()
			if err != nil {
				return err
			}
			resp, err := callMX(cmd.Context(), client, ipc.MXRequest{
				Action:       "disconnect",
				ConnectionID: connID,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return writeMXJSON(cmd.OutOrStdout(), resp)
			}
			return nil
		},
	}
	disconnectCmd.Flags().StringVar(&disconnectConn, "connection", "", "standalone connection ID (defaults to DEARDEV_CONNECTION)")
	mx.AddCommand(disconnectCmd)

	for _, tool := range []struct {
		name, short string
		send        func(*ipc.Client, context.Context, ipc.ToolAuth, ipc.ToolMXMessageRequest) (*ipc.ActionResponse, error)
	}{
		{"send", "Post a progress update to Matrix", (*ipc.Client).ToolMXSend},
		{"ask", "Ask the user a question on Matrix and wait for a reply", (*ipc.Client).ToolMXAsk},
		{"done", "Notify the user of completion (and close standalone binding if any)", (*ipc.Client).ToolMXDone},
	} {
		var connFlag string
		var timeout time.Duration
		sub := &cobra.Command{
			Use:   tool.name + " <message... | ->",
			Short: tool.short,
			Args:  cobra.MinimumNArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				message, err := readMXMessage(cmd, args)
				if err != nil {
					return err
				}
				if hasManagedTaskEnv() {
					if cmd.Flags().Changed("connection") {
						return errors.New("--connection is only supported in standalone mode")
					}
					if tool.name == "ask" && cmd.Flags().Changed("timeout") {
						return errors.New("--timeout is only supported in standalone mode")
					}
					client, err := daemonClient()
					if err != nil {
						return err
					}
					resp, err := tool.send(client, cmd.Context(), agentAuth(), ipc.ToolMXMessageRequest{Message: message})
					if err != nil {
						return err
					}
					if asJSON {
						return writeMXJSON(cmd.OutOrStdout(), resp)
					}
					return nil
				}

				client, err := daemonClient()
				if err != nil {
					return err
				}
				req := ipc.MXRequest{
					Action:       tool.name,
					ConnectionID: mxConnectionID(connFlag),
					Message:      message,
				}
				ctx := cmd.Context()
				if tool.name == "ask" {
					if timeout <= 0 {
						return errors.New("--timeout must be positive")
					}
					req.Timeout = timeout
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, timeout+5*time.Second)
					defer cancel()
				}
				resp, err := callMX(ctx, client, req)
				if err != nil {
					return err
				}
				if asJSON {
					return writeMXJSON(cmd.OutOrStdout(), resp)
				}
				if tool.name == "ask" && resp != nil && resp.Answer != "" {
					if strings.HasSuffix(resp.Answer, "\n") {
						fmt.Fprint(cmd.OutOrStdout(), resp.Answer)
					} else {
						fmt.Fprintln(cmd.OutOrStdout(), resp.Answer)
					}
				}
				return nil
			},
		}
		sub.Flags().StringVar(&connFlag, "connection", "", "standalone connection ID (defaults to DEARDEV_CONNECTION)")
		if tool.name == "ask" {
			sub.Flags().DurationVar(&timeout, "timeout", 30*time.Minute, "how long to wait for a reply in standalone mode")
		}
		mx.AddCommand(sub)
	}
	return mx
}

func newFJCmd() *cobra.Command {
	return &cobra.Command{
		Use: "fj [args...]", Short: "Run fj from the current task's worktree", DisableFlagParsing: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := daemonClient()
			if err != nil {
				return err
			}
			if len(args) > 0 && args[0] == "--" {
				args = args[1:]
			}
			res, err := client.ToolFJExec(cmd.Context(), agentAuth(), ipc.ToolFJExecRequest{Args: args})
			if err != nil {
				return err
			}
			fmt.Fprint(cmd.OutOrStdout(), res.Stdout)
			fmt.Fprint(cmd.ErrOrStderr(), res.Stderr)
			if res.ExitCode != 0 {
				code := res.ExitCode
				if code < 1 {
					code = 1
				}
				return commandExit{code: code}
			}
			return nil
		},
	}
}

func newFJAPICmd() *cobra.Command {
	var body, bodyFile string
	cmd := &cobra.Command{
		Use: "fj-api <METHOD> <PATH>", Short: "Call the configured Forgejo API", Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := daemonClient()
			if err != nil {
				return err
			}
			if cmd.Flags().Changed("body-file") {
				var data []byte
				if bodyFile == "-" {
					data, err = io.ReadAll(cmd.InOrStdin())
				} else {
					data, err = os.ReadFile(bodyFile)
				}
				if err != nil {
					return err
				}
				body = string(data)
			}
			res, err := client.ToolFJAPI(cmd.Context(), agentAuth(), ipc.ToolFJAPIRequest{
				Method: strings.ToUpper(args[0]), Path: args[1], Body: body,
			})
			if err != nil {
				return err
			}
			if _, err := fmt.Fprint(cmd.OutOrStdout(), res.Body); err != nil {
				return err
			}
			if res.StatusCode >= 400 {
				return commandExit{code: 1, message: fmt.Sprintf("Forgejo returned HTTP %d", res.StatusCode)}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&body, "body", "", "JSON request body")
	cmd.Flags().StringVar(&bodyFile, "body-file", "", "read the JSON body from a file or stdin (-)")
	cmd.MarkFlagsMutuallyExclusive("body", "body-file")
	return cmd
}

func newFJDownloadCmd() *cobra.Command {
	var output string
	cmd := &cobra.Command{
		Use: "fj-download <URL>", Short: "Download a Forgejo attachment into the worktree", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := daemonClient()
			if err != nil {
				return err
			}
			res, err := client.ToolFJDownload(cmd.Context(), agentAuth(), ipc.ToolFJDownloadRequest{URL: args[0], OutputPath: output})
			if err == nil {
				fmt.Fprintln(cmd.OutOrStdout(), res.Path)
			}
			return err
		},
	}
	cmd.Flags().StringVarP(&output, "out", "o", "", "output file or directory in the worktree")
	return cmd
}

func newSkillCmd() *cobra.Command {
	root := &cobra.Command{Use: "skill", Short: "Manage the bundled deardev agent skill"}
	var dirs []string
	install := &cobra.Command{
		Use: "install", Short: "Install the deardev skill", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			var installed []string
			var err error
			if len(dirs) > 0 {
				installed, err = skill.InstallTo(dirs)
			} else {
				home, homeErr := os.UserHomeDir()
				if homeErr != nil {
					return homeErr
				}
				installed, err = skill.InstallDefault(home)
			}
			for _, path := range installed {
				fmt.Fprintln(cmd.OutOrStdout(), path)
			}
			return err
		},
	}
	install.Flags().StringArrayVar(&dirs, "dir", nil, "install to a specific target directory (repeatable)")
	root.AddCommand(install, &cobra.Command{
		Use: "show", Short: "Print the bundled skill", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			_, err := fmt.Fprint(cmd.OutOrStdout(), skill.SkillMarkdown())
			return err
		},
	}, &cobra.Command{
		Use: "check", Short: "Check default skill installation targets", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			home, err := os.UserHomeDir()
			if err != nil {
				return err
			}
			installed, missing := skill.CheckInstalled(home)
			for _, target := range installed {
				fmt.Fprintf(cmd.OutOrStdout(), "Installed  %s\n", target.Dir)
			}
			for _, target := range missing {
				fmt.Fprintf(cmd.OutOrStdout(), "Missing    %s\n", target.Dir)
			}
			return nil
		},
	})
	return root
}
