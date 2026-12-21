package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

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

func newMXCmd() *cobra.Command {
	mx := &cobra.Command{Use: "mx", Short: "Send messages to the current task's Matrix thread"}
	for _, tool := range []struct {
		name, short string
		send        func(*ipc.Client, context.Context, ipc.ToolAuth, ipc.ToolMXMessageRequest) (*ipc.ActionResponse, error)
	}{
		{"send", "Post a progress update", (*ipc.Client).ToolMXSend},
		{"ask", "Ask the user a question and wait for a reply", (*ipc.Client).ToolMXAsk},
		{"done", "Notify the user that the task is complete", (*ipc.Client).ToolMXDone},
	} {
		mx.AddCommand(&cobra.Command{
			Use: tool.name + " <message... | ->", Short: tool.short, Args: cobra.MinimumNArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				client, err := daemonClient()
				if err != nil {
					return err
				}
				message := strings.Join(args, " ")
				if len(args) == 1 && args[0] == "-" {
					body, err := io.ReadAll(cmd.InOrStdin())
					if err != nil {
						return err
					}
					message = string(body)
				}
				_, err = tool.send(client, cmd.Context(), agentAuth(), ipc.ToolMXMessageRequest{Message: message})
				return err
			},
		})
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
