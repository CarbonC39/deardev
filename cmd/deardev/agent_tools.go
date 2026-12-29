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

	"craft.lomia.uk/CarbonC/deardev/internal/adapters"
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

func autoMXSessionKey() string {
	if v := strings.TrimSpace(os.Getenv("DEARDEV_SESSION_KEY")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("CODEX_THREAD_ID")); v != "" {
		return "codex:" + v
	}
	if v := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID")); v != "" {
		return "agy:" + v
	}
	return ""
}

func resolveMXTarget(connFlag, sessionKeyFlag string) (connID, sessionKey string, autoSession bool, err error) {
	conn := strings.TrimSpace(connFlag)
	key := strings.TrimSpace(sessionKeyFlag)
	if conn != "" && key != "" {
		return "", "", false, errors.New("--connection and --session-key cannot be used together")
	}
	if conn != "" {
		return conn, "", false, nil
	}
	if key != "" {
		return "", key, false, nil
	}
	if envConn := strings.TrimSpace(os.Getenv("DEARDEV_CONNECTION")); envConn != "" {
		return envConn, "", false, nil
	}
	if autoKey := autoMXSessionKey(); autoKey != "" {
		return "", autoKey, true, nil
	}
	return "", "", false, nil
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

var callMXWatch = func(ctx context.Context, client *ipc.Client, req ipc.MXRequest, onMessage func(ipc.MXMessage) error) error {
	return client.MXWatch(ctx, req, onMessage)
}

func newMXCmd() *cobra.Command {
	var asJSON bool
	mx := &cobra.Command{
		Use:   "mx",
		Short: "Communicate over Matrix (managed task thread or standalone connection)",
		Long: "When DEARDEV_TASK_ID or DEARDEV_TASK_TOKEN is set, send/ask/done stay in managed task mode " +
			"and post to the current task's Matrix thread without falling back to standalone mode.\n" +
			"Outside a managed task, connect/status/inbox/watch/send/ask/done/disconnect talk to the daemon for standalone " +
			"Matrix messaging (24h binding; no task or git repository required).",
	}
	mx.PersistentFlags().BoolVar(&asJSON, "json", false, "output response as JSON")

	var codex, codexResume, autoShutdown bool
	var connectSessionKey, connectAgent string
	var connectPID int
	connectCmd := &cobra.Command{
		Use:   "connect [message... | -]",
		Short: "Create a standalone Matrix connection (valid for 24h)",
		Args:  cobra.ArbitraryArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if hasManagedTaskEnv() {
				return errors.New("mx connect is only available in standalone mode (unset DEARDEV_TASK_ID and DEARDEV_TASK_TOKEN)")
			}
			if codexResume && !codex {
				return errors.New("--resume requires --codex")
			}
			client, err := daemonClient()
			if err != nil {
				return err
			}
			req := ipc.MXRequest{Action: "connect", Agent: connectAgent, PID: connectPID, AutoShutdown: autoShutdown}
			if len(args) > 0 {
				msg, err := readMXMessage(cmd, args)
				if err != nil {
					return err
				}
				req.Message = msg
			}
			if key := strings.TrimSpace(connectSessionKey); key != "" {
				req.SessionKey = key
			} else if key := autoMXSessionKey(); key != "" {
				req.SessionKey = key
			}
			if !cmd.Flags().Changed("agent") {
				req.Agent = ipc.MXAgentForSessionKey(req.SessionKey)
			} else if !ipc.ValidMXAgent(req.Agent) {
				return errors.New("--agent must be codex, pi, opencode, agy, or standalone")
			}
			if codex {
				if cmd.Flags().Changed("agent") && req.Agent != "codex" {
					return errors.New("--codex requires agent codex")
				}
				sid := strings.TrimSpace(os.Getenv("CODEX_THREAD_ID"))
				if sid == "" {
					return errors.New("CODEX_THREAD_ID is required when using --codex")
				}
				cwd, err := os.Getwd()
				if err != nil {
					return err
				}
				req.Agent = "codex"
				req.SessionID = sid
				req.Directory = cwd
				req.Resume = codexResume
			}
			resp, err := callMX(cmd.Context(), client, req)
			if err != nil {
				return err
			}
			if asJSON {
				return writeMXJSON(cmd.OutOrStdout(), resp)
			}
			if resp != nil {
				if resp.Warning != "" {
					fmt.Fprintln(cmd.ErrOrStderr(), resp.Warning)
				}
				fmt.Fprintln(cmd.OutOrStdout(), resp.ConnectionID)
				if resp.Mode != "" {
					if resp.SessionKey != "" {
						fmt.Fprintf(cmd.ErrOrStderr(), "mode: %s (valid for 24h; session-key: %s)\n", resp.Mode, resp.SessionKey)
					} else {
						fmt.Fprintf(cmd.ErrOrStderr(), "mode: %s (valid for 24h)\n", resp.Mode)
					}
				}
			}
			return nil
		},
	}
	connectCmd.Flags().BoolVar(&codex, "codex", false, "use Codex native queue delivery via CODEX_THREAD_ID (falls back to inbox)")
	connectCmd.Flags().BoolVar(&codexResume, "resume", false, "pass --resume to `codex queue` to wake an idle session (requires --codex)")
	connectCmd.Flags().BoolVar(&autoShutdown, "auto-shutdown", false, "arm safe shutdown after this connection closes via mx done")
	connectCmd.Flags().StringVar(&connectSessionKey, "session-key", "", "logical session key for automatic connection lookup (auto-detected when available)")
	connectCmd.Flags().StringVar(&connectAgent, "agent", "", "agent driver (codex, pi, opencode, agy, or standalone)")
	connectCmd.Flags().IntVar(&connectPID, "pid", 0, "agent process ID to verify (defaults to finding the agent in the caller’s ancestry)")
	mx.AddCommand(connectCmd, newMXStatusCmd(&asJSON))

	var inboxConn, inboxSessionKey string
	var inboxPeek, inboxWait, inboxExact bool
	var inboxAck, inboxAfter int64
	var inboxTimeout time.Duration
	inboxCmd := &cobra.Command{
		Use:   "inbox",
		Short: "Read, wait for, or acknowledge unread replies for a standalone Matrix connection",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if hasManagedTaskEnv() {
				return errors.New("mx inbox is only available in standalone mode (unset DEARDEV_TASK_ID and DEARDEV_TASK_TOKEN)")
			}
			connID, sessionKey, autoKey, err := resolveMXTarget(inboxConn, inboxSessionKey)
			if err != nil {
				return err
			}
			if connID == "" && sessionKey == "" {
				return errors.New("connection ID or session key is required (pass --connection, --session-key, or set DEARDEV_CONNECTION)")
			}
			ackChanged := cmd.Flags().Changed("ack")
			if ackChanged && inboxAck <= 0 {
				return errors.New("--ack must be positive")
			}
			if inboxAfter < 0 {
				return errors.New("--after must be non-negative")
			}
			if ackChanged && (inboxPeek || inboxWait || cmd.Flags().Changed("after")) {
				return errors.New("--ack cannot be combined with --peek, --wait, or --after")
			}
			if inboxExact && !ackChanged {
				return errors.New("--exact requires --ack")
			}
			if cmd.Flags().Changed("after") && !inboxPeek {
				return errors.New("--after requires --peek")
			}
			if cmd.Flags().Changed("timeout") && !inboxWait {
				return errors.New("--timeout requires --wait")
			}
			if inboxWait && inboxTimeout <= 0 {
				return errors.New("--timeout must be positive")
			}
			client, err := daemonClient()
			if err != nil {
				return err
			}
			req := ipc.MXRequest{
				Action:         "inbox",
				ConnectionID:   connID,
				SessionKey:     sessionKey,
				AutoSessionKey: autoKey,
				Peek:           inboxPeek,
				Wait:           inboxWait,
				Ack:            ackChanged,
				AckSeq:         inboxAck,
				Exact:          inboxExact,
				AfterSeq:       inboxAfter,
			}
			ctx := cmd.Context()
			if inboxWait {
				req.Timeout = inboxTimeout
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, inboxTimeout+5*time.Second)
				defer cancel()
			}
			resp, err := callMX(ctx, client, req)
			if err != nil {
				return err
			}
			if asJSON {
				return writeMXJSON(cmd.OutOrStdout(), resp)
			}
			if resp != nil && inboxAck == 0 && len(resp.Messages) > 0 {
				hasMultiline := false
				if len(resp.Messages) > 1 {
					for _, msg := range resp.Messages {
						if strings.Contains(msg, "\n") {
							hasMultiline = true
							break
						}
					}
				}
				if hasMultiline {
					fmt.Fprintln(cmd.OutOrStdout(), strings.Join(resp.Messages, "\n---\n"))
				} else {
					for _, msg := range resp.Messages {
						fmt.Fprintln(cmd.OutOrStdout(), msg)
					}
				}
			}
			return nil
		},
	}
	inboxCmd.Flags().StringVar(&inboxConn, "connection", "", "standalone connection ID (defaults to DEARDEV_CONNECTION)")
	inboxCmd.Flags().StringVar(&inboxSessionKey, "session-key", "", "session key to resolve an active standalone connection")
	inboxCmd.Flags().BoolVar(&inboxPeek, "peek", false, "read unread messages without consuming them")
	inboxCmd.Flags().Int64Var(&inboxAck, "ack", 0, "acknowledge and consume unread messages up to this sequence number")
	inboxCmd.Flags().BoolVar(&inboxExact, "exact", false, "acknowledge only the exact sequence number specified by --ack")
	inboxCmd.Flags().Int64Var(&inboxAfter, "after", 0, "only return unread messages with sequence greater than this value (with --peek)")
	inboxCmd.Flags().BoolVar(&inboxWait, "wait", false, "block until at least one unread reply arrives")
	inboxCmd.Flags().DurationVar(&inboxTimeout, "timeout", 30*time.Minute, "how long to wait when --wait is set")
	mx.AddCommand(inboxCmd)

	var watchConn, watchSessionKey string
	var watchAfter int64
	var watchAutoAck bool
	var watchTimeout time.Duration
	watchCmd := &cobra.Command{
		Use:   "watch",
		Short: "Stream incoming replies for a standalone Matrix connection as NDJSON",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if hasManagedTaskEnv() {
				return errors.New("mx watch is only available in standalone mode (unset DEARDEV_TASK_ID and DEARDEV_TASK_TOKEN)")
			}
			connID, sessionKey, autoKey, err := resolveMXTarget(watchConn, watchSessionKey)
			if err != nil {
				return err
			}
			if connID == "" && sessionKey == "" {
				return errors.New("connection ID or session key is required (pass --connection, --session-key, or set DEARDEV_CONNECTION)")
			}
			if watchAfter < 0 {
				return errors.New("--after must be non-negative")
			}
			if watchTimeout < 0 {
				return errors.New("--timeout must be non-negative")
			}
			client, err := daemonClient()
			if err != nil {
				return err
			}
			req := ipc.MXRequest{
				Action:         "watch",
				ConnectionID:   connID,
				SessionKey:     sessionKey,
				AutoSessionKey: autoKey,
				AfterSeq:       watchAfter,
				AutoAck:        watchAutoAck,
				Timeout:        watchTimeout,
			}
			ctx := cmd.Context()
			if watchTimeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, watchTimeout+5*time.Second)
				defer cancel()
			}
			enc := json.NewEncoder(cmd.OutOrStdout())
			return callMXWatch(ctx, client, req, func(msg ipc.MXMessage) error {
				return enc.Encode(msg)
			})
		},
	}
	watchCmd.Flags().StringVar(&watchConn, "connection", "", "standalone connection ID (defaults to DEARDEV_CONNECTION)")
	watchCmd.Flags().StringVar(&watchSessionKey, "session-key", "", "session key to resolve an active standalone connection")
	watchCmd.Flags().Int64Var(&watchAfter, "after", 0, "only stream messages with sequence greater than this value")
	watchCmd.Flags().BoolVar(&watchAutoAck, "auto-ack", false, "consume each message automatically as it is streamed")
	watchCmd.Flags().DurationVar(&watchTimeout, "timeout", 0, "optional maximum duration to watch (0 waits until closed)")
	mx.AddCommand(watchCmd)

	var disconnectConn, disconnectSessionKey string
	disconnectCmd := &cobra.Command{
		Use:   "disconnect",
		Short: "Close a standalone Matrix connection",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if hasManagedTaskEnv() {
				return errors.New("mx disconnect is only available in standalone mode (unset DEARDEV_TASK_ID and DEARDEV_TASK_TOKEN)")
			}
			connID, sessionKey, autoKey, err := resolveMXTarget(disconnectConn, disconnectSessionKey)
			if err != nil {
				return err
			}
			if connID == "" && sessionKey == "" {
				return errors.New("connection ID or session key is required (pass --connection, --session-key, or set DEARDEV_CONNECTION)")
			}
			client, err := daemonClient()
			if err != nil {
				return err
			}
			resp, err := callMX(cmd.Context(), client, ipc.MXRequest{
				Action:         "disconnect",
				ConnectionID:   connID,
				SessionKey:     sessionKey,
				AutoSessionKey: autoKey,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return writeMXJSON(cmd.OutOrStdout(), resp)
			}
			printMXClosureWarning(cmd, resp)
			return nil
		},
	}
	disconnectCmd.Flags().StringVar(&disconnectConn, "connection", "", "standalone connection ID (defaults to DEARDEV_CONNECTION)")
	disconnectCmd.Flags().StringVar(&disconnectSessionKey, "session-key", "", "session key to resolve an active standalone connection")
	mx.AddCommand(disconnectCmd)

	var installAgents []string
	installCmd := &cobra.Command{
		Use:   "install",
		Short: "Install bundled standalone Matrix adapters for pi, opencode, and agy",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if hasManagedTaskEnv() {
				return errors.New("mx install is only available in standalone mode (unset DEARDEV_TASK_ID and DEARDEV_TASK_TOKEN)")
			}
			home, err := os.UserHomeDir()
			if err != nil {
				return err
			}
			installed, err := adapters.Install(home, installAgents)
			if err != nil {
				return err
			}
			if asJSON {
				return writeMXJSON(cmd.OutOrStdout(), installed)
			}
			for _, target := range installed {
				fmt.Fprintf(cmd.OutOrStdout(), "Installed %-9s %s\n", target.Name, target.Path)
			}
			return nil
		},
	}
	installCmd.Flags().StringArrayVar(&installAgents, "agent", nil, "install adapter for a specific agent: pi, opencode, or agy (repeatable)")
	mx.AddCommand(installCmd)

	checkCmd := &cobra.Command{
		Use:   "check",
		Short: "Check installation status of bundled standalone Matrix adapters",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if hasManagedTaskEnv() {
				return errors.New("mx check is only available in standalone mode (unset DEARDEV_TASK_ID and DEARDEV_TASK_TOKEN)")
			}
			home, err := os.UserHomeDir()
			if err != nil {
				return err
			}
			installed, missing := adapters.CheckInstalled(home)
			if asJSON {
				return writeMXJSON(cmd.OutOrStdout(), map[string]any{
					"installed": installed,
					"missing":   missing,
				})
			}
			for _, target := range installed {
				fmt.Fprintf(cmd.OutOrStdout(), "Installed %-9s %s\n", target.Name, target.Path)
			}
			for _, target := range missing {
				fmt.Fprintf(cmd.OutOrStdout(), "Missing   %-9s %s\n", target.Name, target.Path)
			}
			return nil
		},
	}
	mx.AddCommand(checkCmd)

	hookCmd := &cobra.Command{
		Use:   "hook <agent>",
		Short: "Run a lifecycle hook handler that drains Matrix inbox replies (currently: agy)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.ToLower(strings.TrimSpace(args[0])) != "agy" {
				return fmt.Errorf("unsupported hook agent %q (expected agy)", args[0])
			}
			return runAgyMXHook(cmd)
		},
	}
	mx.AddCommand(hookCmd)

	for _, tool := range []struct {
		name, short string
		send        func(*ipc.Client, context.Context, ipc.ToolAuth, ipc.ToolMXMessageRequest) (*ipc.ActionResponse, error)
	}{
		{"send", "Post a progress update to Matrix", (*ipc.Client).ToolMXSend},
		{"ask", "Ask the user a question on Matrix and wait for a reply", (*ipc.Client).ToolMXAsk},
		{"done", "Notify the user of completion (and close standalone binding if any)", (*ipc.Client).ToolMXDone},
	} {
		var connFlag, sessionKeyFlag string
		var timeout time.Duration
		var options []string
		sub := &cobra.Command{
			Use:   tool.name + " <message... | ->",
			Short: tool.short,
			Args:  cobra.MinimumNArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				message, err := readMXMessage(cmd, args)
				if err != nil {
					return err
				}
				pollOptions, err := ipc.NormalizeMXAskOptions(options)
				if err != nil {
					return err
				}
				if hasManagedTaskEnv() {
					if cmd.Flags().Changed("connection") {
						return errors.New("--connection is only supported in standalone mode")
					}
					if cmd.Flags().Changed("session-key") {
						return errors.New("--session-key is only supported in standalone mode")
					}
					if tool.name == "ask" && cmd.Flags().Changed("timeout") {
						return errors.New("--timeout is only supported in standalone mode")
					}
					client, err := daemonClient()
					if err != nil {
						return err
					}
					resp, err := tool.send(client, cmd.Context(), agentAuth(), ipc.ToolMXMessageRequest{Message: message, Options: pollOptions})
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
				connID, sessionKey, autoKey, err := resolveMXTarget(connFlag, sessionKeyFlag)
				if err != nil {
					return err
				}
				req := ipc.MXRequest{
					Action:         tool.name,
					ConnectionID:   connID,
					SessionKey:     sessionKey,
					AutoSessionKey: autoKey,
					Message:        message,
					Options:        pollOptions,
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
				printMXClosureWarning(cmd, resp)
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
		sub.Flags().StringVar(&sessionKeyFlag, "session-key", "", "session key to resolve an active standalone connection")
		if tool.name == "ask" {
			sub.Flags().DurationVar(&timeout, "timeout", 30*time.Minute, "how long to wait for a reply in standalone mode")
			sub.Flags().StringArrayVarP(&options, "option", "o", nil, "single-select poll option (repeat 2 to 20 times)")
		}
		mx.AddCommand(sub)
	}
	return mx
}

func printMXClosureWarning(cmd *cobra.Command, resp *ipc.MXResponse) {
	if resp == nil {
		return
	}
	if resp.Warning != "" {
		fmt.Fprintln(cmd.ErrOrStderr(), resp.Warning)
		return
	}
	if resp.UndeliveredCount == 1 {
		fmt.Fprintln(cmd.ErrOrStderr(), "Connection closed with 1 unread message. Delivery failed.")
	} else if resp.UndeliveredCount > 1 {
		fmt.Fprintf(cmd.ErrOrStderr(), "Connection closed with %d unread messages. Delivery failed.\n", resp.UndeliveredCount)
	}
}

func newMXStatusCmd(asJSON *bool) *cobra.Command {
	var connection, sessionKey string
	var req ipc.MXRequest
	cmd := &cobra.Command{
		Use: "status", Short: "Read or report a standalone Matrix connection's status", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if hasManagedTaskEnv() {
				return errors.New("mx status is only available in standalone mode (unset DEARDEV_TASK_ID and DEARDEV_TASK_TOKEN)")
			}
			conn, key, auto, err := resolveMXTarget(connection, sessionKey)
			if err != nil {
				return err
			}
			if conn == "" && key == "" {
				return errors.New("a connection ID or session key is required")
			}
			if cmd.Flags().Changed("state") && !ipc.ValidMXState(req.State) {
				return errors.New("--state must be running, idle, waiting, or unknown")
			}
			if cmd.Flags().Changed("agent") && !ipc.ValidMXAgent(req.Agent) {
				return errors.New("--agent must be codex, pi, opencode, agy, or standalone")
			}
			if req.UpToSeq < 0 || (req.UpToSeq > 0 && req.State != "idle") {
				return errors.New("a positive --up-to-seq requires --state idle")
			}
			client, err := daemonClient()
			if err != nil {
				return err
			}
			request := req
			request.Action, request.ConnectionID, request.SessionKey, request.AutoSessionKey = "status", conn, key, auto
			request.DetailSet = cmd.Flags().Changed("detail")
			ctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Second)
			defer cancel()
			resp, err := callMX(ctx, client, request)
			if err != nil {
				return err
			}
			if resp == nil || resp.Connection == nil {
				return errors.New("daemon returned no connection status")
			}
			if *asJSON {
				return writeMXJSON(cmd.OutOrStdout(), resp)
			}
			c := resp.Connection
			out := cmd.OutOrStdout()
			fmt.Fprintln(out, mxStatusLine(c))
			if c.StateDetail != "" {
				fmt.Fprintln(out, c.StateDetail)
			}
			if c.StateUpdatedAt != "" {
				fmt.Fprintf(out, "Updated: %s\n", c.StateUpdatedAt)
			}
			fmt.Fprintf(out, "Mode: %s\nWaiting for an answer: %t\nAuto-shutdown: %t\nExpires: %s\n",
				c.Mode, c.WaitingAsk, c.AutoShutdown, c.ExpiresAt.UTC().Format(time.RFC3339))
			return nil
		},
	}
	cmd.Flags().StringVar(&connection, "connection", "", "standalone connection ID")
	cmd.Flags().StringVar(&sessionKey, "session-key", "", "logical session key")
	cmd.Flags().StringVar(&req.State, "state", "", "agent state (running, idle, waiting, or unknown)")
	cmd.Flags().StringVar(&req.Detail, "detail", "", "short description of the agent state")
	cmd.Flags().IntVar(&req.PID, "pid", 0, "agent process ID to verify (defaults to finding the agent in the caller’s ancestry)")
	cmd.Flags().Int64Var(&req.UpToSeq, "up-to-seq", 0, "clear processing receipts through this sequence when idle")
	cmd.Flags().StringVar(&req.Agent, "agent", "", "agent driver (codex, pi, opencode, agy, or standalone)")
	return cmd
}

func mxStatusLine(c *ipc.MXConnectionSummary) string {
	watcher := "watcher detached"
	if c.WatcherAttached {
		watcher = "watcher attached"
	}
	state := c.State
	if c.StaleProcess {
		state += ", process exited or changed"
	}
	line := fmt.Sprintf("%s %s [%s] · %s · %d unread", c.Tag, c.Agent, state, watcher, c.UnreadCount)
	if c.Title != "" {
		line += " — " + c.Title
	}
	return line
}

func runAgyMXHook(cmd *cobra.Command) error {
	empty := func() error {
		_, err := fmt.Fprintln(cmd.OutOrStdout(), "{}")
		return err
	}
	if hasManagedTaskEnv() {
		return empty()
	}
	raw, err := io.ReadAll(io.LimitReader(cmd.InOrStdin(), 1<<20))
	if err != nil || len(strings.TrimSpace(string(raw))) == 0 {
		return empty()
	}
	var in struct {
		ConversationID string `json:"conversationId"`
		HookEventName  string `json:"hookEventName"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return empty()
	}
	convID := strings.TrimSpace(in.ConversationID)
	if convID == "" {
		return empty()
	}
	client, err := daemonClient()
	if err != nil {
		return empty()
	}
	sessionKey := "agy:" + convID
	reportState := func(state string, seq int64) {
		reportCtx, reportCancel := context.WithTimeout(cmd.Context(), time.Second)
		defer reportCancel()
		_, _ = callMX(reportCtx, client, ipc.MXRequest{
			Action: "status", SessionKey: sessionKey, State: state, Agent: "agy", UpToSeq: seq,
		})
	}
	if in.HookEventName == "PreInvocation" {
		reportState("running", 0)
	}
	hookCtx, cancel := context.WithTimeout(cmd.Context(), 3*time.Second)
	defer cancel()
	resp, err := callMX(hookCtx, client, ipc.MXRequest{
		Action:     "inbox",
		SessionKey: sessionKey,
		Peek:       true,
	})
	if err != nil || resp == nil {
		return empty()
	}
	if len(resp.Items) == 0 {
		if in.HookEventName == "PostInvocation" {
			reportState("idle", resp.ProcessingThrough)
		}
		return empty()
	}

	var parts []string
	var maxSeq int64
	for _, item := range resp.Items {
		if item.Seq > maxSeq {
			maxSeq = item.Seq
		}
		header := "[Matrix]"
		if item.Sender != "" {
			header = fmt.Sprintf("[Matrix from %s]", item.Sender)
		}
		parts = append(parts, header+"\n"+item.Body)
	}
	if maxSeq <= 0 || len(parts) == 0 {
		return empty()
	}
	type injectStep struct {
		UserMessage string `json:"userMessage"`
	}
	out := struct {
		InjectSteps         []injectStep `json:"injectSteps,omitempty"`
		TerminationBehavior string       `json:"terminationBehavior,omitempty"`
	}{
		InjectSteps: []injectStep{{UserMessage: strings.Join(parts, "\n\n")}},
	}
	if in.HookEventName == "PostInvocation" {
		out.TerminationBehavior = "force_continue"
	}
	payload, err := json.Marshal(out)
	if err != nil {
		return empty()
	}
	payload = append(payload, '\n')
	// Write the hook response before acknowledging so a broken pipe or cancelled
	// hook never drops unread Matrix replies from the inbox.
	if _, err := cmd.OutOrStdout().Write(payload); err != nil {
		return err
	}
	ackCtx, ackCancel := context.WithTimeout(context.WithoutCancel(cmd.Context()), 2*time.Second)
	defer ackCancel()
	ackReq := ipc.MXRequest{
		Action: "inbox",
		Ack:    true,
		AckSeq: maxSeq,
	}
	if resp.ConnectionID != "" {
		ackReq.ConnectionID = resp.ConnectionID
	} else {
		ackReq.SessionKey = sessionKey
	}
	_, _ = callMX(ackCtx, client, ackReq)
	return nil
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
