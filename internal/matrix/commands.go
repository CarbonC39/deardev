package matrix

import (
	"fmt"
	"strconv"
	"strings"
)

// CommandKind identifies a parsed ops remote command.
type CommandKind string

const (
	CmdConfig   CommandKind = "config"
	CmdRun      CommandKind = "run"
	CmdStatus   CommandKind = "status"
	CmdTask     CommandKind = "task"
	CmdLogs     CommandKind = "logs"
	CmdRework   CommandKind = "rework"
	CmdAppend   CommandKind = "append"
	CmdSteer    CommandKind = "steer"
	CmdStop     CommandKind = "stop"
	CmdCleanup  CommandKind = "cleanup"
	CmdShutdown CommandKind = "shutdown"
	CmdHelp     CommandKind = "help"
	CmdUnknown  CommandKind = "unknown"
)

const defaultLogsLines = 20

// Command holds a parsed Matrix ops remote command.
type Command struct {
	ConfigAction     string
	Kind             CommandKind
	Raw              string
	Target           string
	Agent            string
	Model            string
	Template         string
	AllComments      bool
	AutoShutdown     bool
	Fresh            bool
	AfterTurn        bool
	Lines            int
	Note             string
	ShutdownNow      bool
	ShutdownWhenIdle bool
	ShutdownCancel   bool
	ShutdownForce    bool
	Error            string
}

// ParseCommand parses a !-prefixed Matrix command. Non-command messages return (zero, false).
func ParseCommand(text string) (Command, bool) {
	trimmed := strings.TrimSpace(text)
	if !strings.HasPrefix(trimmed, "!") {
		return Command{}, false
	}

	head, rest := cutWord(trimmed)
	if len(head) <= 1 {
		return unknownCmd(trimmed, "empty command"), true
	}

	name := strings.ToLower(head[1:])
	switch name {
	case "config":
		return parseConfig(trimmed, rest), true
	case "run":
		return parseRun(trimmed, rest), true
	case "status", "ps":
		return parseNoArgs(trimmed, CmdStatus, name, rest), true
	case "task":
		return parseSingleTarget(trimmed, CmdTask, name, rest), true
	case "logs":
		return parseLogs(trimmed, rest), true
	case "rework":
		return parseRework(trimmed, rest), true
	case "append":
		return parseAppend(trimmed, rest), true
	case "steer":
		return parseTargetAndNote(trimmed, CmdSteer, name, rest), true
	case "stop":
		return parseSingleTarget(trimmed, CmdStop, name, rest), true
	case "cleanup":
		return parseSingleTarget(trimmed, CmdCleanup, name, rest), true
	case "shutdown":
		return parseShutdown(trimmed, rest), true
	case "help":
		return parseNoArgs(trimmed, CmdHelp, name, rest), true
	default:
		return unknownCmd(trimmed, fmt.Sprintf("unknown command !%s", name)), true
	}
}

func parseConfig(raw, rest string) Command {
	action, rest := cutWord(rest)
	action = strings.ToLower(action)
	if action == "" {
		action = "show"
	}
	cmd := Command{Kind: CmdConfig, Raw: raw, ConfigAction: action}
	switch action {
	case "show", "reload":
		if rest == "" {
			return cmd
		}
	case "get", "set", "unset":
		if strings.HasPrefix(rest, "\"") {
			if quoted, err := strconv.QuotedPrefix(rest); err == nil {
				cmd.Target, _ = strconv.Unquote(quoted)
				rest = strings.TrimSpace(rest[len(quoted):])
			}
		} else {
			cmd.Target, rest = cutWord(rest)
		}
		if cmd.Target == "" {
			break
		}
		if action == "set" && rest != "" {
			if rest != `""` {
				cmd.Note = rest
			}
			return cmd
		}
		if action != "set" && rest == "" {
			return cmd
		}
	}
	return unknownCmd(raw, "usage: !config [show|get <key>|set <key> <value>|unset <key>|reload]")
}

func unknownCmd(raw, reason string) Command {
	return Command{Kind: CmdUnknown, Raw: raw, Error: reason}
}

func parseNoArgs(raw string, kind CommandKind, name, rest string) Command {
	if strings.TrimSpace(rest) != "" {
		return unknownCmd(raw, fmt.Sprintf("!%s does not accept arguments", name))
	}
	return Command{Kind: kind, Raw: raw}
}

func parseSingleTarget(raw string, kind CommandKind, name, rest string) Command {
	args := strings.Fields(rest)
	if len(args) != 1 || strings.HasPrefix(args[0], "-") {
		return unknownCmd(raw, fmt.Sprintf("usage: !%s <task-id>", name))
	}
	return Command{Kind: kind, Raw: raw, Target: args[0]}
}

func parseRun(raw, rest string) Command {
	cmd := Command{Kind: CmdRun, Raw: raw}
	args := strings.Fields(rest)

	for i := 0; i < len(args); i++ {
		tok := args[i]
		switch {
		case tok == "--all-comments":
			cmd.AllComments = true
		case tok == "--auto-shutdown":
			cmd.AutoShutdown = true
		case isFlag(tok, "--agent"):
			val, next, errMsg := takeFlagValue(args, i, "--agent")
			if errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			i = next
			if errMsg := setAgent(&cmd, val); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
		case isFlag(tok, "--model"):
			val, next, errMsg := takeFlagValue(args, i, "--model")
			if errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			i = next
			if errMsg := setModel(&cmd, val); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
		case isFlag(tok, "--template") || isFlag(tok, "-t"):
			flagName := "--template"
			if isFlag(tok, "-t") {
				flagName = "-t"
			}
			val, next, errMsg := takeFlagValue(args, i, flagName)
			if errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			i = next
			if cmd.Template != "" {
				return unknownCmd(raw, "template specified more than once")
			}
			cmd.Template = val
		case strings.HasPrefix(tok, "-"):
			return unknownCmd(raw, fmt.Sprintf("unknown flag %s for !run", tok))
		case cmd.Target == "":
			cmd.Target = tok
		case isValidAgent(strings.ToLower(tok)):
			if errMsg := setAgent(&cmd, tok); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
		case cmd.Model == "":
			cmd.Model = tok
		default:
			return unknownCmd(raw, fmt.Sprintf("unexpected argument %q for !run", tok))
		}
	}

	if cmd.Target == "" {
		return unknownCmd(raw, "usage: !run <repo#issue | comment-url> [agy|codex|opencode] [model]")
	}
	return cmd
}

const MaxLogLines = 5000

func parseLogs(raw, rest string) Command {
	args := strings.Fields(rest)
	if len(args) == 0 || len(args) > 2 || strings.HasPrefix(args[0], "-") {
		return unknownCmd(raw, "usage: !logs <task-id> [lines]")
	}
	lines := defaultLogsLines
	if len(args) == 2 {
		n, err := strconv.Atoi(args[1])
		if err != nil || n <= 0 || n > MaxLogLines {
			return unknownCmd(raw, fmt.Sprintf("invalid line count %q for !logs", args[1]))
		}
		lines = n
	}
	return Command{Kind: CmdLogs, Raw: raw, Target: args[0], Lines: lines}
}

func parseRework(raw, rest string) Command {
	cmd := Command{Kind: CmdRework, Raw: raw}
	cur := strings.TrimSpace(rest)

	for cur != "" {
		tok, tail := cutWord(cur)
		switch {
		case tok == "--fresh":
			cmd.Fresh = true
			cur = tail
		case isFlag(tok, "--agent"):
			val, nextCur, errMsg := takeStreamFlagValue(tok, tail, "--agent")
			if errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			if errMsg := setAgent(&cmd, val); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			cur = nextCur
		case isFlag(tok, "--model"):
			val, nextCur, errMsg := takeStreamFlagValue(tok, tail, "--model")
			if errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			if errMsg := setModel(&cmd, val); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			cur = nextCur
		case strings.HasPrefix(tok, "--"):
			return unknownCmd(raw, fmt.Sprintf("unknown flag %s for !rework", tok))
		case cmd.Target == "":
			if strings.HasPrefix(tok, "-") {
				return unknownCmd(raw, fmt.Sprintf("unknown flag %s for !rework", tok))
			}
			cmd.Target = tok
			cur = tail
		case cmd.Agent == "" && isValidAgent(strings.ToLower(tok)):
			cmd.Agent = strings.ToLower(tok)
			cur = tail
		default:
			// Preserve the remaining text verbatim (including Markdown bullets and newlines) as the rework note.
			cmd.Note = strings.TrimSpace(cur)
			return cmd
		}
	}

	if cmd.Target == "" {
		return unknownCmd(raw, "usage: !rework <task-id> [--fresh] [agy|codex|opencode] [note]")
	}
	return cmd
}

func parseAppend(raw, rest string) Command {
	cmd := Command{Kind: CmdAppend, Raw: raw}
	cur := strings.TrimSpace(rest)
	for cur != "" {
		tok, tail := cutWord(cur)
		switch {
		case tok == "--after-turn" || tok == "--defer":
			cmd.AfterTurn = true
			cur = tail
		case cmd.Target == "":
			if strings.HasPrefix(tok, "-") {
				return unknownCmd(raw, fmt.Sprintf("unknown flag %s for !append", tok))
			}
			cmd.Target = tok
			cur = tail
		default:
			cmd.Note = strings.TrimSpace(cur)
			return cmd
		}
	}
	if cmd.Target == "" || cmd.Note == "" {
		return unknownCmd(raw, "usage: !append <task-id> [--after-turn] <note>")
	}
	return cmd
}

func parseTargetAndNote(raw string, kind CommandKind, name, rest string) Command {
	target, tail := cutWord(rest)
	note := strings.TrimSpace(tail)
	if target == "" || strings.HasPrefix(target, "-") || note == "" {
		return unknownCmd(raw, fmt.Sprintf("usage: !%s <task-id> <note>", name))
	}
	return Command{Kind: kind, Raw: raw, Target: target, Note: note}
}

func parseShutdown(raw, rest string) Command {
	cmd := Command{Kind: CmdShutdown, Raw: raw}
	args := strings.Fields(rest)
	for i := 0; i < len(args); i++ {
		tok := args[i]
		switch strings.ToLower(tok) {
		case "now":
			if cmd.ShutdownNow || cmd.ShutdownCancel || cmd.ShutdownWhenIdle || cmd.Target != "" {
				return unknownCmd(raw, "conflicting arguments for !shutdown")
			}
			cmd.ShutdownNow = true
		case "when-idle", "--when-idle", "idle":
			if cmd.ShutdownNow || cmd.ShutdownCancel || cmd.ShutdownWhenIdle || cmd.Target != "" {
				return unknownCmd(raw, "conflicting arguments for !shutdown")
			}
			cmd.ShutdownWhenIdle = true
		case "cancel":
			if cmd.ShutdownNow || cmd.ShutdownCancel || cmd.ShutdownWhenIdle || cmd.Target != "" {
				return unknownCmd(raw, "conflicting arguments for !shutdown")
			}
			cmd.ShutdownCancel = true
		case "after", "--after":
			if cmd.ShutdownNow || cmd.ShutdownCancel || cmd.Target != "" {
				return unknownCmd(raw, "conflicting arguments for !shutdown")
			}
			if i+1 >= len(args) || strings.HasPrefix(args[i+1], "-") {
				return unknownCmd(raw, "usage: !shutdown after <task-id>")
			}
			i++
			cmd.Target = args[i]
		case "--force":
			cmd.ShutdownForce = true
		default:
			if strings.HasPrefix(tok, "-") {
				return unknownCmd(raw, fmt.Sprintf("unknown flag %q for !shutdown", tok))
			}
			if cmd.ShutdownNow || cmd.ShutdownCancel || cmd.ShutdownWhenIdle || cmd.Target != "" {
				return unknownCmd(raw, fmt.Sprintf("unknown argument %q for !shutdown", tok))
			}
			cmd.Target = tok
		}
	}
	return cmd
}

func cutWord(s string) (word, rest string) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", ""
	}
	idx := strings.IndexAny(s, " \t\r\n")
	if idx < 0 {
		return s, ""
	}
	return s[:idx], strings.TrimSpace(s[idx:])
}

func isFlag(tok, name string) bool {
	return tok == name || strings.HasPrefix(tok, name+"=")
}

func takeFlagValue(args []string, idx int, name string) (string, int, string) {
	if strings.HasPrefix(args[idx], name+"=") {
		v := strings.TrimPrefix(args[idx], name+"=")
		if v == "" {
			return "", idx, fmt.Sprintf("missing value for %s", name)
		}
		return v, idx, ""
	}
	if idx+1 >= len(args) || strings.HasPrefix(args[idx+1], "-") {
		return "", idx, fmt.Sprintf("missing value for %s", name)
	}
	return args[idx+1], idx + 1, ""
}

func takeStreamFlagValue(tok, tail, name string) (string, string, string) {
	if strings.HasPrefix(tok, name+"=") {
		v := strings.TrimPrefix(tok, name+"=")
		if v == "" {
			return "", tail, fmt.Sprintf("missing value for %s", name)
		}
		return v, tail, ""
	}
	val, next := cutWord(tail)
	if val == "" || strings.HasPrefix(val, "-") {
		return "", tail, fmt.Sprintf("missing value for %s", name)
	}
	return val, next, ""
}

func setAgent(cmd *Command, raw string) string {
	agent := strings.ToLower(raw)
	if !isValidAgent(agent) {
		return fmt.Sprintf("invalid agent %q (expected agy, codex, or opencode)", raw)
	}
	if cmd.Agent != "" {
		return "agent specified more than once"
	}
	cmd.Agent = agent
	return ""
}

func setModel(cmd *Command, val string) string {
	if cmd.Model != "" {
		return "model specified more than once"
	}
	cmd.Model = val
	return ""
}

func isValidAgent(agent string) bool {
	return agent == "agy" || agent == "codex" || agent == "opencode"
}

// HelpText returns plain-text and HTML help summaries for all ops commands.
func HelpText() (plain string, htmlBody string) {
	items := []struct{ usage, desc string }{
		{"!run <target> [agy|codex|opencode] [model] [-t <template>] [--all-comments] [--auto-shutdown]", "Dispatch a Forgejo issue or comment URL"},
		{"!status", "Show active/recent tasks, activity check, and power state"},
		{"!task <id>", "Show details for a task"},
		{"!logs <id> [lines]", "Show trailing log lines (default 20)"},
		{"!rework <id> [--fresh] [agy|codex|opencode] [--model <m>] [note]", "Rework in existing worktree (use --fresh for a new session)"},
		{"!append <id> [--after-turn] <note>", "Inject a follow-up immediately (or queue with --after-turn)"},
		{"!steer <id> <note>", "Interrupt the current turn and resume with new guidance"},
		{"!stop <id>", "Stop a running task (preserves worktree and session)"},
		{"!cleanup <id>", "Remove the local git worktree"},
		{"!shutdown [after <id>|when-idle|now|cancel] [--force]", "Check activity and power off, or arm shutdown after a task / when idle"},
		{"!config [show|get <key>|set <key> <value>|unset <key>|reload]", "View or change dynamic configuration"},
		{"!help", "Show this help message"},
	}

	var p, h strings.Builder
	p.WriteString("deardev commands (use short ID like 3 or #3 anywhere <id> is accepted):\n")
	h.WriteString("<strong>deardev commands</strong> (use short ID like <code>3</code> or <code>#3</code> anywhere <code>&lt;id&gt;</code> is accepted)<ul>")
	for _, it := range items {
		fmt.Fprintf(&p, "  %s — %s\n", it.usage, it.desc)
		fmt.Fprintf(&h, "<li>%s &mdash; %s</li>", FormatCode(it.usage), EscapeHTML(it.desc))
	}
	h.WriteString("</ul>")
	return strings.TrimRight(p.String(), "\n"), h.String()
}
