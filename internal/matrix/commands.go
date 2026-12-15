package matrix

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// CommandKind identifies a parsed ops remote command.
type CommandKind string

const (
	CmdIssue    CommandKind = "issue"
	CmdRepo     CommandKind = "repo"
	CmdTemplate CommandKind = "template"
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
	Action           string
	Args             []string
	Title            string
	TemplateKind     string
	RunIssue         bool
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
	return ParseCommandWithReply(text, false)
}

func ParseCommandWithReply(text string, hasReply bool) (Command, bool) {
	trimmed, body := splitCommand(text)
	if !strings.HasPrefix(trimmed, "!") {
		return Command{}, false
	}

	head, rest := cutWord(trimmed)
	if len(head) <= 1 {
		return unknownCmd(trimmed, "empty command"), true
	}

	name := strings.ToLower(head[1:])
	if body != "" {
		switch name {
		case "status", "ps", "task", "logs", "stop", "cleanup", "shutdown", "help":
			return unknownCmd(text, fmt.Sprintf("!%s does not accept a message body", name)), true
		}
	}
	switch name {
	case "repo":
		return parseRepo(text, rest, body), true
	case "template":
		return parseTemplate(text, rest, body), true
	case "issue":
		target, title := cutWord(rest)
		run := false
		if word, tail := cutWord(title); word == "--run" {
			run, title = true, tail
		}
		if target == "" || title == "" || strings.HasPrefix(title, "--") {
			return unknownCmd(text, "usage: !issue <repo> [--run] <title> [-- <body>]"), true
		}
		return Command{Kind: CmdIssue, Raw: text, Target: target, Title: title, Note: body, RunIssue: run}, true
	case "config":
		cmd := parseConfig(trimmed, rest)
		if body != "" {
			if cmd.Kind == CmdConfig && cmd.ConfigAction == "set" {
				cmd.Note = noteWithBody(cmd.Note, body)
			} else if action, key := cutWord(rest); strings.EqualFold(action, "set") {
				cmd = parseConfig(trimmed, action+" "+key+" "+`""`)
				if cmd.Kind == CmdConfig {
					cmd.Note = body
				}
			}
		}
		return cmd, true
	case "run":
		return parseRun(text, rest, body, hasReply), true
	case "status", "ps":
		return parseNoArgs(trimmed, CmdStatus, name, rest), true
	case "task":
		return parseSingleTarget(trimmed, CmdTask, name, rest, hasReply), true
	case "logs":
		return parseLogs(text, rest, hasReply), true
	case "rework":
		return parseRework(text, rest, body, hasReply), true
	case "append":
		return parseAppend(text, rest, body, hasReply), true
	case "steer":
		return parseTargetAndNote(text, CmdSteer, name, rest, body, hasReply), true
	case "stop":
		return parseSingleTarget(trimmed, CmdStop, name, rest, hasReply), true
	case "cleanup":
		return parseSingleTarget(trimmed, CmdCleanup, name, rest, hasReply), true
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

func parseSingleTarget(raw string, kind CommandKind, name, rest string, reply bool) Command {
	if reply && rest == "" {
		return Command{Kind: kind, Raw: raw}
	}
	args := strings.Fields(rest)
	if len(args) != 1 || strings.HasPrefix(args[0], "-") {
		return unknownCmd(raw, fmt.Sprintf("usage: !%s <task-id>", name))
	}
	return Command{Kind: kind, Raw: raw, Target: args[0]}
}

func parseRun(raw, rest, body string, reply bool) Command {
	cmd := Command{Kind: CmdRun, Raw: raw, Note: body}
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
		case cmd.Target == "" && !(reply && (cmd.Agent != "" || isValidAgent(strings.ToLower(tok)) || !looksLikeRunTarget(tok))):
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

	if cmd.Target == "" && !reply {
		return unknownCmd(raw, "usage: !run <repo#issue | comment-url> [agy|codex|opencode] [model]")
	}
	return cmd
}

func looksLikeRunTarget(tok string) bool {
	return strings.ContainsAny(tok, "#/") || strings.HasPrefix(tok, "http://") || strings.HasPrefix(tok, "https://")
}

const MaxLogLines = 5000

func parseLogs(raw, rest string, reply bool) Command {
	args := strings.Fields(rest)
	cmd := Command{Kind: CmdLogs, Raw: raw, Lines: defaultLogsLines}
	if len(args) > 0 && (!reply || strings.ContainsAny(args[0], "#/-")) && !strings.HasPrefix(args[0], "-") {
		cmd.Target, args = args[0], args[1:]
	}
	if len(args) > 1 || !reply && cmd.Target == "" {
		return unknownCmd(raw, "usage: !logs <task-id> [lines]")
	}
	if len(args) == 1 {
		n, err := strconv.Atoi(args[0])
		if err != nil || n <= 0 || n > MaxLogLines {
			return unknownCmd(raw, fmt.Sprintf("invalid line count %q for !logs", args[0]))
		}
		cmd.Lines = n
	}
	return cmd
}

func noteWithBody(note, body string) string {
	if note == "" {
		return body
	}
	if body == "" {
		return note
	}
	return note + "\n" + body
}

func parseRework(raw, rest, body string, reply bool) Command {
	cmd := Command{Kind: CmdRework, Raw: raw, Note: body}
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
		case cmd.Target == "" && !(reply && isValidAgent(strings.ToLower(tok))):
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
			cmd.Note = noteWithBody(cur, body)
			return cmd
		}
	}

	if cmd.Target == "" && !reply {
		return unknownCmd(raw, "usage: !rework <task-id> [--fresh] [agy|codex|opencode] [note]")
	}
	return cmd
}

func parseAppend(raw, rest, body string, reply bool) Command {
	cmd := Command{Kind: CmdAppend, Raw: raw, Note: body}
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
			cmd.Note = noteWithBody(cur, body)
			return cmd
		}
	}
	if cmd.Target == "" && !reply || strings.TrimSpace(cmd.Note) == "" {
		return unknownCmd(raw, "usage: !append <task-id> [--after-turn] <note>")
	}
	return cmd
}

func parseTargetAndNote(raw string, kind CommandKind, name, rest, body string, reply bool) Command {
	target, tail := cutWord(rest)
	note := noteWithBody(tail, body)
	if target == "" && !reply || strings.HasPrefix(target, "-") || strings.TrimSpace(note) == "" {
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
		{"!run <target> [agent] [model] [-t <tmpl>] [--all-comments] [--auto-shutdown] [-- <note>]", "Dispatch a Forgejo issue or comment URL"},
		{"!issue <repo> [--run] <title> [-- <body>]", "Create a Forgejo issue (quote-reply !run to dispatch)"},
		{"!status", "Show active/recent tasks, idle check, and power state"},
		{"!task <id>", "Show details for a task"},
		{"!logs <id> [lines]", "Show trailing log lines (default 20)"},
		{"!append <id> [--after-turn] [-- <note>]", "Inject a follow-up now (or queue with --after-turn)"},
		{"!steer <id> [-- <note>]", "Interrupt current turn and resume with guidance"},
		{"!rework <id> [--fresh] [agent] [--model <m>] [-- <note>]", "Rework in existing worktree (--fresh for new session)"},
		{"!stop <id>", "Stop a running task (preserves worktree and session)"},
		{"!cleanup <id>", "Remove the local git worktree"},
		{"!shutdown [after <id>|when-idle|now|cancel] [--force]", "Check activity and power off, or arm post-task shutdown"},
		{"!repo [list|add [target]|rm <target>]", "List, scan/add, or unlink managed repositories"},
		{"!template [list|show <name>|save <name> [--kind k] -- <body>|rm <name>]", "Manage prompt templates"},
		{"!config [show|get <k>|set <k> <v>|unset <k>|reload]", "View or change dynamic configuration"},
		{"!help", "Show this help message"},
	}

	const tipPlain = "Tip: Use short IDs (3 or #3), or quote-reply an issue/task message to omit <target>/<id>. Use `-- <text>` for single-line notes/bodies."
	const tipHTML = "<strong>deardev commands</strong><br>Tip: Use short IDs (<code>3</code> or <code>#3</code>), or quote-reply an issue/task message to omit <code>&lt;target&gt;</code>/<code>&lt;id&gt;</code>. Use <code>-- &lt;text&gt;</code> for single-line notes/bodies.<ul>"

	var p, h strings.Builder
	p.WriteString("deardev commands\n")
	p.WriteString(tipPlain)
	p.WriteString("\n")
	h.WriteString(tipHTML)
	for _, it := range items {
		fmt.Fprintf(&p, "  %s — %s\n", it.usage, it.desc)
		fmt.Fprintf(&h, "<li>%s &mdash; %s</li>", FormatCode(it.usage), EscapeHTML(it.desc))
	}
	h.WriteString("</ul>")
	return strings.TrimRight(p.String(), "\n"), h.String()
}

// splitCommand separates the command header from literal message content.
func splitCommand(text string) (string, string) {
	header, tail, multiline := strings.Cut(text, "\n")
	header = strings.TrimSuffix(header, "\r")
	lines := strings.Split(tail, "\n")
	if !multiline {
		lines = nil
	}
	space := func(r rune) bool { return unicode.IsSpace(r) }
	for pos := 0; pos < len(header); {
		pos += len(header[pos:]) - len(strings.TrimLeftFunc(header[pos:], space))
		end := strings.IndexFunc(header[pos:], space)
		if end < 0 {
			end = len(header) - pos
		}
		if header[pos:pos+end] == "--" {
			inline := header[pos+end:]
			if len(inline) > 0 {
				_, size := utf8.DecodeRuneInString(inline)
				inline = inline[size:]
			}
			if strings.TrimSpace(inline) != "" {
				lines = append([]string{inline}, lines...)
			}
			header = header[:pos]
			break
		}
		pos += end
	}
	for len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1]) == "" {
		lines = lines[:len(lines)-1]
	}
	return strings.TrimSpace(header), strings.Join(lines, "\n")
}

func parseRepo(raw, rest, body string) Command {
	action, tail := cutWord(rest)
	args := strings.Fields(tail)
	if body == "" {
		switch action {
		case "", "list":
			if len(args) == 0 {
				return Command{Kind: CmdRepo, Raw: raw, Action: "list"}
			}
		case "add":
			return Command{Kind: CmdRepo, Raw: raw, Action: action, Args: args}
		case "rm":
			if len(args) == 1 {
				return Command{Kind: CmdRepo, Raw: raw, Action: action, Target: args[0]}
			}
		}
	}
	return unknownCmd(raw, "usage: !repo [list|add [<dir-or-owner/repo> [--name <owner/repo>] [--base <branch>] [--alias <alias>]]|rm <target>]")
}

func parseTemplate(raw, rest, body string) Command {
	action, tail := cutWord(rest)
	args := strings.Fields(tail)
	cmd := Command{Kind: CmdTemplate, Raw: raw, Action: action, Note: body}
	switch action {
	case "", "list":
		cmd.Action = "list"
		if len(args) == 0 && body == "" {
			return cmd
		}
	case "show", "rm":
		if len(args) == 1 && body == "" {
			cmd.Target = args[0]
			return cmd
		}
	case "save":
		if (len(args) == 1 || len(args) == 3 && args[1] == "--kind") && strings.TrimSpace(body) != "" {
			cmd.Target = args[0]
			if len(args) == 3 {
				cmd.TemplateKind = args[2]
			}
			return cmd
		}
	default:
		if len(args) == 0 && body == "" {
			cmd.Action, cmd.Target = "show", action
			return cmd
		}
	}
	return unknownCmd(raw, "usage: !template [list|show <name>|save <name> [--kind <kind>] -- <body>|rm <name>]")
}
