package matrix

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"craft.lomia.uk/CarbonC/deardev/internal/runner"
)

// CommandKind identifies a parsed ops remote command.
type CommandKind string

const (
	CmdRun        CommandKind = "run"
	CmdNew        CommandKind = "new"
	CmdIssue      CommandKind = "issue"
	CmdStatus     CommandKind = "status"
	CmdTask       CommandKind = "task"
	CmdDisconnect CommandKind = "disconnect"
	CmdLogs       CommandKind = "logs"
	CmdSteer      CommandKind = "steer"
	CmdFresh      CommandKind = "fresh"
	CmdStop       CommandKind = "stop"
	CmdClean      CommandKind = "clean"
	CmdShutdown   CommandKind = "shutdown"
	CmdHelp       CommandKind = "help"
	CmdUnknown    CommandKind = "unknown"
)

const (
	defaultLogsLines = 20
	// MaxLogLines bounds !logs output so replies stay readable in Matrix clients.
	MaxLogLines = 200
)

// Command holds a parsed Matrix ops remote command.
type Command struct {
	Kind             CommandKind
	Raw              string
	Target           string
	Title            string
	RunIssue         bool
	Agent            string
	Model            string
	AutoShutdown     bool
	Lines            int
	Note             string
	ShutdownNow      bool
	ShutdownWhenIdle bool
	ShutdownCancel   bool
	ShutdownForce    bool
	ShutdownAfter    bool
	Error            string
}

// ParseCommand parses a !-prefixed Matrix command without thread or reply context.
// Non-command messages return (zero, false).
func ParseCommand(body string) (Command, bool) {
	return ParseCommandInContext(body, false, false)
}

// ParseCommandInContext parses a !-prefixed Matrix command, enabling shorthand
// omissions when the message was sent inside a task thread/reply or issue reply.
func ParseCommandInContext(body string, inTaskContext, inIssueContext bool) (Command, bool) {
	trimmed, noteBody, hasSep := splitCommand(body)
	if !strings.HasPrefix(trimmed, "!") {
		return Command{}, false
	}

	head, rest := cutWord(trimmed)
	if len(head) <= 1 {
		return unknownCmd(trimmed, "empty command"), true
	}

	name := strings.ToLower(head[1:])
	if noteBody != "" {
		switch name {
		case "status", "ps", "task", "info", "disconnect", "close", "logs", "stop", "clean", "cleanup", "shutdown", "help":
			return unknownCmd(body, fmt.Sprintf("!%s does not accept a message body", name)), true
		}
	}

	switch name {
	case "run":
		return parseRun(body, rest, noteBody, inIssueContext), true
	case "new":
		return parseNew(body, rest, noteBody, hasSep), true
	case "issue":
		return parseIssue(body, rest, noteBody), true
	case "status", "ps":
		return parseNoArgs(trimmed, CmdStatus, name, rest), true
	case "task", "info":
		return parseSingleTarget(trimmed, CmdTask, name, rest, inTaskContext), true
	case "disconnect", "close":
		return parseSingleTarget(trimmed, CmdDisconnect, name, rest, inTaskContext), true
	case "logs":
		return parseLogs(body, rest, inTaskContext), true
	case "steer":
		return parseSteer(body, rest, noteBody, hasSep, inTaskContext), true
	case "fresh":
		return parseFresh(body, rest, noteBody, inTaskContext), true
	case "stop":
		return parseSingleTarget(trimmed, CmdStop, name, rest, inTaskContext), true
	case "clean", "cleanup":
		return parseSingleTarget(trimmed, CmdClean, name, rest, inTaskContext), true
	case "shutdown":
		return parseShutdown(trimmed, rest, inTaskContext), true
	case "help":
		return parseNoArgs(trimmed, CmdHelp, name, rest), true
	default:
		return unknownCmd(trimmed, fmt.Sprintf("unknown command !%s", name)), true
	}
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

func parseSingleTarget(raw string, kind CommandKind, name, rest string, inTaskContext bool) Command {
	if inTaskContext && strings.TrimSpace(rest) == "" {
		return Command{Kind: kind, Raw: raw}
	}
	args := strings.Fields(rest)
	if len(args) != 1 || strings.HasPrefix(args[0], "-") {
		return unknownCmd(raw, fmt.Sprintf("usage: !%s <id>", name))
	}
	return Command{Kind: kind, Raw: raw, Target: args[0]}
}

func parseIssue(raw, rest, body string) Command {
	target, title := cutWord(rest)
	run := false
	if word, tail := cutWord(title); word == "--run" {
		run, title = true, tail
	}
	if target == "" || title == "" || strings.HasPrefix(title, "--") {
		return unknownCmd(raw, "usage: !issue <repo> [--run] <title> [-- <body>]")
	}
	return Command{Kind: CmdIssue, Raw: raw, Target: target, Title: title, Note: body, RunIssue: run}
}

func parseRun(raw, rest, body string, inIssueContext bool) Command {
	cmd := Command{Kind: CmdRun, Raw: raw, Note: body}
	args := strings.Fields(rest)

	for i := 0; i < len(args); i++ {
		tok := args[i]
		switch {
		case tok == "--auto-shutdown":
			cmd.AutoShutdown = true
		case isFlag(tok, "--agent") || isFlag(tok, "-a"):
			flagName := "--agent"
			if isFlag(tok, "-a") {
				flagName = "-a"
			}
			val, next, errMsg := takeFlagValue(args, i, flagName)
			if errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			i = next
			if errMsg := setAgent(&cmd, val); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
		case isFlag(tok, "--model") || isFlag(tok, "-m"):
			flagName := "--model"
			if isFlag(tok, "-m") {
				flagName = "-m"
			}
			val, next, errMsg := takeFlagValue(args, i, flagName)
			if errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			i = next
			if errMsg := setModel(&cmd, val); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
		case strings.HasPrefix(tok, "-"):
			return unknownCmd(raw, fmt.Sprintf("unknown flag %s for !run", tok))
		case cmd.Target == "" && !(inIssueContext && (cmd.Agent != "" || runner.IsKnownDriver(strings.ToLower(tok)) || !looksLikeRunTarget(tok))):
			cmd.Target = tok
		case runner.IsKnownDriver(strings.ToLower(tok)) && cmd.Agent == "":
			if errMsg := setAgent(&cmd, tok); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
		case cmd.Model == "":
			cmd.Model = tok
		default:
			return unknownCmd(raw, fmt.Sprintf("unexpected argument %q for !run", tok))
		}
	}

	if cmd.Target == "" && !inIssueContext {
		return unknownCmd(raw, "usage: !run <repo#issue | comment-url> ["+runner.FormatDriverList("|")+"] [model] [--auto-shutdown] [-- <note>]")
	}
	return cmd
}

func parseNew(raw, rest, body string, hasSep bool) Command {
	cmd := Command{Kind: CmdNew, Raw: raw, Note: body}
	repo, cur := cutWord(rest)
	if repo == "" || strings.HasPrefix(repo, "-") {
		return unknownCmd(raw, "usage: !new <repo> [-a <agent>] [-m <model>] [--auto-shutdown] <goal...>")
	}
	cmd.Target = repo

	// Parse leading options cleanly so normal goals immediately after <repo>
	// (including words that match driver names) are never swallowed as an agent.
	for cur != "" {
		tok, tail := cutWord(cur)
		switch {
		case tok == "--auto-shutdown":
			cmd.AutoShutdown = true
			cur = tail
		case isFlag(tok, "--agent") || isFlag(tok, "-a"):
			flagName := "--agent"
			if isFlag(tok, "-a") {
				flagName = "-a"
			}
			val, nextCur, errMsg := takeStreamFlagValue(tok, tail, flagName)
			if errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			if errMsg := setAgent(&cmd, val); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			cur = nextCur
		case isFlag(tok, "--model") || isFlag(tok, "-m"):
			flagName := "--model"
			if isFlag(tok, "-m") {
				flagName = "-m"
			}
			val, nextCur, errMsg := takeStreamFlagValue(tok, tail, flagName)
			if errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			if errMsg := setModel(&cmd, val); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			cur = nextCur
		case strings.HasPrefix(tok, "--"):
			return unknownCmd(raw, fmt.Sprintf("unknown flag %s for !new", tok))
		default:
			if !hasSep {
				// Without `--`, treat the rest verbatim as the goal text.
				cmd.Note = noteWithBody(cur, body)
				cur = ""
			} else if cmd.Agent == "" && runner.IsKnownDriver(strings.ToLower(tok)) {
				// With explicit `-- <goal>`, allow positional [agent] [model].
				if errMsg := setAgent(&cmd, tok); errMsg != "" {
					return unknownCmd(raw, errMsg)
				}
				cur = tail
			} else if cmd.Model == "" && cmd.Agent != "" {
				cmd.Model = tok
				cur = tail
			} else {
				return unknownCmd(raw, fmt.Sprintf("unexpected argument %q before -- in !new", tok))
			}
		}
	}

	if strings.TrimSpace(cmd.Note) == "" {
		return unknownCmd(raw, "usage: !new <repo> [-a <agent>] [-m <model>] [--auto-shutdown] <goal...>")
	}
	return cmd
}

func looksLikeRunTarget(tok string) bool {
	return strings.ContainsAny(tok, "#/") || strings.HasPrefix(tok, "http://") || strings.HasPrefix(tok, "https://")
}

func parseLogs(raw, rest string, inTaskContext bool) Command {
	args := strings.Fields(rest)
	cmd := Command{Kind: CmdLogs, Raw: raw, Lines: defaultLogsLines}
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		if !inTaskContext || len(args) == 2 || strings.ContainsAny(args[0], "#/-") || !isInteger(args[0]) {
			cmd.Target, args = args[0], args[1:]
		}
	}
	if len(args) > 1 || (!inTaskContext && cmd.Target == "") {
		return unknownCmd(raw, "usage: !logs [task-id] [lines]")
	}
	if len(args) == 1 {
		n, err := strconv.Atoi(args[0])
		if err != nil || n <= 0 || n > MaxLogLines {
			return unknownCmd(raw, fmt.Sprintf("invalid line count %q for !logs (1..%d)", args[0], MaxLogLines))
		}
		cmd.Lines = n
	}
	return cmd
}

func isInteger(s string) bool {
	_, err := strconv.Atoi(s)
	return err == nil
}

func parseSteer(raw, rest, body string, hasSep, inTaskContext bool) Command {
	if inTaskContext {
		// In a task thread, `!steer keep the database schema` works directly without `--` or `<id>`.
		if hasSep {
			target, extra := cutWord(rest)
			if extra != "" || strings.HasPrefix(target, "-") {
				return unknownCmd(raw, "usage: !steer [task-id] [-- <note>]")
			}
			if strings.TrimSpace(body) == "" {
				return unknownCmd(raw, "usage: !steer [task-id] [-- <note>]")
			}
			return Command{Kind: CmdSteer, Raw: raw, Target: target, Note: body}
		}
		note := noteWithBody(rest, body)
		if strings.TrimSpace(note) == "" {
			return unknownCmd(raw, "usage: !steer [task-id] [-- <note>]")
		}
		return Command{Kind: CmdSteer, Raw: raw, Note: note}
	}

	target, tail := cutWord(rest)
	note := noteWithBody(tail, body)
	if target == "" || strings.HasPrefix(target, "-") || strings.TrimSpace(note) == "" {
		return unknownCmd(raw, "usage: !steer <task-id> [-- <note>]")
	}
	return Command{Kind: CmdSteer, Raw: raw, Target: target, Note: note}
}

func parseFresh(raw, rest, body string, inTaskContext bool) Command {
	cmd := Command{Kind: CmdFresh, Raw: raw, Note: body}
	cur := strings.TrimSpace(rest)

	for cur != "" {
		tok, tail := cutWord(cur)
		switch {
		case isFlag(tok, "--agent") || isFlag(tok, "-a"):
			flagName := "--agent"
			if isFlag(tok, "-a") {
				flagName = "-a"
			}
			val, nextCur, errMsg := takeStreamFlagValue(tok, tail, flagName)
			if errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			if errMsg := setAgent(&cmd, val); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			cur = nextCur
		case isFlag(tok, "--model") || isFlag(tok, "-m"):
			flagName := "--model"
			if isFlag(tok, "-m") {
				flagName = "-m"
			}
			val, nextCur, errMsg := takeStreamFlagValue(tok, tail, flagName)
			if errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			if errMsg := setModel(&cmd, val); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			cur = nextCur
		case strings.HasPrefix(tok, "-"):
			return unknownCmd(raw, fmt.Sprintf("unknown flag %s for !fresh", tok))
		case cmd.Target == "" && !(inTaskContext && runner.IsKnownDriver(strings.ToLower(tok))):
			cmd.Target = tok
			cur = tail
		case cmd.Agent == "" && runner.IsKnownDriver(strings.ToLower(tok)):
			if errMsg := setAgent(&cmd, tok); errMsg != "" {
				return unknownCmd(raw, errMsg)
			}
			cur = tail
		default:
			return unknownCmd(raw, fmt.Sprintf("unexpected argument %q for !fresh (use -- <note>)", tok))
		}
	}

	if cmd.Target == "" && !inTaskContext {
		return unknownCmd(raw, "usage: !fresh <task-id> [--agent <a>] [--model <m>] [-- <note>]")
	}
	return cmd
}

func parseShutdown(raw, rest string, inThread bool) Command {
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
			if cmd.ShutdownNow || cmd.ShutdownCancel || cmd.ShutdownWhenIdle || cmd.Target != "" {
				return unknownCmd(raw, "conflicting arguments for !shutdown")
			}
			if inThread && len(args) == 1 {
				cmd.ShutdownAfter = true
				return cmd
			}
			if i+1 >= len(args) || strings.HasPrefix(args[i+1], "-") {
				return unknownCmd(raw, "usage: !shutdown after <task-id or connection short ID>")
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

func noteWithBody(note, body string) string {
	if note == "" {
		return body
	}
	if body == "" {
		return note
	}
	return note + "\n" + body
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
	if v, ok := strings.CutPrefix(args[idx], name+"="); ok {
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
	if v, ok := strings.CutPrefix(tok, name+"="); ok {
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
	agent := strings.ToLower(strings.TrimSpace(raw))
	if !runner.IsKnownDriver(agent) {
		return fmt.Sprintf("invalid agent %q (expected %s)", raw, runner.FormatDriverList(", "))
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

// HelpText returns plain-text and HTML help summaries tailored for Matrix clients.
func HelpText() (plain string, htmlBody string) {
	type item struct{ usage, desc string }
	sections := []struct {
		title string
		items []item
	}{
		{
			title: "Start tasks",
			items: []item{
				{"!new <repo> [-a <agent>] [-m <model>] [--auto-shutdown] <goal>", "Start a freeform task without an issue; also supports !new <repo> [agent] [model] -- <goal>"},
				{"!run <repo#issue|URL> [agent] [model] [--auto-shutdown] [-- <note>]", "Run a Forgejo issue or comment"},
				{"!issue <repo> [--run] <title> [-- <body>]", "Create a Forgejo issue (add --run to dispatch immediately)"},
			},
		},
		{
			title: "Inspect & guide",
			items: []item{
				{"!status", "Show tasks, connections, and power status (alias !ps)"},
				{"!task [id]", "Show task or connection details (alias !info)"},
				{"!logs [id] [N]", "Show the last N log lines (default 20, max 200)"},
				{"!steer [id] [-- <note>]", "Interrupt the current turn and continue with new guidance (in-thread: !steer <note>)"},
				{"!fresh [id] [--agent <a>] [--model <m>] [-- <note>]", "Start a fresh agent session in the existing worktree"},
			},
		},
		{
			title: "Control & maintenance",
			items: []item{
				{"!disconnect [cN]", "Close a standalone connection (alias !close)"},
				{"!stop [id]", "Stop a task while keeping its worktree and session"},
				{"!clean [id]", "Remove the local worktree and task artifacts (alias !cleanup)"},
				{"!shutdown [after <id>|when-idle|now|cancel] [--force]", "Shut down safely or arm shutdown after a task or a connection's mx done"},
				{"!help", "Show this help"},
			},
		},
	}

	const intro = "Reply directly in a task or connection thread to continue the conversation without a `!` prefix."
	const tip = "Use #3 for tasks and c3 for connections. Inside a thread, omit the ID to refer to that thread. For !new, use -a <agent> or -- so the first word of your goal is not parsed as an agent."

	var p, h strings.Builder
	p.WriteString("deardev command reference\n")
	p.WriteString(intro + "\n")
	h.WriteString("<strong>deardev command reference</strong><p>")
	h.WriteString(EscapeHTML(intro))
	h.WriteString("</p>")

	for _, sec := range sections {
		fmt.Fprintf(&p, "\n%s:\n", sec.title)
		fmt.Fprintf(&h, "<h5>%s</h5><ul>", EscapeHTML(sec.title))
		for _, it := range sec.items {
			fmt.Fprintf(&p, "  %s — %s\n", it.usage, it.desc)
			fmt.Fprintf(&h, "<li>%s &mdash; %s</li>", FormatCode(it.usage), EscapeHTML(it.desc))
		}
		h.WriteString("</ul>")
	}

	p.WriteString("\n" + tip)
	h.WriteString("<p>" + EscapeHTML(tip) + "</p>")
	return p.String(), h.String()
}

// splitCommand separates the command header from literal message body content
// (either after a `--` separator or on subsequent lines).
func splitCommand(text string) (header, body string, hasSep bool) {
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
			hasSep = true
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
	return strings.TrimSpace(header), strings.Join(lines, "\n"), hasSep
}
