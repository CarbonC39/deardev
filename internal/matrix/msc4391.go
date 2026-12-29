package matrix

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/event/cmdschema"
)

// BotCommands describes the same commands offered by the plaintext dispatcher.
func BotCommands(repos []string) []cmdschema.EventContent {
	str := cmdschema.PrimitiveTypeString.Schema()
	boolean := cmdschema.PrimitiveTypeBoolean.Schema()
	repo := str
	var variants []*cmdschema.ParameterSchema
	for _, name := range slices.Compact(slices.Sorted(slices.Values(repos))) {
		if name != "" {
			variants = append(variants, cmdschema.Literal(name))
		}
	}
	if len(variants) > 0 {
		repo = cmdschema.Union(append(variants, str)...)
	}
	var drivers []any
	for _, name := range runner.DriverNames() {
		drivers = append(drivers, name)
	}
	desc := func(text string) *event.ExtensibleTextContainer {
		return event.MakeExtensibleText(text)
	}
	param := func(key string, schema *cmdschema.ParameterSchema, optional bool, description string) *cmdschema.Parameter {
		return &cmdschema.Parameter{Key: key, Schema: schema, Optional: optional, Description: desc(description)}
	}
	target := param("target", str, true, "Task (#3) or connection (c3) ID; optional inside a thread")
	// Mautrix skips optional positional parameters unless they are the tail.
	// Commands with another positional argument advertise the target as required.
	positionalTarget := param("target", str, false, "Task (#3), connection (c3), or issue (repo#3) ID")
	agent := param("agent", cmdschema.Enum(drivers...), true, "Agent driver to use")
	model := param("model", str, true, "Model override for the agent")
	auto := param("auto_shutdown", boolean, true, "Arm safe shutdown after completion")
	note := param("note", str, true, "Additional guidance or context")
	lines := param("lines", cmdschema.PrimitiveTypeInteger.Schema(), true, "Number of trailing log lines (1-200)")
	lines.DefaultValue = float64(defaultLogsLines) // Match the type decoded from JSON state.
	return []cmdschema.EventContent{
		{
			Command:     "new",
			Description: desc("Start a freeform task without a Forgejo issue"),
			TailParam:   "goal",
			Parameters: []*cmdschema.Parameter{
				param("repo", repo, false, "Repository name or alias"),
				param("goal", str, false, "Task goal description"),
				agent, model, auto,
			},
		},
		{
			Command:     "run",
			Description: desc("Dispatch a Forgejo issue or comment"),
			TailParam:   "note",
			Parameters:  []*cmdschema.Parameter{positionalTarget, agent, model, auto, note},
		},
		{
			Command:     "issue",
			Description: desc("Create a Forgejo issue"),
			TailParam:   "body",
			Parameters: []*cmdschema.Parameter{
				param("repo", repo, false, "Repository name or alias"),
				param("title", str, false, "Issue title"),
				param("run", boolean, true, "Dispatch the issue immediately"),
				param("body", str, true, "Issue body text"),
			},
		},
		{
			Command:     "status",
			Aliases:     []string{"ps"},
			Description: desc("Show tasks, connections, and power status"),
		},
		{
			Command:     "task",
			Aliases:     []string{"info"},
			Description: desc("Show task or connection details"),
			TailParam:   "target",
			Parameters:  []*cmdschema.Parameter{target},
		},
		{
			Command:     "logs",
			Description: desc("Show trailing log lines for a task"),
			TailParam:   "lines",
			Parameters:  []*cmdschema.Parameter{positionalTarget, lines},
		},
		{
			Command:     "steer",
			Description: desc("Interrupt the current turn and continue with new guidance"),
			TailParam:   "note",
			Parameters: []*cmdschema.Parameter{
				param("note", str, false, "New guidance for the agent"),
				target,
			},
		},
		{
			Command:     "fresh",
			Description: desc("Start a fresh agent session in the existing worktree"),
			TailParam:   "note",
			Parameters:  []*cmdschema.Parameter{positionalTarget, agent, model, note},
		},
		{
			Command:     "stop",
			Description: desc("Stop a task while keeping its worktree and session"),
			TailParam:   "target",
			Parameters:  []*cmdschema.Parameter{target},
		},
		{
			Command:     "clean",
			Aliases:     []string{"cleanup"},
			Description: desc("Remove the local worktree and task artifacts"),
			TailParam:   "target",
			Parameters:  []*cmdschema.Parameter{target},
		},
		{
			Command:     "disconnect",
			Aliases:     []string{"close"},
			Description: desc("Close a standalone connection"),
			TailParam:   "target",
			Parameters:  []*cmdschema.Parameter{target},
		},
		{
			Command:     "shutdown",
			Description: desc("Shut down safely or arm shutdown after work completes"),
			TailParam:   "target",
			Parameters: []*cmdschema.Parameter{
				param("mode", cmdschema.Enum("when-idle", "now", "after", "cancel"), false, "Shutdown mode (when-idle, now, after, or cancel)"),
				target,
				param("force", boolean, true, "Skip activity checks when shutting down now"),
			},
		},
		{
			Command:     "help",
			Description: desc("Show command reference"),
		},
	}
}

// SyncBotCommands updates owned command state and returns the keys still registered,
// including successful partial changes if a later write fails.
func (c *Client) SyncBotCommands(ctx context.Context, commands []cmdschema.EventContent, previousStateKeys []string) ([]string, error) {
	self := c.getSelfUserID()
	if self == "" {
		return previousStateKeys, errors.New("cannot register Matrix commands before WhoAmI")
	}
	desired := make(map[string]*cmdschema.EventContent, len(commands))
	for i := range commands {
		ec := &commands[i]
		if err := ec.Validate(); err != nil {
			return previousStateKeys, fmt.Errorf("validate Matrix command %q: %w", ec.Command, err)
		}
		key := ec.StateKey(self)
		if desired[key] != nil {
			return previousStateKeys, fmt.Errorf("duplicate Matrix command %q", ec.Command)
		}
		desired[key] = ec
	}
	handleError := func(err error) error {
		if errors.Is(err, mautrix.MForbidden) {
			c.commandsForbidden.Do(func() {
				c.logf("warning: Matrix command registration requires a higher room power level. Plaintext ! commands are still available.")
			})
			return nil
		}
		return err
	}
	cli, err := c.sdkClient()
	if err != nil {
		return previousStateKeys, err
	}
	state, err := cli.StateAsArray(ctx, c.roomID)
	if err != nil {
		return previousStateKeys, handleError(err)
	}

	existing := make(map[string]*event.Event)
	registered := make(map[string]bool)
	for _, ev := range state {
		if ev.Type != event.StateMSC4391BotCommand || ev.StateKey == nil {
			continue
		}
		key := *ev.StateKey
		existing[key] = ev
		if (ev.Sender == self || slices.Contains(previousStateKeys, key)) && len(ev.Content.Raw) > 0 {
			registered[key] = true
		}
	}
	keys := func() []string {
		var result []string
		for key := range registered {
			result = append(result, key)
		}
		slices.Sort(result)
		return result
	}

	for _, ec := range commands {
		key := ec.StateKey(self)
		if ev := existing[key]; ev != nil {
			if ev.Sender != self && !slices.Contains(previousStateKeys, key) {
				continue
			}
			var current cmdschema.EventContent
			if json.Unmarshal(ev.Content.VeryRaw, &current) == nil && current.Equals(&ec) {
				continue
			}
		}
		if _, err := cli.SendStateEvent(ctx, c.roomID, event.StateMSC4391BotCommand, key, ec); err != nil {
			return keys(), handleError(err)
		}
		registered[key] = true
	}
	for _, key := range keys() {
		if desired[key] != nil {
			continue
		}
		if _, err := cli.SendStateEvent(ctx, c.roomID, event.StateMSC4391BotCommand, key, map[string]any{}); err != nil {
			return keys(), handleError(err)
		}
		delete(registered, key)
	}
	return keys(), nil
}

var inboundBotCommands = BotCommands(nil)

func structuredCommandKind(name string) *cmdschema.EventContent {
	for i := range inboundBotCommands {
		ec := &inboundBotCommands[i]
		if ec.Command == name || slices.Contains(ec.Aliases, name) {
			return ec
		}
	}
	return nil
}

func commandRequiresMention(kind CommandKind) bool {
	switch kind {
	case CmdNew, CmdRun, CmdIssue, CmdSteer, CmdFresh, CmdStop, CmdClean, CmdDisconnect, CmdShutdown:
		return true
	default:
		return false
	}
}

func parseStructuredCommand(input *event.MSC4391BotCommandInput) Command {
	raw := "!" + input.Command
	if input.Command == "" {
		return unknownCmd(raw, "Malformed Matrix command. A command name is required.")
	}
	schema := structuredCommandKind(input.Command)
	if schema == nil {
		return unknownCmd(raw, fmt.Sprintf("Unknown Matrix command %q.", input.Command))
	}
	cmd := Command{Kind: CommandKind(schema.Command), Raw: raw}
	args, err := commandArguments(input.Arguments)
	if err != nil {
		return unknownCmd(raw, err.Error())
	}
	var mode string
	if cmd.Kind == CmdLogs {
		cmd.Lines = defaultLogsLines
	}
	for _, param := range schema.Parameters {
		arg, ok := args[param.Key]
		if !ok {
			if param.Optional || param.Key == "target" {
				continue
			}
			return unknownCmd(raw, fmt.Sprintf("Matrix command %s requires %q.", raw, param.Key))
		}
		delete(args, param.Key)
		var destination any
		switch param.Key {
		case "repo", "target":
			destination = &cmd.Target
		case "goal", "note", "body":
			destination = &cmd.Note
		case "title":
			destination = &cmd.Title
		case "agent":
			destination = &cmd.Agent
		case "model":
			destination = &cmd.Model
		case "mode":
			destination = &mode
		case "auto_shutdown":
			destination = &cmd.AutoShutdown
		case "run":
			destination = &cmd.RunIssue
		case "force":
			destination = &cmd.ShutdownForce
		case "lines":
			destination = &cmd.Lines
		}
		if bytes.Equal(arg, []byte("null")) || json.Unmarshal(arg, destination) != nil {
			return unknownCmd(raw, fmt.Sprintf("Invalid value for %q in Matrix command %s.", param.Key, raw))
		}
		if value, ok := destination.(*string); ok {
			*value = strings.TrimSpace(*value)
			if *value == "" && !(param.Optional && param.Key == schema.TailParam) {
				return unknownCmd(raw, fmt.Sprintf("Matrix command %s requires a non-empty %q.", raw, param.Key))
			}
		}
	}
	if len(args) > 0 {
		arg := slices.Sorted(maps.Keys(args))[0]
		return unknownCmd(raw, fmt.Sprintf("Unknown argument %q for Matrix command %s.", arg, raw))
	}
	if cmd.Agent != "" && !runner.IsKnownDriver(cmd.Agent) {
		return unknownCmd(raw, fmt.Sprintf("Invalid agent %q. Choose %s.", cmd.Agent, runner.FormatDriverList(", ")))
	}
	if cmd.Kind == CmdLogs && (cmd.Lines < 1 || cmd.Lines > MaxLogLines) {
		return unknownCmd(raw, fmt.Sprintf("Line count must be between 1 and %d.", MaxLogLines))
	}
	switch mode {
	case "":
	case "after":
		cmd.ShutdownAfter = true
	case "now":
		cmd.ShutdownNow = true
	case "when-idle":
		cmd.ShutdownWhenIdle = true
	case "cancel":
		cmd.ShutdownCancel = true
	default:
		return unknownCmd(raw, fmt.Sprintf("Invalid shutdown mode %q.", mode))
	}
	if (mode != "" && mode != "after" && cmd.Target != "") || (cmd.ShutdownForce && (cmd.ShutdownCancel || cmd.ShutdownWhenIdle || cmd.ShutdownAfter || cmd.Target != "")) {
		return unknownCmd(raw, "Conflicting arguments for !shutdown.")
	}
	return cmd
}

func commandArguments(raw json.RawMessage) (map[string]json.RawMessage, error) {
	args := make(map[string]json.RawMessage)
	if len(raw) == 0 {
		return args, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	objectError := errors.New("Matrix command arguments must be a JSON object.")
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, objectError
	}
	for dec.More() {
		tok, err := dec.Token()
		key, ok := tok.(string)
		if err != nil || !ok {
			return nil, objectError
		}
		if _, duplicate := args[key]; duplicate {
			return nil, fmt.Errorf("Matrix command argument %q appears more than once.", key)
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return nil, objectError
		}
		args[key] = value
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
		return nil, objectError
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, objectError
	}
	return args, nil
}

// CommandInContext binds omissions after the dispatcher resolves the conversation.
func (msg IncomingMessage) CommandInContext(inTaskOrConnection, inIssue bool) (Command, bool) {
	if msg.StructuredCommand == nil {
		return ParseCommandInContext(msg.Body, inTaskOrConnection, inIssue)
	}
	cmd := *msg.StructuredCommand
	if cmd.Target == "" {
		switch cmd.Kind {
		case CmdShutdown:
			if cmd.ShutdownAfter && !inTaskOrConnection {
				cmd = unknownCmd(cmd.Raw, "Shutdown mode \"after\" requires a target outside a connection thread.")
			}
		case CmdRun:
			if !inIssue {
				cmd = unknownCmd(cmd.Raw, "Matrix command !run requires a target or an issue reply.")
			}
		case CmdTask, CmdLogs, CmdSteer, CmdFresh, CmdStop, CmdClean, CmdDisconnect:
			if !inTaskOrConnection {
				cmd = unknownCmd(cmd.Raw, fmt.Sprintf("Matrix command %s requires a target outside a thread.", cmd.Raw))
			}
		}
	}
	return cmd, true
}
