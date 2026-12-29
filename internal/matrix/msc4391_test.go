package matrix

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/event/cmdschema"
	"maunium.net/go/mautrix/id"
)

const commandBot = id.UserID("@bot:test")

func TestBotCommandSchemas(t *testing.T) {
	commands := BotCommands([]string{"repo", "owner/repo", "repo", ""})
	want := []string{"new", "run", "issue", "status", "task", "logs", "steer", "fresh", "stop", "clean", "disconnect", "shutdown", "help"}
	var got []string
	for _, ec := range commands {
		if err := ec.Validate(); err != nil {
			t.Fatal(err)
		}
		got = append(got, ec.Command)
	}
	if !slices.Equal(want, got) {
		t.Fatalf("commands = %v", got)
	}
	ec := commands[0]
	if ec.TailParam != "goal" || len(ec.Parameters[0].Schema.Variants) != 3 ||
		!ec.Parameters[0].Schema.AllowsPrimitive(cmdschema.PrimitiveTypeString) {
		t.Fatalf("new schema = %+v", ec)
	}
	for _, driver := range runner.DriverNames() {
		args, err := ec.ParseArguments("repo --agent=" + driver + " --auto_shutdown Fix the login flow")
		if err != nil {
			t.Fatal(err)
		}
		cmd := parseStructuredCommand(&event.MSC4391BotCommandInput{Command: ec.Command, Arguments: args})
		if cmd.Kind != CmdNew || cmd.Agent != driver || cmd.Target != "repo" || !cmd.AutoShutdown || cmd.Note != "Fix the login flow" {
			t.Fatalf("%s schema produces %+v from %s", driver, cmd, args)
		}
	}
	if got := BotCommands(nil)[0].Parameters[0].Schema.Type; got != cmdschema.PrimitiveTypeString {
		t.Fatalf("empty repository list produced %s", got)
	}
}

func TestSyncBotCommands(t *testing.T) {
	var mu sync.Mutex
	type stateEvent struct {
		Type    string          `json:"type"`
		Sender  id.UserID       `json:"sender"`
		Key     string          `json:"state_key"`
		Content json.RawMessage `json:"content"`
	}
	commands := BotCommands(nil)
	oldKey := (&cmdschema.EventContent{Command: "obsolete"}).StateKey(commandBot)
	desiredKey := commands[0].StateKey(commandBot)
	foreign := "foreign-bot-key"
	previousKey := "previously-owned"
	state := map[string]stateEvent{}
	for _, e := range []stateEvent{
		{event.StateMSC4391BotCommand.Type, commandBot, oldKey, json.RawMessage(`{"command":"obsolete"}`)},
		{event.StateMSC4391BotCommand.Type, commandBot, desiredKey, json.RawMessage(`{"command":"new"}`)},
		{event.StateMSC4391BotCommand.Type, "@other:test", foreign, json.RawMessage(`{"command":"untouched"}`)},
		{event.StateMSC4391BotCommand.Type, "@migration:test", previousKey, json.RawMessage(`{"command":"legacy"}`)},
	} {
		state[e.Key] = e
	}
	var writes []string
	forbidden := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/whoami"):
			fmt.Fprint(w, `{"user_id":"@bot:test"}`)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/state"):
			var events []stateEvent
			for _, e := range state {
				events = append(events, e)
			}
			_ = json.NewEncoder(w).Encode(events)
		case r.Method == http.MethodPut:
			if forbidden {
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, `{"errcode":"M_FORBIDDEN","error":"Insufficient power level"}`)
				return
			}
			_, key, ok := strings.Cut(r.URL.Path, "/state/"+event.StateMSC4391BotCommand.Type+"/")
			if !ok {
				t.Error("unexpected state path", r.URL.Path)
			}
			var content json.RawMessage
			if err := json.NewDecoder(r.Body).Decode(&content); err != nil {
				t.Error(err)
			}
			state[key] = stateEvent{event.StateMSC4391BotCommand.Type, commandBot, key, content}
			writes = append(writes, key)
			fmt.Fprint(w, `{"event_id":"$state"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	c := NewClient(server.URL, "token", "!room:test", nil)
	var logs bytes.Buffer
	c.SetLogger(log.New(&logs, "", 0))
	if _, err := c.WhoAmI(t.Context()); err != nil {
		t.Fatal(err)
	}
	keys, err := c.SyncBotCommands(t.Context(), commands, []string{previousKey})
	if err != nil || len(keys) != len(commands) {
		t.Fatalf("registration = %v, %v", keys, err)
	}
	mu.Lock()
	gotWrites := slices.Clone(writes)
	oldContent, legacyContent, foreignContent := state[oldKey].Content, state[previousKey].Content, state[foreign].Content
	mu.Unlock()
	if len(gotWrites) != len(commands)+2 || string(oldContent) != "{}" || string(legacyContent) != "{}" ||
		string(foreignContent) != `{"command":"untouched"}` || slices.Contains(gotWrites, foreign) {
		t.Fatalf("registration writes = %v, obsolete = %s, previous = %s, foreign = %s", gotWrites, oldContent, legacyContent, foreignContent)
	}

	again, err := c.SyncBotCommands(t.Context(), commands, keys)
	if err != nil || !slices.Equal(again, keys) {
		t.Fatalf("second registration = %v, %v", again, err)
	}
	mu.Lock()
	writeCount := len(writes)
	forbidden = true
	mu.Unlock()
	if writeCount != len(gotWrites) {
		t.Fatalf("idempotent sync made %d additional writes", writeCount-len(gotWrites))
	}
	changed := append(slices.Clone(commands), cmdschema.EventContent{Command: "added"})
	for range 2 {
		again, err = c.SyncBotCommands(t.Context(), changed, keys)
		if err != nil || !slices.Equal(again, keys) {
			t.Fatalf("forbidden registration lost keys or failed startup: %v, %v", again, err)
		}
	}
	if strings.Count(logs.String(), "Plaintext ! commands are still available.") != 1 {
		t.Fatalf("expected one permissions warning, got %q", logs.String())
	}
	if _, err := c.SyncBotCommands(t.Context(), []cmdschema.EventContent{{Command: "broken", TailParam: "missing"}}, keys); err == nil {
		t.Fatal("invalid command schema was accepted")
	}
}

func TestStructuredMatrixCommands(t *testing.T) {
	for _, tt := range []struct {
		name, args, target string
		kind               CommandKind
		inThread, inIssue  bool
	}{
		{"new", `{"repo":"owner/repo","goal":"Fix login","agent":"agy","model":"fast","auto_shutdown":true}`, "owner/repo", CmdNew, false, false},
		{"run", `{"agent":"opencode","note":"add tests"}`, "", CmdRun, false, true},
		{"run", `{}`, "", CmdUnknown, true, false},
		{"issue", `{"repo":"owner/repo","title":"Bug report","run":true,"body":"Details"}`, "owner/repo", CmdIssue, false, false},
		{"ps", `{}`, "", CmdStatus, false, false},
		{"info", `{}`, "", CmdTask, true, false},
		{"info", `{}`, "", CmdUnknown, false, false},
		{"logs", `{"target":"#3","lines":200}`, "#3", CmdLogs, false, false},
		{"steer", `{"note":"Use the old API"}`, "", CmdSteer, true, false},
		{"fresh", `{"agent":"pi","target":"#3"}`, "#3", CmdFresh, false, false},
		{"stop", `{"target":"#3"}`, "#3", CmdStop, false, false},
		{"cleanup", `{}`, "", CmdClean, true, false},
		{"close", `{"target":"c3"}`, "c3", CmdDisconnect, false, false},
		{"shutdown", `{}`, "", CmdUnknown, true, false},
		{"shutdown", `{"mode":""}`, "", CmdUnknown, false, false},
		{"shutdown", `{"mode":"after","target":"#3"}`, "#3", CmdShutdown, true, false},
		{"shutdown", `{"mode":"now","force":true}`, "", CmdShutdown, false, false},
		{"help", "", "", CmdHelp, false, false},
		{"other", `{}`, "", CmdUnknown, false, false},
		{"new", `{"repo":"repo"}`, "", CmdUnknown, false, false},
		{"new", `{"repo":"repo","goal":"   "}`, "", CmdUnknown, false, false},
		{"run", `{"target":"repo#3","auto_shutdown":"true"}`, "", CmdUnknown, false, false},
		{"run", `{"target":"repo#3","agent":"robot"}`, "", CmdUnknown, false, false},
		{"run", `{"target":"repo#3","note":null}`, "", CmdUnknown, false, false},
		{"run", `{"target":"one","target":"two"}`, "", CmdUnknown, false, false},
		{"status", `{"target":"#3"}`, "", CmdUnknown, false, false},
		{"help", `null`, "", CmdUnknown, false, false},
		{"help", `[]`, "", CmdUnknown, false, false},
		{"help", `{} {}`, "", CmdUnknown, false, false},
		{"logs", `{"lines":0}`, "", CmdUnknown, true, false},
		{"logs", `{"lines":201}`, "", CmdUnknown, true, false},
		{"logs", `{"lines":"20"}`, "", CmdUnknown, true, false},
		{"logs", `{"lines":1.3}`, "", CmdUnknown, true, false},
		{"shutdown", `{"mode":"cancel","force":true}`, "", CmdUnknown, false, false},
		{"shutdown", `{"mode":"now","target":"#3"}`, "", CmdUnknown, false, false},
		{"shutdown", `{"mode":"after","target":"#3","force":true}`, "", CmdUnknown, false, false},
		{"shutdown", `{"mode":"after"}`, "", CmdUnknown, false, false},
	} {
		t.Run(tt.name+tt.args, func(t *testing.T) {
			msg := &event.MessageEventContent{Body: "!shutdown now --force", MsgType: event.MsgText,
				Mentions:          &event.Mentions{UserIDs: []id.UserID{commandBot}},
				MSC4391BotCommand: &event.MSC4391BotCommandInput{Command: tt.name, Arguments: json.RawMessage(tt.args)}}
			parsed, ok := parseIncomingEvent(msg, commandBot)
			if !ok || !parsed.IsCommand || parsed.StructuredCommand == nil {
				t.Fatalf("parse = %+v, %v", parsed, ok)
			}
			cmd, ok := parsed.CommandInContext(tt.inThread, tt.inIssue)
			if !ok || cmd.Kind != tt.kind || cmd.Target != tt.target || (tt.kind == CmdUnknown && cmd.Error == "") {
				t.Fatalf("command = %+v, %v", cmd, ok)
			}
		})
	}
}

func TestStructuredMatrixCommandMentions(t *testing.T) {
	for _, ec := range BotCommands(nil) {
		args := map[string]string{"shutdown": `{"mode":"now"}`, "new": `{"repo":"repo","goal":"Do a thing"}`, "issue": `{"repo":"repo","title":"Bug"}`,
			"steer": `{"note":"Continue"}`}
		msg := &event.MessageEventContent{Body: "!stop #3",
			MSC4391BotCommand: &event.MSC4391BotCommandInput{Command: ec.Command, Arguments: json.RawMessage(args[ec.Command])}}
		parsed, ok := parseIncomingEvent(msg, commandBot)
		if !ok || parsed.StructuredCommand == nil {
			t.Fatalf("missing structured response for %s", ec.Command)
		}
		if got := parsed.StructuredCommand; commandRequiresMention(CommandKind(ec.Command)) != (got.Kind == CmdUnknown && strings.Contains(got.Error, "Mention")) {
			t.Fatalf("mention check for %s = %+v", ec.Command, got)
		}

		msg.Mentions = &event.Mentions{UserIDs: []id.UserID{"@other:test"}}
		if _, ok := parseIncomingEvent(msg, commandBot); ok {
			t.Fatalf("command for other bot was accepted: %s", ec.Command)
		}
		if _, ok := parseIncomingEvent(msg, ""); ok {
			t.Fatalf("command accepted without WhoAmI: %s", ec.Command)
		}
		msg.MSC4391BotCommand = nil
		if got, ok := parseIncomingEvent(msg, commandBot); !ok || !got.IsCommand || got.StructuredCommand != nil {
			t.Fatalf("plaintext command changed: %+v, %v", got, ok)
		}
	}
}

func TestStructuredCommandSyncNeverUsesBodyFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	makeEvent := func(eventID, command, recipient string) string {
		return fmt.Sprintf(`{"type":"m.room.message","event_id":%q,"sender":"@alice:test",
			"content":{"msgtype":"m.text","body":"!shutdown now --force",
			"org.matrix.msc4391.command":%s,"m.mentions":{"user_ids":[%q]}}}`, eventID, command, recipient)
	}
	events := []string{
		makeEvent("$valid", `{"command":"status","arguments":{}}`, "@bot:test"),
		makeEvent("$other", `{"command":"status","arguments":{}}`, "@other:test"),
		makeEvent("$bad-type", `{"command":3,"arguments":{}}`, "@bot:test"),
		makeEvent("$null", `null`, "@bot:test"),
		makeEvent("$bad-args", `{"command":"logs","arguments":{"lines":false}}`, "@bot:test"),
		makeEvent("$bad-other", `{"command":3,"arguments":{}}`, "@other:test"),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/whoami"):
			fmt.Fprint(w, `{"user_id":"@bot:test"}`)
		case strings.HasSuffix(r.URL.Path, "/filter"):
			fmt.Fprint(w, `{"filter_id":"test"}`)
		case strings.HasSuffix(r.URL.Path, "/sync"):
			fmt.Fprintf(w, `{"next_batch":"after","rooms":{"join":{"!room:test":{"timeline":{"events":[%s]}}}}}`, strings.Join(events, ","))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	want := map[string]CommandKind{"$valid": CmdStatus, "$bad-type": CmdUnknown, "$null": CmdUnknown, "$bad-args": CmdUnknown}
	c := NewClient(srv.URL, "token", "!room:test", []string{"@alice:test"})
	err := c.RunSyncLoopWithHandoff(ctx, "before", func(string) error {
		cancel()
		return nil
	}, func(_ context.Context, msg IncomingMessage) error {
		cmd, ok := msg.CommandInContext(false, false)
		if !ok || !msg.IsCommand || msg.StructuredCommand == nil || cmd.Kind != want[msg.EventID] {
			t.Fatalf("unexpected handoff %s: %+v", msg.EventID, cmd)
		}
		delete(want, msg.EventID)
		return nil
	})
	if !errors.Is(err, context.Canceled) || len(want) != 0 {
		t.Fatalf("sync = %v, unhandled events = %v", err, want)
	}
}

func TestBotCommandPositionalInput(t *testing.T) {
	for _, tc := range []struct {
		input, name, target, note, mode string
		lines                           int
	}{
		{input: "/disconnect c2", name: "disconnect", target: "c2"},
		{input: "/task c1", name: "task", target: "c1"},
		{input: "/logs 3 50", name: "logs", target: "3", lines: 50},
		{input: "/stop 3", name: "stop", target: "3"},
		{input: "/clean 3", name: "clean", target: "3"},
		{input: "/fresh 3 try again", name: "fresh", target: "3", note: "try again"},
		{input: "/run myrepo#3 fix bug", name: "run", target: "myrepo#3", note: "fix bug"},
		{input: "/shutdown cancel", name: "shutdown", mode: "cancel"},
		{input: "/shutdown after c1", name: "shutdown", mode: "after", target: "c1"},
		{input: "/shutdown now", name: "shutdown", mode: "now"},
		{input: "/shutdown when-idle", name: "shutdown", mode: "when-idle"},
		{input: "/new myrepo fix bug", name: "new", target: "myrepo", note: "fix bug"},
		{input: "/steer keep schema", name: "steer", note: "keep schema"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			content, err := structuredCommandKind(tc.name).ParseInput(commandBot, []string{"/", "!"}, tc.input)
			if err != nil || content == nil {
				t.Fatalf("ParseInput: %v", err)
			}
			parsed, ok := parseIncomingEvent(content, commandBot)
			cmd, command := parsed.CommandInContext(true, false)
			if !ok || !command || cmd.Kind != CommandKind(tc.name) || cmd.Target != tc.target ||
				cmd.Note != tc.note || cmd.Lines != tc.lines ||
				cmd.ShutdownCancel != (tc.mode == "cancel") || cmd.ShutdownAfter != (tc.mode == "after") ||
				cmd.ShutdownNow != (tc.mode == "now") || cmd.ShutdownWhenIdle != (tc.mode == "when-idle") {
				t.Fatalf("arguments %s produced %+v", content.MSC4391BotCommand.Arguments, cmd)
			}
		})
	}
}
