package matrix

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"maunium.net/go/mautrix/event"
)

func TestWhoAmIAndSend(t *testing.T) {
	var mu sync.Mutex
	var sentBodies []map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") != "Bearer test-token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN_TOKEN","error":"bad token"}`))
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/_matrix/client/v3/account/whoami":
			_, _ = w.Write([]byte(`{"user_id":"@bot:example.com"}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/send/m.room.message/"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			sentBodies = append(sentBodies, body)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"event_id":"$ev1"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "test-token", "!ops:example.com", []string{"@cc:example.com"})
	uid, err := c.WhoAmI(context.Background())
	if err != nil {
		t.Fatalf("WhoAmI failed: %v", err)
	}
	if uid != "@bot:example.com" {
		t.Fatalf("WhoAmI = %q, want @bot:example.com", uid)
	}

	if id, err := c.SendText(context.Background(), "hello"); err != nil || id != "$ev1" {
		t.Fatalf("SendText failed: %v", err)
	}
	if id, err := c.SendHTML(context.Background(), "hello", "<strong>hello</strong>"); err != nil || id != "$ev1" {
		t.Fatalf("SendHTML failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(sentBodies) != 2 {
		t.Fatalf("expected 2 sent messages, got %d", len(sentBodies))
	}
	if sentBodies[0]["body"] != "hello" || sentBodies[0]["msgtype"] != "m.text" {
		t.Fatalf("unexpected plain payload: %+v", sentBodies[0])
	}
	if sentBodies[1]["format"] != "org.matrix.custom.html" || sentBodies[1]["formatted_body"] != "<strong>hello</strong>" {
		t.Fatalf("unexpected html payload: %+v", sentBodies[1])
	}
}

func TestRunSyncLoopColdStartAndFiltering(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	syncCalls := 0
	var tokens []string
	var received []IncomingMessage

	nowMs := time.Now().UnixMilli()
	oldMs := time.Now().Add(-10 * time.Minute).UnixMilli()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/_matrix/client/v3/account/whoami":
			_, _ = w.Write([]byte(`{"user_id":"@bot:example.com"}`))
		case strings.HasSuffix(r.URL.Path, "/filter"):
			_, _ = w.Write([]byte(`{"filter_id":"f1"}`))
		case r.URL.Path == "/_matrix/client/v3/sync":
			mu.Lock()
			syncCalls++
			call := syncCalls
			mu.Unlock()

			switch call {
			case 1:
				// Cold start (timeout=0): historical command MUST NOT be replayed.
				_, _ = w.Write([]byte(`{
					"next_batch": "batch_1",
					"rooms": {"join": {"!ops:example.com": {"timeline": {"events": [
						{"event_id":"$old","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"!shutdown"}}
					]}}}}
				}`))
			case 2:
				// Live sync: mix of normal chat, self message, stale message, other room, unauthorized user, and valid command.
				_, _ = w.Write([]byte(`{
					"next_batch": "batch_2",
					"rooms": {"join": {
						"!other:example.com": {"timeline": {"events": [
							{"event_id":"$wrongroom","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"!status"}}
						]}},
						"!ops:example.com": {"timeline": {"events": [
							{"event_id":"$chat","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"just chatting"}},
							{"event_id":"$self","type":"m.room.message","sender":"@bot:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"!status"}},
							{"event_id":"$stranger","type":"m.room.message","sender":"@evil:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"!shutdown"}},
							{"event_id":"$stale","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(oldMs) + `,"content":{"msgtype":"m.text","body":"!shutdown"}},
							{"event_id":"$ok","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"  !status  "}}
						]}}
					}}
				}`))
			default:
				cancel()
				_, _ = w.Write([]byte(`{"next_batch":"batch_2"}`))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "tok", "!ops:example.com", []string{"@cc:example.com"})
	err := c.RunSyncLoop(ctx, "", func(next string) {
		mu.Lock()
		tokens = append(tokens, next)
		mu.Unlock()
	}, func(_ context.Context, msg IncomingMessage) {
		mu.Lock()
		received = append(received, msg)
		mu.Unlock()
		cancel()
	})
	if err != nil && err != context.Canceled {
		t.Fatalf("RunSyncLoop error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 || received[0].EventID != "$ok" || received[0].Body != "  !status  " {
		t.Fatalf("unexpected received messages: %+v", received)
	}
	if received[0].Timestamp.IsZero() {
		t.Fatalf("expected non-zero timestamp")
	}
	if len(tokens) == 0 || tokens[0] != "batch_1" {
		t.Fatalf("expected batch_1 saved on cold start, got %v", tokens)
	}
}

func TestParseCommand(t *testing.T) {
	if _, ok := ParseCommand("hello world"); ok {
		t.Fatal("non-command should return ok=false")
	}

	tests := []struct {
		name  string
		input string
		check func(t *testing.T, cmd Command)
	}{
		{
			name:  "run shorthand with agent and model",
			input: "!run demo#42 codex gpt-5 --all-comments --auto-shutdown",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdRun || c.Target != "demo#42" || c.Agent != "codex" || c.Model != "gpt-5" || !c.AllComments || !c.AutoShutdown {
					t.Fatalf("unexpected run cmd: %+v", c)
				}
			},
		},
		{
			name:  "run comment url with flags",
			input: "!run https://forge.example/cc/demo/issues/42#issuecomment-88 --agent=agy --model gemini-pro",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdRun || c.Agent != "agy" || c.Model != "gemini-pro" || !strings.HasSuffix(c.Target, "#issuecomment-88") {
					t.Fatalf("unexpected run cmd: %+v", c)
				}
			},
		},
		{
			name:  "status alias",
			input: "!ps",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdStatus {
					t.Fatalf("got %s, want status", c.Kind)
				}
			},
		},
		{
			name:  "logs default and explicit",
			input: "!logs cc-demo-42 50",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdLogs || c.Target != "cc-demo-42" || c.Lines != 50 {
					t.Fatalf("unexpected logs cmd: %+v", c)
				}
			},
		},
		{
			name:  "rework with fresh, agent, multiline note",
			input: "!rework cc-demo-42 --fresh opencode --model=m1 line one\nline two",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdRework || c.Target != "cc-demo-42" || !c.Fresh || c.Agent != "opencode" || c.Model != "m1" || c.Note != "line one\nline two" {
					t.Fatalf("unexpected rework cmd: %+v", c)
				}
			},
		},
		{
			name:  "append and steer preserve note",
			input: "!append cc-demo-42 don't touch migrations\nadd test",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdAppend || c.Target != "cc-demo-42" || c.Note != "don't touch migrations\nadd test" {
					t.Fatalf("unexpected append cmd: %+v", c)
				}
			},
		},
		{
			name:  "stop and cleanup",
			input: "!stop cc-demo-42",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdStop || c.Target != "cc-demo-42" {
					t.Fatalf("unexpected stop cmd: %+v", c)
				}
			},
		},
		{
			name:  "shutdown modes",
			input: "!shutdown now --force",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdShutdown || !c.ShutdownNow || !c.ShutdownForce || c.ShutdownCancel {
					t.Fatalf("unexpected shutdown cmd: %+v", c)
				}
			},
		},
		{
			name:  "shutdown cancel",
			input: "!shutdown cancel",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdShutdown || !c.ShutdownCancel {
					t.Fatalf("unexpected shutdown cancel cmd: %+v", c)
				}
			},
		},
		{
			name:  "rework with markdown bullet note",
			input: "!rework cc-demo-42\n- fix race\n- add test",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdRework || c.Target != "cc-demo-42" || c.Note != "- fix race\n- add test" {
					t.Fatalf("unexpected rework bullet cmd: %+v", c)
				}
			},
		},
		{
			name:  "run with template flag",
			input: "!run demo#42 -t foreman agy",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdRun || c.Target != "demo#42" || c.Template != "foreman" || c.Agent != "agy" {
					t.Fatalf("unexpected run -t cmd: %+v", c)
				}
			},
		},
		{
			name:  "append with after-turn flag",
			input: "!append cc-demo-42 --after-turn check docs",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdAppend || c.Target != "cc-demo-42" || !c.AfterTurn || c.Note != "check docs" {
					t.Fatalf("unexpected append --after-turn cmd: %+v", c)
				}
			},
		},
		{
			name:  "shutdown after task",
			input: "!shutdown after cc-demo-42",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdShutdown || c.Target != "cc-demo-42" || c.ShutdownNow || c.ShutdownCancel {
					t.Fatalf("unexpected shutdown after cmd: %+v", c)
				}
			},
		},
		{
			name:  "shutdown shorthand task id",
			input: "!shutdown cc-demo-42",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdShutdown || c.Target != "cc-demo-42" {
					t.Fatalf("unexpected shutdown shorthand cmd: %+v", c)
				}
			},
		},
		{
			name:  "shutdown when-idle",
			input: "!shutdown when-idle",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdShutdown || !c.ShutdownWhenIdle || c.ShutdownNow || c.ShutdownCancel {
					t.Fatalf("unexpected shutdown when-idle cmd: %+v", c)
				}
			},
		},
		{
			name:  "unknown command",
			input: "!nope",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdUnknown || c.Error == "" {
					t.Fatalf("expected CmdUnknown with error, got %+v", c)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd, ok := ParseCommand(tc.input)
			if !ok {
				t.Fatalf("expected ok=true for %q", tc.input)
			}
			tc.check(t, cmd)
		})
	}
}

func TestHelpTextAndFormatters(t *testing.T) {
	plain, htmlBody := HelpText()
	if !strings.Contains(plain, "!stop") || !strings.Contains(plain, "new session") {
		t.Fatalf("unexpected help text: %s", plain)
	}
	if !strings.Contains(htmlBody, "<strong>") || !strings.Contains(htmlBody, "<code>") {
		t.Fatalf("unexpected html help: %s", htmlBody)
	}
	if got := FormatLink("javascript:alert(1)", "x"); strings.Contains(got, "href=") {
		t.Fatalf("FormatLink must reject non-http schemes, got %q", got)
	}
	if got := FormatLink("https://example.com", "ok"); !strings.Contains(got, `href="https://example.com"`) {
		t.Fatalf("unexpected FormatLink output: %q", got)
	}
	if truncated := truncateUTF8(strings.Repeat("a", maxPlainBodyBytes+100), maxPlainBodyBytes, "...trunc"); len(truncated) > maxPlainBodyBytes || !strings.HasSuffix(truncated, "...trunc") {
		t.Fatalf("truncateUTF8 failed: len=%d", len(truncated))
	}
}

func fmtInt64(v int64) string {
	return strconv.FormatInt(v, 10)
}

func TestParseConfigCommand(t *testing.T) {
	for _, tc := range []struct {
		input, action, target, value string
	}{
		{"!config", "show", "", ""},
		{"!config SHOW", "show", "", ""},
		{"!config get default_agent", "get", "default_agent", ""},
		{"!config set prompts.presets.deep Review  the patch\nOnce more", "set", "prompts.presets.deep", "Review  the patch\nOnce more"},
		{`!config set "forgejo.label_templates.needs review" deep`, "set", "forgejo.label_templates.needs review", "deep"},
		{`!config set power.watch_processes ""`, "set", "power.watch_processes", ""},
		{"!config unset prompts.initial", "unset", "prompts.initial", ""},
		{"!config reload", "reload", "", ""},
	} {
		got, ok := ParseCommand(tc.input)
		if !ok || got.Kind != CmdConfig || got.ConfigAction != tc.action || got.Target != tc.target || got.Note != tc.value {
			t.Errorf("ParseCommand(%q) = %+v, %v", tc.input, got, ok)
		}
	}
	for _, input := range []string{"!config get", "!config reload extra", "!config set key", "!config unset key extra", "!config bogus"} {
		if got, ok := ParseCommand(input); !ok || got.Kind != CmdUnknown {
			t.Errorf("expected usage error for %q, got %+v", input, got)
		}
	}
}

func TestEmptyAllowedUsersDenyCommands(t *testing.T) {
	c := NewClient("https://matrix.example", "token", "!ops:example", []string{" ", "\t"})
	if c.isAllowedSender("@user:example") {
		t.Fatal("blank allowlist accepted a sender")
	}
}

func TestWorkflowCommandBodiesAndReplies(t *testing.T) {
	for _, tc := range []struct {
		text         string
		reply        bool
		kind         CommandKind
		target, note string
		lines        int
	}{
		{"  !run demo#42 codex -- keep it small\n    keep this indentation\n  \n", false, CmdRun, "demo#42", "keep it small\n    keep this indentation", 0},
		{"!run codex -t release -- keep it small", true, CmdRun, "", "keep it small", 0},
		{"!run codex gpt-5 -- keep it small", true, CmdRun, "", "keep it small", 0},
		{"!run demo#42\n    preserve code\n\n", false, CmdRun, "demo#42", "    preserve code", 0},
		{"!logs 100", true, CmdLogs, "", "", 100},
		{"!logs 100", false, CmdLogs, "100", "", 20},
		{"!logs #23 50", true, CmdLogs, "#23", "", 50},
		{"!logs 0", true, CmdUnknown, "", "", 0},
		{"!task", true, CmdTask, "", "", 0},
		{"!append --after-turn -- update tests", true, CmdAppend, "", "update tests", 0},
		{"!steer\n    review this", true, CmdSteer, "", "    review this", 0},
		{"!rework --fresh codex -- fix tests", true, CmdRework, "", "fix tests", 0},
		{"!issue demo --run Upgrade dependencies -- Update the lockfile", false, CmdIssue, "demo", "Update the lockfile", 0},
		{"!issue demo Upgrade dependencies\nUpdate the lockfile", false, CmdIssue, "demo", "Update the lockfile", 0},
		{"!template save check --kind rework -- {{.Reviews}}", false, CmdTemplate, "check", "{{.Reviews}}", 0},
		{"!template save check\n{{.Note}}", false, CmdTemplate, "check", "{{.Note}}", 0},
		{"!repo add 2 1", true, CmdRepo, "", "", 0},
		{"!shutdown\nnow", false, CmdUnknown, "", "", 0},
	} {
		t.Run(tc.text, func(t *testing.T) {
			c, ok := ParseCommandWithReply(tc.text, tc.reply)
			if !ok || c.Kind != tc.kind || c.Target != tc.target || c.Note != tc.note || c.Lines != tc.lines {
				t.Fatalf("command = %+v, %t", c, ok)
			}
			if c.Kind == CmdIssue && (c.Title != "Upgrade dependencies" || c.RunIssue != strings.Contains(tc.text, "--run")) {
				t.Fatalf("issue = %+v", c)
			}
			if tc.text == "!run codex gpt-5 -- keep it small" && (c.Agent != "codex" || c.Model != "gpt-5") {
				t.Fatalf("reply run positional model = %+v", c)
			}
		})
	}
}

func TestReplyFallbackAndEditFiltering(t *testing.T) {
	body := "> <@bot:example.com> previous\n> reply\n\n  !append\n    indented\n"
	content := event.MessageEventContent{Body: body}
	if _, _, ok := commandMessage(&content); ok {
		t.Fatal("plain quote was accepted as a command")
	}
	content.RelatesTo = &event.RelatesTo{InReplyTo: &event.InReplyTo{EventID: "$ref"}}
	got, reply, ok := commandMessage(&content)
	if !ok || reply != "$ref" || got != "  !append\n    indented\n" {
		t.Fatalf("message = %q, %q, %t", got, reply, ok)
	}
	content.Body = "!run demo#42"
	content.RelatesTo.Type = event.RelReplace
	if _, _, ok := commandMessage(&content); ok {
		t.Fatal("edit was accepted as a command")
	}
}

func TestCommandDriverList(t *testing.T) {
	for _, input := range []string{"!run", "!rework"} {
		cmd, _ := ParseCommand(input)
		if !strings.Contains(cmd.Error, runner.FormatDriverList("|")) {
			t.Errorf("%q error = %q", input, cmd.Error)
		}
	}
	cmd, _ := ParseCommand("!run owner/repo#1 --agent missing")
	if !strings.Contains(cmd.Error, "expected "+runner.FormatDriverList(", ")) {
		t.Errorf("unexpected unknown agent error: %q", cmd.Error)
	}
}

func TestFormatDetails(t *testing.T) {
	tests := []struct {
		name    string
		summary string
		body    string
		want    string
	}{
		{
			name:    "empty body returns empty",
			summary: "Agent reply",
			body:    "",
			want:    "",
		},
		{
			name:    "whitespace body returns empty",
			summary: "Agent reply",
			body:    "  \n\t  ",
			want:    "",
		},
		{
			name:    "empty summary defaults to Details",
			summary: "",
			body:    "hello",
			want:    "<details><summary>Details</summary><pre><code>hello</code></pre></details>",
		},
		{
			name:    "whitespace summary defaults to Details",
			summary: " \t ",
			body:    "hello",
			want:    "<details><summary>Details</summary><pre><code>hello</code></pre></details>",
		},
		{
			name:    "escapes HTML special characters in summary and body",
			summary: `Summary <script> & "quote"`,
			body:    `<div class="x">a & b > c</div>`,
			want:    `<details><summary>Summary &lt;script&gt; &amp; &#34;quote&#34;</summary><pre><code>&lt;div class=&#34;x&#34;&gt;a &amp; b &gt; c&lt;/div&gt;</code></pre></details>`,
		},
		{
			name:    "multiline body preserved",
			summary: "Agent reply",
			body:    "line 1\nline 2\n  indented",
			want:    "<details><summary>Agent reply</summary><pre><code>line 1\nline 2\n  indented</code></pre></details>",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := FormatDetails(tc.summary, tc.body); got != tc.want {
				t.Fatalf("FormatDetails(%q, %q) = %q, want %q", tc.summary, tc.body, got, tc.want)
			}
		})
	}
}
