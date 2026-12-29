package matrix

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"maunium.net/go/mautrix/event"
)

func TestWhoAmISendThreadAndReaction(t *testing.T) {
	var mu sync.Mutex
	type sentEvent struct {
		path string
		body map[string]any
	}
	var sent []sentEvent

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
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/send/"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			sent = append(sent, sentEvent{path: r.URL.Path, body: body})
			id := "$ev" + strconv.Itoa(len(sent))
			mu.Unlock()
			_, _ = w.Write([]byte(`{"event_id":"` + id + `"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "test-token", "!ops:example.com", []string{"@zeta:example.com", "@alpha:example.com", " "})
	if got := c.AllowedUsers(); !reflect.DeepEqual(got, []string{"@alpha:example.com", "@zeta:example.com"}) {
		t.Fatalf("AllowedUsers() = %v", got)
	}

	uid, err := c.WhoAmI(context.Background())
	if err != nil {
		t.Fatalf("WhoAmI failed: %v", err)
	}
	if uid != "@bot:example.com" {
		t.Fatalf("WhoAmI = %q, want @bot:example.com", uid)
	}

	if id, err := c.SendText(context.Background(), "hello"); err != nil || id != "$ev1" {
		t.Fatalf("SendText failed: id=%q err=%v", id, err)
	}
	if id, err := c.SendHTML(context.Background(), "hello", "<strong>hello</strong>"); err != nil || id != "$ev2" {
		t.Fatalf("SendHTML failed: id=%q err=%v", id, err)
	}
	// SendInThread with explicit replyToEventID
	if id, err := c.SendInThread(context.Background(), "$root", "$latest", "in thread", "<em>in thread</em>"); err != nil || id != "$ev3" {
		t.Fatalf("SendInThread failed: id=%q err=%v", id, err)
	}
	// SendInThread with empty replyToEventID falls back to root
	if id, err := c.SendInThread(context.Background(), "$root", "", "plain in thread", ""); err != nil || id != "$ev4" {
		t.Fatalf("SendInThread(no reply) failed: id=%q err=%v", id, err)
	}
	// SendInThread with empty threadRootID falls back to main room SendHTML / SendText
	if id, err := c.SendInThread(context.Background(), "", "$ignored", "root html", "<b>root html</b>"); err != nil || id != "$ev5" {
		t.Fatalf("SendInThread(empty root html) failed: id=%q err=%v", id, err)
	}
	if id, err := c.SendInThread(context.Background(), "", "", "root plain", ""); err != nil || id != "$ev6" {
		t.Fatalf("SendInThread(empty root plain) failed: id=%q err=%v", id, err)
	}
	// SendInThread with oversized HTML falls back to plain inside the thread
	hugeHTML := "<p>" + strings.Repeat("a", maxHTMLBodyBytes+10) + "</p>"
	if id, err := c.SendInThread(context.Background(), "$root", "", "bounded plain", hugeHTML); err != nil || id != "$ev7" {
		t.Fatalf("SendInThread(huge html) failed: id=%q err=%v", id, err)
	}
	// SendReaction
	if id, err := c.SendReaction(context.Background(), "$ev1", "👀"); err != nil || id != "$ev8" {
		t.Fatalf("SendReaction failed: id=%q err=%v", id, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(sent) != 8 {
		t.Fatalf("expected 8 sent events, got %d", len(sent))
	}

	// Verify SendInThread with explicit replyTo (is_falling_back must be false/omitted per Matrix spec)
	rel3, ok := sent[2].body["m.relates_to"].(map[string]any)
	if !ok || rel3["rel_type"] != "m.thread" || rel3["event_id"] != "$root" {
		t.Fatalf("unexpected thread relation: %+v", sent[2].body)
	}
	if fb, exists := rel3["is_falling_back"]; exists && fb != false {
		t.Fatalf("explicit replyToEventID must not set is_falling_back=true, got %+v", rel3)
	}
	if _, hasMentions := sent[2].body["m.mentions"]; hasMentions {
		t.Fatalf("SendInThread without mentions must omit m.mentions, got %+v", sent[2].body)
	}
	inReply3, ok := rel3["m.in_reply_to"].(map[string]any)
	if !ok || inReply3["event_id"] != "$latest" {
		t.Fatalf("unexpected m.in_reply_to: %+v", rel3)
	}
	if sent[2].body["format"] != "org.matrix.custom.html" || sent[2].body["formatted_body"] != "<em>in thread</em>" {
		t.Fatalf("unexpected html body in thread: %+v", sent[2].body)
	}

	// Verify SendInThread fallback target defaults to root with is_falling_back=true
	rel4 := sent[3].body["m.relates_to"].(map[string]any)
	if rel4["is_falling_back"] != true || rel4["m.in_reply_to"].(map[string]any)["event_id"] != "$root" {
		t.Fatalf("expected synthetic fallback to $root with is_falling_back=true, got %+v", rel4)
	}
	if _, hasFmt := sent[3].body["format"]; hasFmt {
		t.Fatalf("expected plain text in thread without format, got %+v", sent[3].body)
	}

	// Verify empty threadRootID falls back to main room (no m.relates_to)
	if _, hasRel := sent[4].body["m.relates_to"]; hasRel || sent[4].body["formatted_body"] != "<b>root html</b>" {
		t.Fatalf("expected main room html fallback, got %+v", sent[4].body)
	}
	if _, hasRel := sent[5].body["m.relates_to"]; hasRel || sent[5].body["body"] != "root plain" {
		t.Fatalf("expected main room plain fallback, got %+v", sent[5].body)
	}

	// Verify oversized HTML stays in thread as plain text
	if _, hasFmt := sent[6].body["format"]; hasFmt {
		t.Fatalf("oversized HTML should fall back to plain text, got %+v", sent[6].body)
	}
	if rel7, ok := sent[6].body["m.relates_to"].(map[string]any); !ok || rel7["event_id"] != "$root" {
		t.Fatalf("oversized HTML fallback must preserve thread relation, got %+v", sent[6].body)
	}

	// Verify SendReaction
	if !strings.Contains(sent[7].path, "/send/m.reaction/") {
		t.Fatalf("expected m.reaction send path, got %q", sent[7].path)
	}
	rel8, ok := sent[7].body["m.relates_to"].(map[string]any)
	if !ok || rel8["rel_type"] != "m.annotation" || rel8["event_id"] != "$ev1" || rel8["key"] != "👀" {
		t.Fatalf("unexpected reaction payload: %+v", sent[7].body)
	}

	// Empty reaction arguments rejected
	if _, err := c.SendReaction(context.Background(), "", "👍"); err == nil {
		t.Fatal("expected error for empty targetEventID")
	}
	if _, err := c.SendReaction(context.Background(), "$ev1", " "); err == nil {
		t.Fatal("expected error for empty emoji")
	}
}

func TestSendInThreadMention(t *testing.T) {
	var mu sync.Mutex
	var sent []map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		sent = append(sent, body)
		id := "$m" + strconv.Itoa(len(sent))
		mu.Unlock()
		_, _ = w.Write([]byte(`{"event_id":"` + id + `"}`))
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "tok", "!ops:example.com", []string{"@alice:example.com"})
	users := []string{"@alice:example.com", " ", "alice:example.com", "@bob:example.com"}

	// 1. Explicit reply in thread: is_falling_back must be false/omitted, m.mentions deduped.
	if _, err := c.SendInThreadMention(context.Background(), "$root", "$msg", "hi", "<b>hi</b>", users); err != nil {
		t.Fatalf("SendInThreadMention explicit reply failed: %v", err)
	}
	// 2. Synthetic fallback in thread with oversized HTML: plain fallback preserves m.mentions & m.relates_to.
	hugeHTML := "<p>" + strings.Repeat("x", maxHTMLBodyBytes+5) + "</p>"
	if _, err := c.SendInThreadMention(context.Background(), "$root", "", "hi", hugeHTML, users); err != nil {
		t.Fatalf("SendInThreadMention fallback failed: %v", err)
	}
	// 3. Empty threadRootID falls back to main room while preserving m.mentions.
	if _, err := c.SendInThreadMention(context.Background(), "", "", "root hi", "<b>root hi</b>", []string{"@bob:example.com"}); err != nil {
		t.Fatalf("SendInThreadMention main room fallback failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(sent) != 3 {
		t.Fatalf("expected 3 events, got %d", len(sent))
	}

	checkMentions := func(idx int, want []string) {
		t.Helper()
		m, ok := sent[idx]["m.mentions"].(map[string]any)
		if !ok {
			t.Fatalf("event %d missing m.mentions: %+v", idx, sent[idx])
		}
		rawIDs, ok := m["user_ids"].([]any)
		if !ok || len(rawIDs) != len(want) {
			t.Fatalf("event %d user_ids = %v, want %v", idx, m["user_ids"], want)
		}
		for i, w := range want {
			if rawIDs[i] != w {
				t.Fatalf("event %d user_ids[%d] = %v, want %q", idx, i, rawIDs[i], w)
			}
		}
	}

	checkMentions(0, []string{"@alice:example.com", "@bob:example.com"})
	rel0 := sent[0]["m.relates_to"].(map[string]any)
	if fb, exists := rel0["is_falling_back"]; exists && fb != false {
		t.Fatalf("explicit reply must not set is_falling_back=true: %+v", rel0)
	}
	if rel0["m.in_reply_to"].(map[string]any)["event_id"] != "$msg" {
		t.Fatalf("unexpected m.in_reply_to: %+v", rel0)
	}

	checkMentions(1, []string{"@alice:example.com", "@bob:example.com"})
	if _, hasFmt := sent[1]["format"]; hasFmt {
		t.Fatalf("oversized HTML should fall back to plain text: %+v", sent[1])
	}
	rel1 := sent[1]["m.relates_to"].(map[string]any)
	if rel1["is_falling_back"] != true || rel1["m.in_reply_to"].(map[string]any)["event_id"] != "$root" {
		t.Fatalf("synthetic fallback relation unexpected: %+v", rel1)
	}

	checkMentions(2, []string{"@bob:example.com"})
	if _, hasRel := sent[2]["m.relates_to"]; hasRel {
		t.Fatalf("empty threadRootID should not set m.relates_to: %+v", sent[2])
	}
}

func TestRunSyncLoopThreadsRepliesAndFiltering(t *testing.T) {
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
				// Cold start (timeout=0): historical events must not be replayed.
				_, _ = w.Write([]byte(`{
					"next_batch": "batch_1",
					"rooms": {"join": {"!ops:example.com": {"timeline": {"events": [
						{"event_id":"$old","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"!shutdown"}}
					]}}}}
				}`))
			case 2:
				// Live sync: ignored events + valid command + thread chat + reply chat.
				_, _ = w.Write([]byte(`{
					"next_batch": "batch_2",
					"rooms": {"join": {
						"!other:example.com": {"timeline": {"events": [
							{"event_id":"$wrongroom","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"!status"}}
						]}},
						"!ops:example.com": {"timeline": {"events": [
							{"event_id":"$rootchat","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"just chatting"}},
							{"event_id":"$self","type":"m.room.message","sender":"@bot:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"!status"}},
							{"event_id":"$stranger","type":"m.room.message","sender":"@evil:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"!shutdown"}},
							{"event_id":"$stale","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(oldMs) + `,"content":{"msgtype":"m.text","body":"!shutdown"}},
							{"event_id":"$edit","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"!status","m.relates_to":{"rel_type":"m.replace","event_id":"$ok"}}},
							{"event_id":"$cmd","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"  !status  "}},
							{"event_id":"$thread_chat","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"> <@bot:example.com> task started\n\n继续加个测试","m.relates_to":{"rel_type":"m.thread","event_id":"$root","is_falling_back":true,"m.in_reply_to":{"event_id":"$root"}}}},
							{"event_id":"$reply_chat","type":"m.room.message","sender":"@cc:example.com","origin_server_ts":` + fmtInt64(nowMs) + `,"content":{"msgtype":"m.text","body":"> <@bot:example.com> done?\n\n看起来不错","m.relates_to":{"m.in_reply_to":{"event_id":"$ask"}}}}
						]}}
					}}
				}`))
			case 3:
				_, _ = w.Write([]byte(`{"next_batch":"empty_batch"}`))
			default:
				cancel()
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
		count := len(received)
		mu.Unlock()
		if next == "batch_2" && count != 4 {
			t.Fatalf("batch saved before event handoff completed, handled %d messages", count)
		}
		if next == "empty_batch" {
			cancel()
		}
	}, func(_ context.Context, msg IncomingMessage) {
		mu.Lock()
		defer mu.Unlock()
		if len(tokens) != 1 || tokens[0] != "batch_1" {
			t.Fatalf("cursor advanced during event handoff: %v", tokens)
		}
		received = append(received, msg)
	})
	if err != nil && err != context.Canceled {
		t.Fatalf("RunSyncLoop error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 4 {
		t.Fatalf("expected 4 messages, got %d: %+v", len(received), received)
	}
	if edit := received[0]; edit.EventID != "$edit" || edit.ReplyToEventID != "$ok" || edit.IsCommand || edit.UnsupportedReason == "" {
		t.Fatalf("unexpected edit: %+v", edit)
	}
	received = received[1:]
	if received[0].EventID != "$cmd" || !received[0].IsCommand || received[0].ThreadRootID != "" || received[0].ReplyToEventID != "" {
		t.Fatalf("unexpected cmd msg: %+v", received[0])
	}
	if received[1].EventID != "$thread_chat" || received[1].IsCommand || received[1].ThreadRootID != "$root" || received[1].ReplyToEventID != "$root" || received[1].Body != "继续加个测试" {
		t.Fatalf("unexpected thread msg: %+v", received[1])
	}
	if received[2].EventID != "$reply_chat" || received[2].IsCommand || received[2].ThreadRootID != "" || received[2].ReplyToEventID != "$ask" || received[2].Body != "看起来不错" {
		t.Fatalf("unexpected reply msg: %+v", received[2])
	}
	if !slices.Equal(tokens, []string{"batch_1", "batch_2", "empty_batch"}) {
		t.Fatalf("cold, populated, and empty sync cursors = %v", tokens)
	}
}

func TestSyncHandoffFailureKeepsPreviousCursor(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/whoami"):
			fmt.Fprint(w, `{"user_id":"@bot:example.com"}`)
		case strings.HasSuffix(r.URL.Path, "/filter"):
			fmt.Fprint(w, `{"filter_id":"f1"}`)
		case strings.HasSuffix(r.URL.Path, "/sync"):
			if got := r.URL.Query().Get("since"); got != "previous" {
				t.Errorf("sync requested cursor %q, want previous", got)
				http.Error(w, "unexpected cursor", http.StatusBadRequest)
				return
			}
			fmt.Fprint(w, `{"next_batch":"new","rooms":{"join":{"!ops:example.com":{"timeline":{"events":[
				{"type":"m.room.message","sender":"@cc:example.com","event_id":"$first","content":{"msgtype":"m.text","body":"!status"}},
				{"type":"m.room.message","sender":"@cc:example.com","event_id":"$second","content":{"msgtype":"m.text","body":"!status"}}
			]}}}}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "tok", "!ops:example.com", []string{"@cc:example.com"})
	var committed []string
	save := func(next string) error {
		committed = append(committed, next)
		return nil
	}
	var handled []string
	writeErr := errors.New("inbox write failed")
	err := c.RunSyncLoopWithHandoff(ctx, "previous", save, func(_ context.Context, msg IncomingMessage) error {
		if msg.EventID == "$second" {
			return writeErr
		}
		handled = append(handled, msg.EventID)
		return nil
	})
	if !errors.Is(err, writeErr) || len(committed) != 0 {
		t.Fatalf("failed handoff returned %v and committed %v", err, committed)
	}
	err = c.RunSyncLoopWithHandoff(ctx, "previous", save, func(_ context.Context, msg IncomingMessage) error {
		handled = append(handled, msg.EventID)
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) || !slices.Equal(handled, []string{"$first", "$second"}) ||
		!slices.Equal(committed, []string{"new"}) {
		t.Fatalf("retry returned %v with handoffs %v and cursors %v", err, handled, committed)
	}
}

func TestParseIncomingEventFallbackAndEdits(t *testing.T) {
	// Plain quote without m.relates_to is ignored (not a command, reply, or thread).
	plainQuote := event.MessageEventContent{Body: "> <@bot:example.com> previous\n\n!steer fix"}
	if _, ok := parseIncomingEvent(&plainQuote, ""); ok {
		t.Fatal("plain quote without relation must be ignored")
	}

	// Unthreaded media is ignored, while threaded media reports UnsupportedReason.
	unthreadedImg := event.MessageEventContent{MsgType: event.MsgImage, Body: "screenshot.png"}
	if _, ok := parseIncomingEvent(&unthreadedImg, ""); ok {
		t.Fatal("unthreaded image must be ignored")
	}
	threadedImg := event.MessageEventContent{
		MsgType:   event.MsgImage,
		Body:      "screenshot.png",
		RelatesTo: &event.RelatesTo{Type: event.RelThread, EventID: "$root"},
	}
	if got, ok := parseIncomingEvent(&threadedImg, ""); !ok || got.UnsupportedReason == "" || got.ThreadRootID != "$root" {
		t.Fatalf("unexpected threaded image parse: %+v ok=%v", got, ok)
	}

	// Rich reply with command strips fallback prefix and marks IsCommand=true.
	replyCmd := event.MessageEventContent{
		Body:      "> <@bot:example.com> prev\n> line2\n\n  !steer\n    indented\n",
		RelatesTo: &event.RelatesTo{InReplyTo: &event.InReplyTo{EventID: "$ref"}},
	}
	got, ok := parseIncomingEvent(&replyCmd, "")
	if !ok || !got.IsCommand || got.ReplyToEventID != "$ref" || got.ThreadRootID != "" || got.Body != "  !steer\n    indented\n" {
		t.Fatalf("unexpected replyCmd: %+v ok=%v", got, ok)
	}

	// Thread message without m.in_reply_to preserves leading '>' blockquote.
	threadQuote := event.MessageEventContent{
		Body:      "> my own quote\nfollow up",
		RelatesTo: &event.RelatesTo{Type: event.RelThread, EventID: "$root"},
	}
	got, ok = parseIncomingEvent(&threadQuote, "")
	if !ok || got.IsCommand || got.ThreadRootID != "$root" || got.ReplyToEventID != "" || got.Body != "> my own quote\nfollow up" {
		t.Fatalf("unexpected threadQuote: %+v ok=%v", got, ok)
	}

	// Edits reference the original event and cannot execute commands.
	edit := event.MessageEventContent{
		Body:      "!run demo#42",
		RelatesTo: &event.RelatesTo{Type: event.RelReplace, EventID: "$orig"},
	}
	if got, ok := parseIncomingEvent(&edit, ""); !ok || got.IsCommand || got.ReplyToEventID != "$orig" || got.UnsupportedReason == "" {
		t.Fatalf("unexpected edit routing: %+v, %t", got, ok)
	}
}

func TestEmptyAllowedUsersDenyCommands(t *testing.T) {
	c := NewClient("https://matrix.example", "token", "!ops:example", []string{" ", "\t"})
	if c.isAllowedSender("@user:example") {
		t.Fatal("blank allowlist accepted a sender")
	}
}

func TestParseCommandsV2(t *testing.T) {
	if _, ok := ParseCommand("hello world"); ok {
		t.Fatal("non-command should return ok=false")
	}

	tests := []struct {
		name    string
		input   string
		inTask  bool
		inIssue bool
		check   func(t *testing.T, c Command)
	}{
		// !run
		{
			name:  "run positional agent model auto-shutdown",
			input: "!run demo#42 codex gpt-5 --auto-shutdown -- keep it small",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdRun || c.Target != "demo#42" || c.Agent != "codex" || c.Model != "gpt-5" || !c.AutoShutdown || c.Note != "keep it small" {
					t.Fatalf("unexpected run cmd: %+v", c)
				}
			},
		},
		{
			name:  "run with short flags",
			input: "!run https://forge.example/cc/demo/issues/42#issuecomment-88 -a agy -m gemini-pro",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdRun || c.Agent != "agy" || c.Model != "gemini-pro" || !strings.HasSuffix(c.Target, "#issuecomment-88") {
					t.Fatalf("unexpected run cmd: %+v", c)
				}
			},
		},
		{
			name:    "run in issue context omits target",
			input:   "!run codex gpt-5 -- 尽快修复",
			inIssue: true,
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdRun || c.Target != "" || c.Agent != "codex" || c.Model != "gpt-5" || c.Note != "尽快修复" {
					t.Fatalf("unexpected issue-context run cmd: %+v", c)
				}
			},
		},
		{
			name:  "run without target outside issue context fails",
			input: "!run",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdUnknown || !strings.Contains(c.Error, runner.FormatDriverList("|")) {
					t.Fatalf("unexpected error: %+v", c)
				}
			},
		},

		// !new
		{
			name:  "new freeform chinese goal right after repo",
			input: "!new demo 修复登录超时问题并补测试",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdNew || c.Target != "demo" || c.Agent != "" || c.Model != "" || c.Note != "修复登录超时问题并补测试" {
					t.Fatalf("unexpected new cmd: %+v", c)
				}
			},
		},
		{
			name:  "new does NOT eat driver word as agent without flag or separator",
			input: "!new demo codex 崩溃了请排查",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdNew || c.Target != "demo" || c.Agent != "" || c.Note != "codex 崩溃了请排查" {
					t.Fatalf("driver word was eaten as agent: %+v", c)
				}
			},
		},
		{
			name:  "new with explicit flags and auto-shutdown",
			input: "!new demo -a codex -m gpt-5 --auto-shutdown 优化移动端排版",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdNew || c.Target != "demo" || c.Agent != "codex" || c.Model != "gpt-5" || !c.AutoShutdown || c.Note != "优化移动端排版" {
					t.Fatalf("unexpected flagged new cmd: %+v", c)
				}
			},
		},
		{
			name:  "new with positional agent model before -- separator",
			input: "!new demo codex gpt-5 -- 修复超时\n顺便加日志",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdNew || c.Target != "demo" || c.Agent != "codex" || c.Model != "gpt-5" || c.Note != "修复超时\n顺便加日志" {
					t.Fatalf("unexpected separated new cmd: %+v", c)
				}
			},
		},
		{
			name:  "new with markdown bullet goal",
			input: "!new demo - first item\n- second item",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdNew || c.Target != "demo" || c.Note != "- first item\n- second item" {
					t.Fatalf("unexpected bullet new cmd: %+v", c)
				}
			},
		},
		{
			name:  "new missing goal fails",
			input: "!new demo -a codex",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdUnknown {
					t.Fatalf("expected CmdUnknown, got %+v", c)
				}
			},
		},

		// !issue
		{
			name:  "issue with --run and body",
			input: "!issue demo --run Upgrade deps -- Update lockfile",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdIssue || c.Target != "demo" || !c.RunIssue || c.Title != "Upgrade deps" || c.Note != "Update lockfile" {
					t.Fatalf("unexpected issue cmd: %+v", c)
				}
			},
		},

		// !status / !ps
		{
			name:  "status alias ps",
			input: "!ps",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdStatus {
					t.Fatalf("unexpected status cmd: %+v", c)
				}
			},
		},

		// !task
		{
			name:   "task omitted in task context",
			input:  "!task",
			inTask: true,
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdTask || c.Target != "" {
					t.Fatalf("unexpected task cmd: %+v", c)
				}
			},
		},

		// !logs
		{
			name:  "logs explicit target and count",
			input: "!logs cc-demo-42 50",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdLogs || c.Target != "cc-demo-42" || c.Lines != 50 {
					t.Fatalf("unexpected logs cmd: %+v", c)
				}
			},
		},
		{
			name:   "logs line count shorthand in task context",
			input:  "!logs 100",
			inTask: true,
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdLogs || c.Target != "" || c.Lines != 100 {
					t.Fatalf("unexpected context logs cmd: %+v", c)
				}
			},
		},
		{
			name:  "logs rejects above MaxLogLines",
			input: "!logs cc-demo-42 201",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdUnknown {
					t.Fatalf("expected CmdUnknown for lines > MaxLogLines(%d), got %+v", MaxLogLines, c)
				}
			},
		},
		{
			name:   "logs rejects 0 in task context",
			input:  "!logs 0",
			inTask: true,
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdUnknown {
					t.Fatalf("expected CmdUnknown for 0 lines, got %+v", c)
				}
			},
		},

		// !steer
		{
			name:   "steer in task context works without id or --",
			input:  "!steer 不要改数据库",
			inTask: true,
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdSteer || c.Target != "" || c.Note != "不要改数据库" {
					t.Fatalf("unexpected context steer cmd: %+v", c)
				}
			},
		},
		{
			name:   "steer in task context with explicit target before --",
			input:  "!steer #3 -- 只修前端",
			inTask: true,
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdSteer || c.Target != "#3" || c.Note != "只修前端" {
					t.Fatalf("unexpected targeted context steer cmd: %+v", c)
				}
			},
		},
		{
			name:  "steer outside task context requires id and note",
			input: "!steer cc-demo-42 不要改数据库\n顺便加日志",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdSteer || c.Target != "cc-demo-42" || c.Note != "不要改数据库\n顺便加日志" {
					t.Fatalf("unexpected steer cmd: %+v", c)
				}
			},
		},

		// !fresh
		{
			name:   "fresh in task context with flags and note",
			input:  "!fresh --agent opencode --model=m1 -- 重新实现\n不要动接口",
			inTask: true,
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdFresh || c.Target != "" || c.Agent != "opencode" || c.Model != "m1" || c.Note != "重新实现\n不要动接口" {
					t.Fatalf("unexpected fresh cmd: %+v", c)
				}
			},
		},
		{
			name:  "fresh with explicit task id",
			input: "!fresh #7 --agent codex -- 重跑测试",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdFresh || c.Target != "#7" || c.Agent != "codex" || c.Note != "重跑测试" {
					t.Fatalf("unexpected fresh cmd: %+v", c)
				}
			},
		},
		{
			name:   "fresh positional agent in task context",
			input:  "!fresh agy",
			inTask: true,
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdFresh || c.Target != "" || c.Agent != "agy" {
					t.Fatalf("unexpected fresh cmd: %+v", c)
				}
			},
		},

		// !stop, !clean, !cleanup
		{
			name:   "stop omitted in task context",
			input:  "!stop",
			inTask: true,
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdStop || c.Target != "" {
					t.Fatalf("unexpected stop cmd: %+v", c)
				}
			},
		},
		{
			name:  "clean command",
			input: "!clean cc-demo-42",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdClean || c.Target != "cc-demo-42" {
					t.Fatalf("unexpected clean cmd: %+v", c)
				}
			},
		},
		{
			name:  "cleanup alias maps to CmdClean",
			input: "!cleanup #42",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdClean || c.Target != "#42" {
					t.Fatalf("unexpected cleanup alias cmd: %+v", c)
				}
			},
		},

		// !shutdown
		{
			name:  "shutdown now force",
			input: "!shutdown now --force",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdShutdown || !c.ShutdownNow || !c.ShutdownForce {
					t.Fatalf("unexpected shutdown cmd: %+v", c)
				}
			},
		},
		{
			name:  "shutdown after task",
			input: "!shutdown after cc-demo-42",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdShutdown || c.Target != "cc-demo-42" {
					t.Fatalf("unexpected shutdown after cmd: %+v", c)
				}
			},
		},
		{
			name:  "shutdown when-idle and cancel",
			input: "!shutdown when-idle",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdShutdown || !c.ShutdownWhenIdle {
					t.Fatalf("unexpected shutdown when-idle cmd: %+v", c)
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
			name:  "shutdown rejects body",
			input: "!shutdown\nnow",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdUnknown {
					t.Fatalf("expected CmdUnknown, got %+v", c)
				}
			},
		},

		// Removed v1 commands and unknown
		{
			name:  "removed v1 command returns unknown",
			input: "!config show",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdUnknown {
					t.Fatalf("expected CmdUnknown for removed !config, got %+v", c)
				}
			},
		},
		{
			name:  "help command",
			input: "!help",
			check: func(t *testing.T, c Command) {
				if c.Kind != CmdHelp {
					t.Fatalf("expected CmdHelp, got %+v", c)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd, ok := ParseCommandInContext(tc.input, tc.inTask, tc.inIssue)
			if !ok {
				t.Fatalf("expected ok=true for %q", tc.input)
			}
			tc.check(t, cmd)
		})
	}
}

func TestMaxLogLinesConstant(t *testing.T) {
	if MaxLogLines != 200 {
		t.Fatalf("MaxLogLines = %d, want 200", MaxLogLines)
	}
}

func TestRenderMarkdownHTML(t *testing.T) {
	if got := RenderMarkdownHTML("  \n\t "); got != "" {
		t.Fatalf("empty markdown should return empty string, got %q", got)
	}

	md := strings.Join([]string{
		"# 标题一",
		"## 标题二",
		"### 标题三",
		"",
		"普通文本包含 **粗体**、*斜体*、`行内代码` 和 [官网](https://example.com/a?x=1&y=2)。",
		"第二行用换行。",
		"",
		"- 第一项",
		"- 第二项带 `code`",
		"",
		"1. 步骤一",
		"2. 步骤二",
		"",
		"> 引用内容",
		"> 第二行引用",
		"",
		"```go",
		`fmt.Println("<script>alert(1)</script>")`,
		"```",
	}, "\n")

	got := RenderMarkdownHTML(md)
	wants := []string{
		"<h4>标题一</h4>",
		"<h5>标题二</h5>",
		"<h6>标题三</h6>",
		"<strong>粗体</strong>",
		"<em>斜体</em>",
		"<code>行内代码</code>",
		`<a href="https://example.com/a?x=1&amp;y=2">官网</a>`,
		"<br>第二行用换行。",
		"<ul><li>第一项</li><li>第二项带 <code>code</code></li></ul>",
		"<ol><li>步骤一</li><li>步骤二</li></ol>",
		"<blockquote>引用内容<br>第二行引用</blockquote>",
		`<pre><code class="language-go">fmt.Println(&#34;&lt;script&gt;alert(1)&lt;/script&gt;&#34;)</code></pre>`,
	}
	for _, want := range wants {
		if !strings.Contains(got, want) {
			t.Errorf("RenderMarkdownHTML missing %q\nfull output: %s", want, got)
		}
	}

	// XSS tests
	xssCases := []struct {
		name      string
		input     string
		forbidden []string
	}{
		{
			name:      "raw script tag",
			input:     `<script>alert(1)</script>`,
			forbidden: []string{"<script>", "</script>"},
		},
		{
			name:      "javascript link",
			input:     `[click](javascript:alert(1))`,
			forbidden: []string{"href=", "javascript:"},
		},
		{
			name:      "data uri link",
			input:     `[click](data:text/html,<script>alert(1)</script>)`,
			forbidden: []string{"href=", "<script>"},
		},
		{
			name:      "attribute breakout in url",
			input:     `[x](https://example.com/" onclick="alert(1))`,
			forbidden: []string{`" onclick="`},
		},
		{
			name:      "attribute breakout in code fence lang",
			input:     "```go\" onmouseover=\"alert(1)\nhello\n```",
			forbidden: []string{"onmouseover=", "language-go"},
		},
		{
			name:      "raw html inside bold and inline code",
			input:     `**<img src=x onerror=1>** ` + "`<b>x</b>`",
			forbidden: []string{"<img", "<b>"},
		},
	}
	for _, tc := range xssCases {
		t.Run("xss_"+tc.name, func(t *testing.T) {
			out := RenderMarkdownHTML(tc.input)
			for _, bad := range tc.forbidden {
				if strings.Contains(out, bad) {
					t.Errorf("XSS check failed for %q: output contains %q -> %s", tc.input, bad, out)
				}
			}
		})
	}
}

func TestRenderMarkdownHTMLRegressions(t *testing.T) {
	// 1. 24 KiB of unmatched '[' (both with and without trailing '](') must stay linear & fast.
	for name, payload := range map[string]string{
		"unmatched_open_brackets":         strings.Repeat("[", maxPlainBodyBytes),
		"unmatched_brackets_trailing_sep": strings.Repeat("[", maxPlainBodyBytes-24) + "[](https://example.com)",
	} {
		start := time.Now()
		_ = RenderMarkdownHTML(payload)
		if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
			t.Fatalf("%s took %s (>50ms)", name, elapsed)
		}
	}

	// 2. Oversized input is bounded before parsing.
	huge := strings.Repeat("a", maxPlainBodyBytes+10000)
	if out := RenderMarkdownHTML(huge); !strings.Contains(out, "... (truncated)") {
		t.Fatalf("expected truncation marker on oversized input, got len=%d", len(out))
	}

	// 3. 4-backtick fence must not close on inner 3-backtick fence.
	fourFence := "````markdown\n```go\nfmt.Println(1)\n```\n````"
	gotFour := RenderMarkdownHTML(fourFence)
	wantFour := `<pre><code class="language-markdown">` + "```go\nfmt.Println(1)\n```" + `</code></pre>`
	if gotFour != wantFour {
		t.Fatalf("4-backtick fence mismatch:\n got: %s\nwant: %s", gotFour, wantFour)
	}

	// 4. ']' inside inline code span inside a link label must not prematurely close the link.
	codeInLink := RenderMarkdownHTML("[code `]` ok](https://example.com)")
	wantCodeInLink := `<p><a href="https://example.com">code <code>]</code> ok</a></p>`
	if codeInLink != wantCodeInLink {
		t.Fatalf("code span in link label mismatch:\n got: %s\nwant: %s", codeInLink, wantCodeInLink)
	}

	// 5. Nested link syntax must not emit nested <a> tags.
	nested := RenderMarkdownHTML("[outer [inner](https://b.test)](https://a.test)")
	if count := strings.Count(nested, "<a "); count != 1 {
		t.Fatalf("expected exactly 1 <a> element, got %d in %s", count, nested)
	}
	if !strings.Contains(nested, `<a href="https://a.test">outer [inner](https://b.test)</a>`) {
		t.Fatalf("unexpected nested link rendering: %s", nested)
	}
}

func TestHelpTextAndFormatters(t *testing.T) {
	plain, htmlBody := HelpText()
	for _, want := range []string{"Reply directly in a task or connection thread to continue the conversation", "!new", "!steer", "!fresh", "!clean", "!disconnect", "!shutdown"} {
		if !strings.Contains(plain, want) {
			t.Errorf("HelpText plain missing %q:\n%s", want, plain)
		}
	}
	if !strings.Contains(htmlBody, "<strong>") || !strings.Contains(htmlBody, "<code>") {
		t.Fatalf("unexpected html help: %s", htmlBody)
	}

	mp, mh := FormatMention("@cc:example.com")
	if mp != "@cc:example.com" || mh != `<a href="https://matrix.to/#/@cc:example.com">@cc:example.com</a>` {
		t.Fatalf("FormatMention = (%q, %q)", mp, mh)
	}
	mp, mh = FormatMention(`cc:example.com"><script>`)
	if mp != `@cc:example.com"><script>` || strings.Contains(mh, "<script>") || !strings.Contains(mh, "&lt;script&gt;") {
		t.Fatalf("FormatMention escaping failed: (%q, %q)", mp, mh)
	}
	if mp, mh = FormatMention("  "); mp != "" || mh != "" {
		t.Fatalf("FormatMention blank = (%q, %q)", mp, mh)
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

func TestFormatDetails(t *testing.T) {
	tests := []struct {
		name    string
		summary string
		body    string
		want    string
	}{
		{"empty body", "Agent reply", "", ""},
		{"whitespace body", "Agent reply", "  \n\t  ", ""},
		{"empty summary defaults to Details", "", "hello", "<details><summary>Details</summary><pre><code>hello</code></pre></details>"},
		{"escapes HTML", `Summary <script> & "quote"`, `<div class="x">a & b > c</div>`, `<details><summary>Summary &lt;script&gt; &amp; &#34;quote&#34;</summary><pre><code>&lt;div class=&#34;x&#34;&gt;a &amp; b &gt; c&lt;/div&gt;</code></pre></details>`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := FormatDetails(tc.summary, tc.body); got != tc.want {
				t.Fatalf("FormatDetails(%q, %q) = %q, want %q", tc.summary, tc.body, got, tc.want)
			}
		})
	}
}

func fmtInt64(v int64) string {
	return strconv.FormatInt(v, 10)
}
