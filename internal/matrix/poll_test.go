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
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
)

func TestPollWireFormat(t *testing.T) {
	type sent struct {
		path    string
		content map[string]any
	}
	requests := make(chan sent, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var content map[string]any
		if err := json.NewDecoder(r.Body).Decode(&content); err != nil {
			t.Error(err)
		}
		requests <- sent{r.URL.Path, content}
		fmt.Fprint(w, `{"event_id":"$poll"}`)
	}))
	defer srv.Close()
	c := NewClient(srv.URL, "token", "!room:test", nil)

	for _, root := range []string{"$thread", ""} {
		eventID, err := c.SendPollStart(t.Context(), root, "Pick a color", []string{"Red", "Blue"}, []string{"@alice:test"})
		if err != nil || eventID != "$poll" {
			t.Fatalf("poll.start = %q, %v", eventID, err)
		}
		got := <-requests
		body := got.content
		fallback, _ := body["org.matrix.msc1767.text"].(string)
		if !strings.Contains(got.path, "/send/"+event.EventUnstablePollStart.Type+"/") ||
			!strings.Contains(fallback, "Pick a color\n1. Red\n2. Blue") || !strings.Contains(fallback, "first vote") {
			t.Fatalf("poll.start wire content = %+v", got)
		}
		poll := body["org.matrix.msc3381.poll.start"].(map[string]any)
		wantAnswers := []any{
			map[string]any{"id": "opt-1", "org.matrix.msc1767.text": "Red"},
			map[string]any{"id": "opt-2", "org.matrix.msc1767.text": "Blue"},
		}
		if !reflect.DeepEqual(poll["answers"], wantAnswers) || poll["max_selections"] != float64(1) ||
			poll["kind"] != "org.matrix.msc3381.poll.disclosed" ||
			poll["question"].(map[string]any)["org.matrix.msc1767.text"] != "Pick a color" ||
			!reflect.DeepEqual(body["m.mentions"], map[string]any{"user_ids": []any{"@alice:test"}}) {
			t.Fatalf("poll details = %+v", body)
		}
		rel, ok := body["m.relates_to"]
		if root != "" {
			want := map[string]any{"rel_type": "m.thread", "event_id": root, "is_falling_back": true,
				"m.in_reply_to": map[string]any{"event_id": root}}
			if !reflect.DeepEqual(rel, want) {
				t.Fatalf("poll thread relation = %+v", rel)
			}
		} else if ok {
			t.Fatalf("one-off poll is not a root: %+v", body)
		}
	}

	if err := c.SendPollEnd(t.Context(), "$poll", "Poll answered: Red"); err != nil {
		t.Fatal(err)
	}
	end := <-requests
	if !strings.Contains(end.path, "/send/"+event.EventUnstablePollEnd.Type+"/") ||
		!reflect.DeepEqual(end.content, map[string]any{
			"m.relates_to":                map[string]any{"rel_type": "m.reference", "event_id": "$poll"},
			"org.matrix.msc3381.poll.end": map[string]any{},
			"org.matrix.msc1767.text":     "Poll answered: Red",
		}) {
		t.Fatalf("poll.end wire content = %+v", end)
	}
}

func TestPollResponseSyncHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	now := time.Now()
	vote := func(eventID, sender, rel, poll string, timestamp time.Time) map[string]any {
		return map[string]any{
			"event_id": eventID, "sender": sender, "type": event.EventUnstablePollResponse.Type, "origin_server_ts": timestamp.UnixMilli(),
			"content": map[string]any{
				"m.relates_to":                     map[string]any{"rel_type": rel, "event_id": poll},
				"org.matrix.msc3381.poll.response": map[string]any{"answers": []string{"opt-2"}},
			},
		}
	}
	valid := vote("$vote", "@alice:test", "m.reference", "$poll", now)
	room := func(events ...map[string]any) map[string]any {
		return map[string]any{"timeline": map[string]any{"events": events}}
	}
	response := map[string]any{
		"next_batch": "after",
		"rooms": map[string]any{"join": map[string]any{
			"!other:test": room(vote("$wrong-room", "@alice:test", "m.reference", "$poll", now)),
			"!room:test": room(
				vote("$self", "@bot:test", "m.reference", "$poll", now),
				vote("$unknown", "@other:test", "m.reference", "$poll", now),
				vote("$stale", "@alice:test", "m.reference", "$poll", now.Add(-time.Hour)),
				vote("$bad-rel", "@alice:test", "m.thread", "$poll", now),
				vote("$bad-id", "@alice:test", "m.reference", "", now),
				valid, valid,
			),
		}},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/whoami"):
			fmt.Fprint(w, `{"user_id":"@bot:test"}`)
		case strings.HasSuffix(r.URL.Path, "/filter"):
			var filter struct {
				Room struct {
					Timeline struct {
						Types []string
					}
				}
			}
			if err := json.NewDecoder(r.Body).Decode(&filter); err != nil || !slices.Contains(filter.Room.Timeline.Types, event.EventUnstablePollResponse.Type) {
				t.Errorf("poll response missing from filter: %+v, %v", filter, err)
			}
			fmt.Fprint(w, `{"filter_id":"test"}`)
		case strings.HasSuffix(r.URL.Path, "/sync"):
			if r.URL.Query().Get("since") != "before" {
				t.Errorf("unexpected cursor in sync: %s", r.URL.RawQuery)
			}
			_ = json.NewEncoder(w).Encode(response)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	c := NewClient(srv.URL, "token", "!room:test", []string{"@alice:test"})
	handoffError := errors.New("simulated durable write failure")
	attempts, stale := 0, 0
	handoff := func(_ context.Context, msg IncomingMessage) error {
		if msg.EventID == "$stale" && msg.Stale {
			stale++
			return nil
		}
		attempts++
		if msg.EventID != "$vote" || msg.Sender != "@alice:test" || msg.PollVote == nil ||
			msg.PollVote.PollEventID != "$poll" || !slices.Equal(msg.PollVote.Answers, []string{"opt-2"}) {
			t.Fatalf("unexpected inbound vote: %+v", msg)
		}
		if attempts == 1 {
			return handoffError
		}
		return nil
	}
	err := c.RunSyncLoopWithHandoff(ctx, "before", func(token string) error {
		t.Fatalf("cursor %s advanced after failed vote handoff", token)
		return nil
	}, handoff)
	if !errors.Is(err, handoffError) || attempts != 1 {
		t.Fatalf("first sync: err = %v, attempts = %d", err, attempts)
	}
	err = c.RunSyncLoopWithHandoff(ctx, "before", func(token string) error {
		if token != "after" || attempts != 2 || stale != 1 {
			t.Fatalf("cursor %s saved with %d handoffs", token, attempts)
		}
		cancel()
		return nil
	}, handoff)
	if !errors.Is(err, context.Canceled) || attempts != 2 {
		t.Fatalf("second sync: err = %v, attempts = %d", err, attempts)
	}
}
