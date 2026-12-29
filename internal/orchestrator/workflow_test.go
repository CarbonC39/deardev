package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/config"
	"craft.lomia.uk/CarbonC/deardev/internal/forgejo"
	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func workflowOrchestrator(t *testing.T, cfg *config.Config, fj *forgejo.Client, mx *matrix.Client, runners ...runner.Runner) *Orchestrator {
	t.Helper()
	if cfg.DataDir == "" {
		cfg.DataDir = t.TempDir()
	}
	if cfg.SocketPath == "" {
		// Keep the pathname within the Linux Unix socket length limit.
		dir, err := os.MkdirTemp("", "deardev-test-")
		must(t, err)
		t.Cleanup(func() { os.RemoveAll(dir) })
		cfg.SocketPath = filepath.Join(dir, "daemon.sock")
	}
	st, err := store.Open(filepath.Join(cfg.DataDir, "state.db"))
	must(t, err)
	t.Cleanup(func() { must(t, st.Close()) })
	opts := Options{Config: cfg, Store: st, Forgejo: fj, Matrix: mx, Logger: log.New(io.Discard, "", 0)}
	if len(runners) != 0 {
		opts.Runners = runner.NewRegistry(runners...)
	}
	o, err := New(opts)
	must(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	o.runCtx.Store(&ctx)
	t.Cleanup(func() {
		cancel()
		o.stopAllActive(time.Second)
		o.wg.Wait()
		o.power.Close()
	})
	return o
}

type matrixEvent struct {
	ID           string
	PollFallback string `json:"org.matrix.msc1767.text"`
	Body         string `json:"body"`
	HTML         string `json:"formatted_body"`
	Mentions     struct {
		UserIDs []string `json:"user_ids"`
	} `json:"m.mentions"`
	Rel struct {
		Type  string `json:"rel_type"`
		Event string `json:"event_id"`
		Key   string `json:"key"`
	} `json:"m.relates_to"`
}

type matrixRecorder struct {
	mu       sync.Mutex
	events   []matrixEvent
	redacted []string
}

func recordMatrix(t *testing.T) (*matrix.Client, *matrixRecorder) {
	t.Helper()
	return recordMatrixWithHook(t, nil)
}

func recordMatrixWithHook(t *testing.T, hook func(*http.Request, matrixEvent)) (*matrix.Client, *matrixRecorder) {
	t.Helper()
	rec := &matrixRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var ev matrixEvent
		if err := json.NewDecoder(req.Body).Decode(&ev); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if hook != nil {
			hook(req, ev)
		}
		rec.mu.Lock()
		if path, ok := strings.CutPrefix(req.URL.EscapedPath(), "/_matrix/client/v3/rooms/"); ok {
			if _, redaction, ok := strings.Cut(path, "/redact/"); ok {
				target, _, _ := strings.Cut(redaction, "/")
				target, _ = url.PathUnescape(target)
				rec.redacted = append(rec.redacted, target)
				rec.mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]string{"event_id": "$redaction"})
				return
			}
		}
		ev.ID = fmt.Sprintf("$event%d", len(rec.events)+1)
		rec.events = append(rec.events, ev)
		rec.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"event_id": ev.ID})
	}))
	t.Cleanup(server.Close)
	return matrix.NewClient(server.URL, "test", "!room:example.test", []string{"@alice:example.test"}), rec
}

func (rec *matrixRecorder) snapshot() []matrixEvent {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return append([]matrixEvent(nil), rec.events...)
}

func (rec *matrixRecorder) reaction(t *testing.T, eventID, emoji string) string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		for _, event := range rec.snapshot() {
			if event.Rel.Type == "m.annotation" && event.Rel.Event == eventID && event.Rel.Key == emoji {
				return event.ID
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("missing %s reaction to %s", emoji, eventID)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (rec *matrixRecorder) activeReactions(eventID string) []string {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	var active []string
	for _, event := range rec.events {
		if event.Rel.Type == "m.annotation" && event.Rel.Event == eventID && !slices.Contains(rec.redacted, event.ID) {
			active = append(active, event.Rel.Key)
		}
	}
	return active
}

func (rec *matrixRecorder) requireActiveReactions(t *testing.T, eventID string, want ...string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		active := rec.activeReactions(eventID)
		if slices.Equal(active, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("active reactions to %s = %v, want %v", eventID, active, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type observedTurn struct {
	request runner.RunRequest
	session string
	gate    string
}

type controlledRunner struct {
	runner.Runner
	dir   string
	turns chan observedTurn
	num   atomic.Int32
}

func script(t *testing.T, body string) string {
	t.Helper()
	name := filepath.Join(t.TempDir(), "script")
	must(t, os.WriteFile(name, []byte("#!/bin/sh\nset -eu\n"+body), 0o700))
	return name
}

func newControlledRunner(t *testing.T) *controlledRunner {
	bin := script(t, `
trap 'exit 130' INT TERM
printf '%s\n' '{"type":"system","session_id":"test-session"}'
while [ ! -f "$TEST_TURN_GATE" ]; do sleep .02; done
if [ "$(cat "$TEST_TURN_GATE")" = fail ]; then exit 7; fi
printf '%s\n' '{"type":"result","result":"**Fallback summary**","session_id":"test-session"}'
`)
	return &controlledRunner{Runner: runner.NewAgyRunner(runner.AgyOptions{Bin: bin}),
		dir: t.TempDir(), turns: make(chan observedTurn, 20)}
}

func (r *controlledRunner) Start(ctx context.Context, req runner.RunRequest) (*runner.RunningProcess, error) {
	return r.launch(ctx, "", req)
}

func (r *controlledRunner) Resume(ctx context.Context, sid string, req runner.RunRequest) (*runner.RunningProcess, error) {
	return r.launch(ctx, sid, req)
}

func (r *controlledRunner) launch(ctx context.Context, sid string, req runner.RunRequest) (*runner.RunningProcess, error) {
	gate := filepath.Join(r.dir, fmt.Sprint(r.num.Add(1)))
	req.ExtraEnv = append(req.ExtraEnv, "TEST_TURN_GATE="+gate)
	var proc *runner.RunningProcess
	var err error
	if sid == "" {
		proc, err = r.Runner.Start(ctx, req)
	} else {
		proc, err = r.Runner.Resume(ctx, sid, req)
	}
	if err == nil {
		r.turns <- observedTurn{request: req, session: sid, gate: gate}
	}
	return proc, err
}

func (r *controlledRunner) next(t *testing.T) observedTurn {
	t.Helper()
	select {
	case turn := <-r.turns:
		return turn
	case <-time.After(10 * time.Second):
		t.Fatal("runner did not start")
		return observedTurn{}
	}
}

func (turn observedTurn) finish(t *testing.T, result string) {
	t.Helper()
	must(t, os.WriteFile(turn.gate, []byte(result), 0o600))
}

func (turn observedTurn) auth() ipc.ToolAuth {
	for _, item := range turn.request.ExtraEnv {
		if token, ok := strings.CutPrefix(item, "DEARDEV_TASK_TOKEN="); ok {
			return ipc.ToolAuth{TaskID: turn.request.TaskID, TaskToken: token}
		}
	}
	return ipc.ToolAuth{}
}

func testConfig(t *testing.T) *config.Config {
	_, repo := initTestGitRepo(t)
	no := false
	return &config.Config{
		DefaultAgent: "agy", MaxConcurrentTasks: 2,
		Power: config.PowerConfig{Enabled: &no},
		Repos: []config.RepoConfig{{Name: "owner/repo", LocalPath: repo}},
	}
}

func taskFromStore(t *testing.T, o *Orchestrator, id string) *store.Task {
	t.Helper()
	task, err := o.store.GetTask(context.Background(), id)
	must(t, err)
	return task
}

func startTestIPC(t *testing.T, o *Orchestrator) *ipc.Client {
	t.Helper()
	srv := ipc.NewServer(o.cfg.SocketPath, o)
	must(t, srv.Start(o.daemonContext()))
	t.Cleanup(func() { must(t, srv.Close()) })
	return ipc.NewClient(o.cfg.SocketPath)
}

func TestMatrixGatewayAndConversation(t *testing.T) {
	ctx := context.Background()
	mx, rec := recordMatrix(t)
	r := newControlledRunner(t)
	cfg := testConfig(t)
	o := workflowOrchestrator(t, cfg, nil, mx, r)
	client := startTestIPC(t, o)

	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$random", Body: "room chatter"})
	if len(rec.snapshot()) != 0 {
		t.Fatal("unthreaded room message triggered a response")
	}

	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$new", IsCommand: true, Body: "!new owner/repo -- original goal"})
	turn := r.next(t)
	id := turn.request.TaskID
	task := taskFromStore(t, o, id)
	if task.Kind != store.TaskKindFreeform || task.IssueNumber != 0 || task.MatrixThreadID == "" ||
		!strings.Contains(turn.request.Prompt, "Goal: original goal") {
		t.Fatalf("task and prompt: %+v %q", task, turn.request.Prompt)
	}
	thread := task.MatrixThreadID
	rec.requireActiveReactions(t, "$new", "🚀")
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$unknown", ThreadRootID: thread, IsCommand: true, Body: "!unrecognized"})
	rec.reaction(t, "$unknown", "❌")
	if events := rec.snapshot(); !slices.ContainsFunc(events, func(ev matrixEvent) bool {
		return strings.Contains(ev.Body, "!help") && ev.Rel.Event == thread
	}) {
		t.Fatal("unknown command did not send helpful text to the thread")
	}
	ref, err := o.store.GetMatrixRef(ctx, mx.RoomID(), thread)
	if err != nil || ref.Target != id || ref.Kind != "task" {
		t.Fatalf("root reference: %+v, %v", ref, err)
	}
	auth := turn.auth()
	if auth.TaskID != id || len(auth.TaskToken) != 64 ||
		!strings.Contains(strings.Join(turn.request.ExtraEnv, "\n"), "DEARDEV_SOCKET="+cfg.SocketPath) {
		t.Fatal("missing tool credentials or socket in runner environment")
	}
	msg := ipc.ToolMXMessageRequest{Message: "**Working**"}
	_, err = client.ToolMXSend(ctx, ipc.ToolAuth{TaskID: id}, msg)
	if !errors.Is(err, ipc.ErrUnauthorized) {
		t.Fatalf("missing token: %v", err)
	}
	_, err = client.ToolMXSend(ctx, ipc.ToolAuth{TaskID: id, TaskToken: strings.Repeat("0", 64)}, msg)
	if !errors.Is(err, ipc.ErrUnauthorized) {
		t.Fatalf("wrong token: %v", err)
	}
	_, err = client.ToolMXSend(ctx, auth, msg)
	must(t, err)
	_, err = client.ToolMXAsk(ctx, auth, ipc.ToolMXMessageRequest{Question: "**Which route?**"})
	must(t, err)
	if _, err := client.ToolMXDone(ctx, auth, msg); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("done after ask: %v", err)
	}
	rec.requireActiveReactions(t, "$new", "🚀")
	rec.requireActiveReactions(t, thread)
	turn.finish(t, "")
	o.wg.Wait()
	rec.requireActiveReactions(t, "$new")
	rec.requireActiveReactions(t, thread, "❓")
	if task := taskFromStore(t, o, id); task.Status != store.StatusWaiting || task.SessionID != "test-session" {
		t.Fatalf("asked task: %+v", task)
	}
	if _, err := o.CleanupTask(ctx, id); !errors.Is(err, ipc.ErrBadRequest) ||
		!strings.Contains(err.Error(), "cannot cleanup waiting task; stop it first") {
		t.Fatalf("cleanup waiting task: %v", err)
	}
	if !o.tracker.beginSupplement(id, false) {
		t.Fatal("could not simulate a supplement handoff for the waiting task")
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$busyStop", ThreadRootID: thread, IsCommand: true, Body: "!stop"})
	o.tracker.endSupplement(id, false)
	rec.reaction(t, "$busyStop", "❌")
	status, err := client.Status(ctx)
	must(t, err)
	if len(status.WaitingTasks) != 1 || len(status.ActiveTasks) != 0 {
		t.Fatalf("status after ask: %+v", status)
	}
	_, err = client.ToolMXDone(ctx, auth, msg)
	if !errors.Is(err, ipc.ErrUnauthorized) {
		t.Fatalf("expired task token: %v", err)
	}

	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$answer", ThreadRootID: thread, Body: "Use route **A**\nplease"})
	turn = r.next(t)
	if turn.session != "test-session" || turn.request.Prompt != "Use route **A**\nplease" || turn.auth() == auth {
		t.Fatalf("unexpected resumed turn: session=%q prompt=%q", turn.session, turn.request.Prompt)
	}
	rec.requireActiveReactions(t, "$answer", "🚀")
	rec.requireActiveReactions(t, thread)
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$running", ThreadRootID: thread, Body: "One more thing"})
	rec.reaction(t, "$running", "📥")
	_, err = client.ToolMXAsk(ctx, turn.auth(), ipc.ToolMXMessageRequest{Question: "**Queued reply will be used**"})
	must(t, err)
	priorAuth := turn.auth()
	turn.finish(t, "")
	turn = r.next(t)
	if _, err := client.ToolMXSend(ctx, priorAuth, msg); !errors.Is(err, ipc.ErrUnauthorized) {
		t.Fatalf("prior token accepted in the same execution: %v", err)
	}
	if turn.request.Prompt != "One more thing" || turn.session == "" {
		t.Fatalf("queued prompt: %q, session %q", turn.request.Prompt, turn.session)
	}
	var calls sync.WaitGroup
	for range 2 {
		calls.Go(func() {
			if _, err := client.ToolMXDone(ctx, turn.auth(), ipc.ToolMXMessageRequest{Summary: "**Explicit summary**"}); err != nil {
				t.Errorf("done: %v", err)
			}
		})
	}
	calls.Wait()
	if _, err := client.ToolMXAsk(ctx, turn.auth(), msg); !errors.Is(err, ipc.ErrBadRequest) {
		t.Fatalf("ask after done: %v", err)
	}
	turn.finish(t, "")
	o.wg.Wait()
	if got := taskFromStore(t, o, id).Status; got != store.StatusIdle {
		t.Fatalf("finished task status %q", got)
	}
	rec.requireActiveReactions(t, "$answer")
	rec.requireActiveReactions(t, "$running")
	rec.requireActiveReactions(t, thread, "✅")

	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$legacyReply", ReplyToEventID: thread, Body: "An idle follow-up"})
	turn = r.next(t)
	rec.reaction(t, "$legacyReply", "🚀")
	// Success is valid even when the worktree has uncommitted changes.
	must(t, os.WriteFile(filepath.Join(turn.request.WorktreePath, "uncommitted"), []byte("work"), 0o600))
	turn.finish(t, "")
	o.wg.Wait()
	if got := taskFromStore(t, o, id).Status; got != store.StatusIdle {
		t.Fatalf("dirty worktree task status %q", got)
	}

	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$steer", ThreadRootID: thread, IsCommand: true, Body: "!steer focus here"})
	turn = r.next(t)
	rec.reaction(t, "$steer", "🚀")
	if turn.request.Prompt != "focus here" {
		t.Fatalf("steer prompt %q", turn.request.Prompt)
	}
	turn.finish(t, "fail")
	o.wg.Wait()
	rec.requireActiveReactions(t, "$steer", "❌")
	rec.requireActiveReactions(t, thread, "❌")
	if got := taskFromStore(t, o, id).Status; got != store.StatusFailed {
		t.Fatalf("failed task status %q", got)
	}

	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$fresh", ThreadRootID: thread, IsCommand: true, Body: "!fresh --model fresh-model -- reset context"})
	turn = r.next(t)
	rec.reaction(t, "$fresh", "🚀")
	if turn.session != "" || !strings.Contains(turn.request.Prompt, "Goal: original goal") ||
		!strings.HasSuffix(turn.request.Prompt, "Additional guidance:\nreset context") || turn.request.Model != "fresh-model" ||
		taskFromStore(t, o, id).MatrixThreadID != thread || turn.request.WorktreePath != task.WorktreePath {
		t.Fatalf("fresh turn: session=%q prompt=%q model=%q", turn.session, turn.request.Prompt, turn.request.Model)
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$stop", ThreadRootID: thread, IsCommand: true, Body: "!stop"})
	o.wg.Wait()
	rec.requireActiveReactions(t, "$fresh", "🛑")
	rec.requireActiveReactions(t, thread)
	rec.reaction(t, "$stop", "🛑")
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$dirty", ThreadRootID: thread, IsCommand: true, Body: "!clean"})
	rec.reaction(t, "$dirty", "❌")
	must(t, os.Remove(filepath.Join(task.WorktreePath, "uncommitted")))
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$clean", ThreadRootID: thread, IsCommand: true, Body: "!clean"})
	rec.reaction(t, "$clean", "🧹")
	rec.requireActiveReactions(t, thread, "🧹")
	if got := taskFromStore(t, o, id).Status; got != store.StatusCleaned {
		t.Fatalf("cleaned task status %q", got)
	}
	o.HandleMatrixMessage(ctx, matrix.IncomingMessage{EventID: "$power", ThreadRootID: thread, IsCommand: true, Body: "!shutdown cancel"})

	var roots, questions, done, fallback, failure, updates, powerReplies, noisyControls int
	for _, ev := range rec.snapshot() {
		if ev.Rel.Type == "m.annotation" {
			continue
		}
		if ev.Rel.Type != "m.thread" || ev.Rel.Event != thread {
			roots++
			continue
		}
		switch {
		case strings.Contains(ev.HTML, "<strong>Working</strong>"):
			updates++
			if strings.Contains(ev.HTML, "@alice") || len(ev.Mentions.UserIDs) != 0 {
				t.Fatalf("progress update mentioned user: %+v", ev)
			}
		case strings.Contains(ev.HTML, "<strong>Which route?</strong>"), strings.Contains(ev.HTML, "<strong>Queued reply will be used</strong>"):
			questions++
			requireMention(t, ev)
		case strings.Contains(ev.HTML, "<strong>Explicit summary</strong>"):
			done++
			requireMention(t, ev)
		case strings.Contains(ev.HTML, "<strong>Fallback summary</strong>"):
			fallback++
			requireMention(t, ev)
		case strings.Contains(ev.Body, "Task failed"):
			failure++
			requireMention(t, ev)
		case strings.HasPrefix(ev.Body, "⏻ "):
			powerReplies++
		case strings.Contains(ev.Body, "steered"), strings.Contains(ev.Body, "fresh session"), strings.Contains(ev.Body, "stopping "):
			noisyControls++
		}
	}
	if roots != 1 || questions != 2 || done != 1 || fallback != 1 || failure != 1 || updates != 1 || powerReplies != 1 || noisyControls != 0 {
		t.Fatalf("unexpected cards roots=%d questions=%d done=%d fallback=%d failure=%d progress=%d power=%d noisy=%d",
			roots, questions, done, fallback, failure, updates, powerReplies, noisyControls)
	}
}

func requireMention(t *testing.T, ev matrixEvent) {
	t.Helper()
	if !strings.Contains(ev.Body, "@alice:example.test") || !strings.Contains(ev.HTML, "https://matrix.to/#/@alice:example.test") ||
		!slices.Equal(ev.Mentions.UserIDs, []string{"@alice:example.test"}) {
		t.Fatalf("missing Matrix mention in %+v", ev)
	}
}

func TestForgejoPollRoutesLabelReviewAndMerge(t *testing.T) {
	ctx := context.Background()
	mx, rec := recordMatrix(t)
	r := newControlledRunner(t)
	cfg := testConfig(t)
	no := false
	cfg.Forgejo = config.ForgejoConfig{
		TriggerLabel: "ai", AllowedAuthors: []string{"alice", "bob"},
		AutoSyncMerged: &no, AutoCleanupMerged: &no,
	}
	var listed, merged atomic.Bool
	var branch atomic.Value
	var mode atomic.Int32
	var fetches, unexpected atomic.Int32
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		const repoPath = "/api/v1/repos/owner/repo"
		w.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case repoPath + "/issues":
			if !listed.Load() {
				fmt.Fprint(w, "[]")
				return
			}
			fmt.Fprint(w, `[{"number":12,"state":"open","user":{"login":"alice"}},{"number":13,"state":"open","user":{"login":"intruder"}}]`)
		case repoPath + "/issues/12":
			fetches.Add(1)
			fmt.Fprint(w, `{"number":12,"state":"open","title":"Fix the typo","html_url":"https://forgejo.test/owner/repo/issues/12","body":"remote issue body"}`)
		case repoPath + "/pulls":
			if name := branch.Load(); name != nil {
				fmt.Fprintf(w, `[{"number":99,"state":"open","head":{"ref":%q},"base":{"ref":"main"},"html_url":"https://forgejo.test/owner/repo/pulls/99"}]`, name)
			} else {
				fmt.Fprint(w, "[]")
			}
		case repoPath + "/pulls/99":
			fmt.Fprintf(w, `{"number":99,"state":"open","merged":%t}`, merged.Load())
		case repoPath + "/pulls/99/reviews":
			switch mode.Load() {
			case 0:
				fmt.Fprint(w, `[{"id":2,"state":"REQUEST_CHANGES","user":{"login":"alice"}}]`)
			case 1:
				fmt.Fprint(w, `[{"id":4,"state":"APPROVED","user":{"login":"alice"}},{"id":5,"state":"REQUEST_CHANGES","user":{"login":"intruder"}},{"id":3,"state":"REQUEST_CHANGES","user":{"login":"Alice"}},{"id":7,"state":"DISMISSED","user":{"login":"bob"}},{"id":6,"state":"REQUEST_CHANGES","user":{"login":"bob"}}]`)
			default:
				fmt.Fprint(w, `[{"id":8,"state":"REQUEST_CHANGES","user":{"login":"bob"}},{"id":9,"state":"REQUEST_CHANGES","user":{"login":"alice"}},{"id":10,"state":"COMMENT","user":{"login":"alice"}}]`)
			}
		default:
			unexpected.Add(1)
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(fj.Close)
	cfg.Forgejo.URL = fj.URL
	o := workflowOrchestrator(t, cfg, forgejo.NewClient(fj.URL, "test"), mx, r)
	listed.Store(true)
	o.PollForgejoOnce(ctx)
	o.PollForgejoOnce(ctx)
	if fetches.Load() != 0 || r.num.Load() != 0 {
		t.Fatal("cold poll dispatched issues already carrying the label")
	}
	baseline, found, err := o.store.GetKV(ctx, kvLabelSeenPref+"owner/repo:ai")
	if err != nil || !found || baseline != "[12,13]" {
		t.Fatalf("label baseline = %q, %t, %v", baseline, found, err)
	}
	init, found, err := o.store.GetKV(ctx, kvLabelInitPref+"owner/repo:ai")
	if err != nil || !found || init != "1" {
		t.Fatalf("label init = %q, %t, %v", init, found, err)
	}
	listed.Store(false)
	o.PollForgejoOnce(ctx)
	listed.Store(true)
	o.PollForgejoOnce(ctx)
	turn := r.next(t)
	id := turn.request.TaskID
	task := taskFromStore(t, o, id)
	if task.Kind != store.TaskKindIssue || task.IssueNumber != 12 ||
		!strings.Contains(turn.request.Prompt, task.IssueURL) ||
		!strings.Contains(strings.Join(turn.request.ExtraEnv, "\n"), "DEARDEV_ISSUE_URL="+task.IssueURL) ||
		strings.Contains(turn.request.Prompt, "remote issue body") {
		t.Fatalf("unexpected label dispatch %+v / %q", task, turn.request.Prompt)
	}
	branch.Store(task.Branch)
	o.PollForgejoOnce(ctx) // Associate the PR and enqueue its first review during the initial turn.
	turn.finish(t, "")
	turn = r.next(t)
	task = taskFromStore(t, o, id)
	if task.PRNumber != 99 || !strings.HasSuffix(task.PRURL, "/99") {
		t.Fatalf("PR association overwritten by runner: %+v", task)
	}
	if turn.session != "test-session" || !strings.Contains(turn.request.Prompt, "REQUEST_CHANGES from @alice") ||
		!strings.Contains(turn.request.Prompt, task.PRURL) {
		t.Fatalf("first review wakeup session=%q prompt=%q", turn.session, turn.request.Prompt)
	}
	turn.finish(t, "")
	o.wg.Wait()
	mode.Store(1)
	o.PollForgejoOnce(ctx)
	cursor, found, err := o.store.GetKV(ctx, kvLastReviewPref+id)
	if err != nil || !found || cursor != "7" || o.tracker.busy(id) {
		t.Fatalf("superseded reviews: cursor=%q found=%t err=%v busy=%t", cursor, found, err, o.tracker.busy(id))
	}
	mode.Store(2)
	o.PollForgejoOnce(ctx)
	turn = r.next(t)
	if !strings.Contains(turn.request.Prompt, "REQUEST_CHANGES from @alice") ||
		strings.Contains(turn.request.Prompt, "REQUEST_CHANGES from @bob") {
		t.Fatalf("reviews did not produce a single wakeup: %q", turn.request.Prompt)
	}
	o.PollForgejoOnce(ctx)
	turn.finish(t, "")
	o.wg.Wait()
	if n := r.num.Load(); n != 3 {
		t.Fatalf("review cursor allowed duplicate wakeup (%d turns)", n)
	}

	merged.Store(true)
	o.PollForgejoOnce(ctx)
	o.PollForgejoOnce(ctx)
	merges, reviews := 0, 0
	for _, ev := range rec.snapshot() {
		if ev.Rel.Type != "m.thread" || ev.Rel.Event != task.MatrixThreadID {
			continue
		}
		if strings.Contains(ev.Body, "PR #99 merged") {
			merges++
		}
		if strings.Contains(ev.Body, "alice requested changes") {
			reviews++
		}
	}
	if merges != 1 || reviews != 2 || fetches.Load() != 1 || unexpected.Load() != 0 {
		t.Fatalf("merge cards %d, review cards %d, issue fetches %d, unexpected calls %d", merges, reviews, fetches.Load(), unexpected.Load())
	}
}

func TestForgejoAndDocumentToolsOverIPC(t *testing.T) {
	ctx := context.Background()
	r := newControlledRunner(t)
	cfg := testConfig(t)
	cfg.Forgejo.FJBin = script(t, `
printf '%s\n' "$PWD" "$EDITOR" "$VISUAL" "$GIT_TERMINAL_PROMPT" "$FJ_FALLBACK_HOST" "$XDG_DATA_HOME"
printf '<%s>\n' "$@"
printf 'diagnostic' >&2
exit 7
`)
	cfg.Forgejo.FJDataDir = t.TempDir()
	maxDocSize := int64(30)
	cfg.Docs = config.DocsConfig{
		MaxFileBytes: &maxDocSize,
		RcloneBin: script(t, `
for last do :; done
case "$*" in
*bigdoc*) printf 'this document intentionally exceeds the configured limit' > "${last}/plan.md" ;;
*) printf '# Project plan' > "${last}/plan.md" ;;
esac
`),
	}
	var downloads atomic.Int32
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "token private" {
			http.Error(w, "missing auth", http.StatusUnauthorized)
			return
		}
		switch req.URL.Path {
		case "/api/v1/repos/owner/repo/issues":
			w.WriteHeader(http.StatusUnprocessableEntity)
			body, _ := io.ReadAll(req.Body)
			fmt.Fprintf(w, "%s %s %s", req.Method, req.URL.RawQuery, body)
		case "/attachments/report.txt":
			downloads.Add(1)
			fmt.Fprint(w, "private report")
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(fj.Close)
	cfg.Forgejo.URL = fj.URL
	o := workflowOrchestrator(t, cfg, forgejo.NewClient(fj.URL, "private"), nil, r)
	client := startTestIPC(t, o)
	_, err := client.NewTask(ctx, ipc.NewTaskRequest{Repo: "owner/repo", Goal: "Use tools"})
	must(t, err)
	turn := r.next(t)
	auth := turn.auth()
	wt := turn.request.WorktreePath
	wrong := ipc.ToolAuth{TaskID: "another-task", TaskToken: auth.TaskToken}
	if _, err := client.ToolFJExec(ctx, wrong, ipc.ToolFJExecRequest{}); !errors.Is(err, ipc.ErrUnauthorized) {
		t.Fatalf("cross-task auth = %v", err)
	}
	res, err := client.ToolFJExec(ctx, auth, ipc.ToolFJExecRequest{Args: []string{"-H", "custom", "pr", "list", "--help"}})
	must(t, err)
	if res.ExitCode != 7 || res.Stderr != "diagnostic" ||
		res.Stdout != strings.Join([]string{wt, "false", "false", "0", cfg.ForgejoHost(), cfg.Forgejo.FJDataDir, "<-H>", "<custom>", "<pr>", "<list>", "<--help>", ""}, "\n") {
		t.Fatalf("fj result: %+v", res)
	}
	for _, args := range [][]string{{"auth", "list"}, {"repo", "delete"}, {"pr", "merge", "3"}, {"--cwd", "/tmp", "issue", "list"}} {
		if _, err := client.ToolFJExec(ctx, auth, ipc.ToolFJExecRequest{Args: args}); !errors.Is(err, ipc.ErrBadRequest) {
			t.Fatalf("fj policy for %v: %v", args, err)
		}
	}
	api, err := client.ToolFJAPI(ctx, auth, ipc.ToolFJAPIRequest{
		Method: "POST", Path: "/api/v1/repos/owner/repo/issues?limit=1", Body: `{"title":"example"}`,
	})
	must(t, err)
	if api.StatusCode != 422 || api.Body != `POST limit=1 {"title":"example"}` {
		t.Fatalf("raw API result: %+v", api)
	}
	for _, path := range []string{"/api/v1/repos/other/repo/issues", "/api/v1/repos/owner/repo/pulls/1/merge"} {
		_, err := client.ToolFJAPI(ctx, auth, ipc.ToolFJAPIRequest{Method: "POST", Path: path})
		if !errors.Is(err, ipc.ErrBadRequest) {
			t.Fatalf("forgejo raw mutation %s: %v", path, err)
		}
	}
	outside := t.TempDir()
	must(t, os.Symlink(outside, filepath.Join(wt, "link")))
	for _, output := range []string{"../escaped", filepath.Join(outside, "escaped"), "link/escaped"} {
		if _, err := client.ToolFJDownload(ctx, auth, ipc.ToolFJDownloadRequest{
			URL: "/attachments/report.txt", OutputPath: output,
		}); !errors.Is(err, ipc.ErrBadRequest) {
			t.Fatalf("download output %q = %v", output, err)
		}
		if _, err := client.ToolDocPull(ctx, auth, ipc.ToolDocPullRequest{
			Ref: "https://docs.google.com/document/d/example/edit", OutputPath: output,
		}); !errors.Is(err, ipc.ErrBadRequest) {
			t.Fatalf("document output %q = %v", output, err)
		}
	}
	attachment, err := client.ToolFJDownload(ctx, auth, ipc.ToolFJDownloadRequest{URL: fj.URL + "/attachments/report.txt"})
	must(t, err)
	if attachment.Path != filepath.Join(wt, ".deardev-attachments", "report.txt") || attachment.SizeBytes != 14 || downloads.Load() != 1 {
		t.Fatalf("download result %+v, HTTP requests %d", attachment, downloads.Load())
	}
	data, err := os.ReadFile(attachment.Path)
	must(t, err)
	if string(data) != "private report" {
		t.Fatalf("attachment contents %q", data)
	}
	doc, err := client.ToolDocPull(ctx, auth, ipc.ToolDocPullRequest{Ref: "https://docs.google.com/document/d/example/edit"})
	must(t, err)
	if doc.Path != filepath.Join(wt, ".deardev-docs", "plan.md") {
		t.Fatalf("document result %+v", doc)
	}
	if _, err := client.ToolDocPull(ctx, auth, ipc.ToolDocPullRequest{
		Ref: "https://docs.google.com/document/d/bigdoc/edit", OutputPath: "big.md",
	}); err == nil {
		t.Fatal("document size limit not enforced")
	}
	requireArtifact(t, filepath.Join(wt, "big.md"), false)
	turn.finish(t, "")
	o.wg.Wait()
}

func TestAgentShutdownWaitsForSuccessfulTurn(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Power.Enabled = new(true)
	cfg.Power.CheckSSH = new(false)
	cfg.Power.CheckDesktopIdle = new(false)
	cfg.Power.NotifyDesktop = new(false)
	cfg.Power.GracePeriod = config.Duration(time.Hour)
	cfg.Power.AllowAgentShutdown = true
	mx, _ := recordMatrix(t)
	r := newControlledRunner(t)
	o := workflowOrchestrator(t, cfg, nil, mx, r)
	client := startTestIPC(t, o)
	_, err := client.NewTask(ctx, ipc.NewTaskRequest{Repo: "owner/repo", Goal: "Task with shutdown"})
	must(t, err)
	turn := r.next(t)
	auth := turn.auth()
	req := ipc.ShutdownRequest{FromTask: auth.TaskID, Source: "agent:test"}
	for _, token := range []string{"", "wrong"} {
		req.TaskToken = token
		if _, err := client.Shutdown(ctx, req); !errors.Is(err, ipc.ErrUnauthorized) {
			t.Fatalf("invalid shutdown token %q: %v", token, err)
		}
	}
	req.TaskToken = auth.TaskToken
	for _, forbidden := range []ipc.ShutdownRequest{
		{Force: true}, {Cancel: true}, {AfterTask: auth.TaskID}, {DryRun: true},
	} {
		forbidden.FromTask, forbidden.TaskToken = auth.TaskID, auth.TaskToken
		if _, err := client.Shutdown(ctx, forbidden); !errors.Is(err, ipc.ErrBadRequest) {
			t.Fatalf("accepted task-originated shutdown option %+v: %v", forbidden, err)
		}
	}
	res, err := client.Shutdown(ctx, req)
	must(t, err)
	if !res.Accepted || o.power.State().WhenIdleArmed {
		t.Fatalf("shutdown was not deferred until turn completion: %+v", res)
	}
	_, err = client.ToolMXAsk(ctx, auth, ipc.ToolMXMessageRequest{Question: "Continue?"})
	must(t, err)
	turn.finish(t, "")
	o.wg.Wait()
	if state := o.power.State(); state.WhenIdleArmed || state.CountdownActive {
		t.Fatalf("waiting task triggered shutdown: %+v", state)
	}
	_, err = client.AppendTask(ctx, auth.TaskID, ipc.SupplementRequest{Content: "Proceed"})
	must(t, err)
	turn = r.next(t)
	req.TaskToken = turn.auth().TaskToken
	_, err = client.Shutdown(ctx, req)
	must(t, err)
	turn.finish(t, "")
	o.wg.Wait()
	if state := o.power.State(); !state.WhenIdleArmed || !state.CountdownActive {
		t.Fatalf("successful task did not start shutdown: %+v", state)
	}
	if _, err := client.Shutdown(ctx, ipc.ShutdownRequest{Cancel: true}); err != nil {
		t.Fatal(err)
	}
	if state := o.power.State(); state.WhenIdleArmed || state.CountdownActive {
		t.Fatalf("shutdown not cancelled: %+v", state)
	}
}

func TestCompletionDiscoversPRBeforeSendingCard(t *testing.T) {
	for _, kind := range []string{"explicit", "fallback"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			r := newControlledRunner(t)
			mx, rec := recordMatrix(t)
			var branch atomic.Value
			const prURL = "https://forgejo.test/owner/repo/pulls/4"
			fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/api/v1/repos/owner/repo/pulls" {
					http.NotFound(w, req)
					return
				}
				fmt.Fprintf(w, `[{"number":4,"html_url":%q,"head":{"ref":%q}}]`, prURL, branch.Load())
			}))
			t.Cleanup(fj.Close)
			o := workflowOrchestrator(t, testConfig(t), forgejo.NewClient(fj.URL, "test"), mx, r)
			res, err := o.NewTask(ctx, ipc.NewTaskRequest{Repo: "owner/repo", Goal: "Open a PR"})
			must(t, err)
			turn := r.next(t)
			branch.Store(taskFromStore(t, o, res.TaskID).Branch)
			if kind == "explicit" {
				_, err := o.ToolMXDone(ctx, turn.auth(), ipc.ToolMXMessageRequest{Summary: "PR opened"})
				must(t, err)
				if !slices.ContainsFunc(rec.snapshot(), func(ev matrixEvent) bool {
					return strings.Contains(ev.Body, "PR opened") && strings.Contains(ev.HTML, `href="`+prURL+`"`)
				}) {
					t.Fatal("explicit completion did not link the PR while the runner was active")
				}
			}
			turn.finish(t, "")
			o.wg.Wait()
			task := taskFromStore(t, o, res.TaskID)
			if task.PRNumber != 4 || task.PRURL != prURL {
				t.Fatalf("PR association: %+v", task)
			}
			cards := 0
			for _, ev := range rec.snapshot() {
				if strings.Contains(ev.Body, "Task complete") {
					cards++
					requireMention(t, ev)
					if !strings.Contains(ev.HTML, `href="`+prURL+`"`) {
						t.Fatalf("completion card did not link PR: %+v", ev)
					}
				}
			}
			if cards != 1 {
				t.Fatalf("completion cards = %d", cards)
			}
		})
	}
}

func TestMatrixRunUsesExplicitIssueReplyAndComment(t *testing.T) {
	ctx := context.Background()
	r := newControlledRunner(t)
	mx, rec := recordMatrix(t)
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/v1/repos/owner/repo/issues/12":
			fmt.Fprint(w, `{"number":12,"state":"open","title":"Issue task"}`)
		case "/api/v1/repos/owner/repo/pulls":
			fmt.Fprint(w, "[]")
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(fj.Close)
	o := workflowOrchestrator(t, testConfig(t), forgejo.NewClient(fj.URL, "test"), mx, r)
	must(t, o.store.UpsertTask(ctx, &store.Task{
		ID: "existing", Repo: "owner/repo", Status: store.StatusIdle, MatrixThreadID: "$known",
	}))
	must(t, o.store.SaveMatrixRef(ctx, mx.RoomID(), "$issue", "issue", "https://forgejo.test/owner/repo/issues/12#issuecomment-47"))
	for _, root := range []string{"$known", "$unknown"} {
		t.Run(root, func(t *testing.T) {
			msg := matrix.IncomingMessage{EventID: "$run" + root, ThreadRootID: root, ReplyToEventID: "$issue",
				IsCommand: true, Body: "!run -- keep it small"}
			task, issue, err := o.matrixContext(ctx, msg)
			must(t, err)
			if (task != nil) != (root == "$known") || !strings.HasSuffix(issue, "#issuecomment-47") {
				t.Fatalf("task and issue context: %+v, %q", task, issue)
			}
			o.HandleMatrixMessage(ctx, msg)
			rec.reaction(t, msg.EventID, "🚀")
			turn := r.next(t)
			if prompt := turn.request.Prompt; !strings.Contains(prompt, "keep it small") ||
				!strings.Contains(prompt, "Focus on comment #47") {
				t.Fatalf("comment guidance missing from prompt %q", prompt)
			}
			turn.finish(t, "")
			o.wg.Wait()
		})
	}
}

func TestSupplementStartsWithTaskContextWithoutSession(t *testing.T) {
	ctx := context.Background()
	r := newControlledRunner(t)
	o := workflowOrchestrator(t, testConfig(t), nil, nil, r)
	res, err := o.NewTask(ctx, ipc.NewTaskRequest{Repo: "owner/repo", Goal: "Original goal"})
	must(t, err)
	r.next(t).finish(t, "")
	o.wg.Wait()
	for _, kind := range []string{"append", "steer"} {
		t.Run(kind, func(t *testing.T) {
			must(t, o.store.SetTaskSession(ctx, res.TaskID, ""))
			if kind == "append" {
				_, err = o.AppendTask(ctx, res.TaskID, ipc.SupplementRequest{Content: "Additional request"})
			} else {
				_, err = o.SteerTask(ctx, res.TaskID, "Additional request")
			}
			must(t, err)
			turn := r.next(t)
			if prompt := turn.request.Prompt; turn.session != "" ||
				!strings.Contains(prompt, "Goal: Original goal") || !strings.Contains(prompt, "owner/repo") ||
				!strings.HasSuffix(prompt, "Additional guidance:\nAdditional request") {
				t.Fatalf("supplement launched with session %q and prompt %q", turn.session, prompt)
			}
			turn.finish(t, "")
			o.wg.Wait()
		})
	}
}

func TestStopAndSteerCancelAdmittedTools(t *testing.T) {
	for _, action := range []string{"stop", "steer", "IPC cancellation"} {
		t.Run(action, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			toolCtx, cancelTools := context.WithCancel(ctx)
			defer cancelTools()
			cfg := testConfig(t)
			fjStarted := filepath.Join(t.TempDir(), "started")
			docStarted := filepath.Join(t.TempDir(), "started")
			cfg.Forgejo.FJBin = script(t, fmt.Sprintf("touch %q\nsleep 30\n", fjStarted))
			cfg.Docs.RcloneBin = script(t, fmt.Sprintf("touch %q\nsleep 30\n", docStarted))
			downloadStarted := make(chan struct{})
			downloadCanceled := make(chan struct{})
			fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/attachments/report.txt" {
					http.NotFound(w, req)
					return
				}
				close(downloadStarted)
				<-req.Context().Done()
				close(downloadCanceled)
			}))
			t.Cleanup(fj.Close)
			r := newControlledRunner(t)
			o := workflowOrchestrator(t, cfg, forgejo.NewClient(fj.URL, "test"), nil, r)
			res, err := o.NewTask(ctx, ipc.NewTaskRequest{Repo: "owner/repo", Goal: "Begin long tools"})
			must(t, err)
			turn := r.next(t)
			auth := turn.auth()
			results := make(chan error, 3)
			go func() {
				_, err := o.ToolFJExec(toolCtx, auth, ipc.ToolFJExecRequest{Args: []string{"issue", "list"}})
				results <- err
			}()
			go func() {
				_, err := o.ToolDocPull(toolCtx, auth, ipc.ToolDocPullRequest{Ref: "https://docs.google.com/document/d/example/edit"})
				results <- err
			}()
			go func() {
				_, err := o.ToolFJDownload(toolCtx, auth, ipc.ToolFJDownloadRequest{URL: "/attachments/report.txt"})
				results <- err
			}()
			select {
			case <-downloadStarted:
			case <-ctx.Done():
				t.Fatal("attachment request failed to start")
			}
			for _, marker := range []string{fjStarted, docStarted} {
				for {
					if _, err := os.Stat(marker); err == nil {
						break
					}
					select {
					case <-time.After(10 * time.Millisecond):
					case <-ctx.Done():
						t.Fatalf("tool failed to start: %s", marker)
					}
				}
			}
			switch action {
			case "stop":
				_, err = o.StopTask(ctx, res.TaskID)
			case "steer":
				_, err = o.SteerTask(ctx, res.TaskID, "Change direction")
			default:
				cancelTools()
			}
			must(t, err)
			finishBy := time.After(5 * time.Second)
			for range 3 {
				select {
				case err := <-results:
					if !errors.Is(err, context.Canceled) {
						t.Errorf("tool returned %v, want cancellation", err)
					}
				case <-finishBy:
					t.Fatal("tool did not cancel")
				}
			}
			select {
			case <-downloadCanceled:
			case <-finishBy:
				t.Fatal("Forgejo did not see the attachment request cancel")
			}
			switch action {
			case "steer":
				next := r.next(t)
				if next.auth() == auth || !strings.Contains(next.request.Prompt, "Change direction") {
					t.Fatalf("steered turn: %+v", next.request)
				}
				next.finish(t, "")
			case "IPC cancellation":
				turn.finish(t, "")
			}
			o.wg.Wait()
		})
	}
}

func TestAutoShutdownIntentIsScopedToDispatch(t *testing.T) {
	for _, scenario := range []string{"completion", "cancel while queued", "repo default"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			cfg := testConfig(t)
			cfg.Power.Enabled = new(true)
			cfg.Power.CheckSSH = new(false)
			cfg.Power.CheckDesktopIdle = new(false)
			cfg.Power.NotifyDesktop = new(false)
			cfg.Power.GracePeriod = config.Duration(time.Hour)
			cfg.Repos[0].AutoShutdown = scenario == "repo default"
			r := newControlledRunner(t)
			o := workflowOrchestrator(t, cfg, nil, nil, r)
			if scenario == "cancel while queued" {
				o.sem.SetLimit(1)
				must(t, o.sem.Acquire(ctx))
			}
			res, err := o.NewTask(ctx, ipc.NewTaskRequest{
				Repo: "owner/repo", Goal: "Shutdown once", AutoShutdown: scenario != "repo default",
			})
			must(t, err)
			if !taskFromStore(t, o, res.TaskID).AutoShutdown {
				t.Fatal("dispatch did not record auto-shutdown")
			}
			if scenario == "cancel while queued" {
				_, err := o.Shutdown(ctx, ipc.ShutdownRequest{Cancel: true})
				must(t, err)
				if taskFromStore(t, o, res.TaskID).AutoShutdown {
					t.Fatal("cancel did not clear queued intent")
				}
				o.sem.Release()
			}
			r.next(t).finish(t, "")
			o.wg.Wait()
			if want := scenario != "cancel while queued"; o.power.State().WhenIdleArmed != want {
				t.Fatalf("shutdown armed = %t, want %t", o.power.State().WhenIdleArmed, want)
			}
			if taskFromStore(t, o, res.TaskID).AutoShutdown {
				t.Fatal("completed execution retained auto-shutdown")
			}
			_, err = o.Shutdown(ctx, ipc.ShutdownRequest{Cancel: true})
			must(t, err)
			_, err = o.AppendTask(ctx, res.TaskID, ipc.SupplementRequest{Content: "Unrelated follow-up"})
			must(t, err)
			r.next(t).finish(t, "")
			o.wg.Wait()
			if want := scenario == "repo default"; o.power.State().WhenIdleArmed != want {
				t.Fatalf("follow-up armed shutdown = %t, want %t", o.power.State().WhenIdleArmed, want)
			}
		})
	}
}

func TestForgejoPollKeepsMigratedLabelHistory(t *testing.T) {
	ctx := context.Background()
	r := newControlledRunner(t)
	cfg := testConfig(t)
	cfg.Forgejo.TriggerLabel = "ai"
	fj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/v1/repos/owner/repo/issues":
			fmt.Fprint(w, `[{"number":12,"state":"open"},{"number":13,"state":"open"}]`)
		case "/api/v1/repos/owner/repo/issues/13":
			fmt.Fprint(w, `{"number":13,"state":"open","title":"Newly labeled"}`)
		case "/api/v1/repos/owner/repo/pulls":
			fmt.Fprint(w, "[]")
		default:
			t.Errorf("unexpected Forgejo request %s", req.URL.Path)
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(fj.Close)
	o := workflowOrchestrator(t, cfg, forgejo.NewClient(fj.URL, "test"), nil, r)
	must(t, o.store.SetKV(ctx, kvLabelSeenPref+"owner/repo", "[12]"))
	o.PollForgejoOnce(ctx)
	turn := r.next(t)
	if task := taskFromStore(t, o, turn.request.TaskID); task.IssueNumber != 13 {
		t.Fatalf("dispatched issue %d, want 13", task.IssueNumber)
	}
	turn.finish(t, "")
	o.wg.Wait()
	seen, found, err := o.store.GetKV(ctx, kvLabelSeenPref+"owner/repo:ai")
	if err != nil || !found || seen != "[12,13]" {
		t.Fatalf("migrated label history = %q, %t, %v", seen, found, err)
	}
}
