package orchestrator

import (
	"strings"
	"testing"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func TestCompletionCard(t *testing.T) {
	o := &Orchestrator{matrix: matrix.NewClient("", "", "", []string{"@alice:matrix.test", "@bob:matrix.test"})}
	task := &store.Task{
		ID: "test-9", ShortID: 9, IssueNumber: 9, IssueURL: "https://forgejo.test/issues/9",
		PRNumber: 10, PRURL: "https://forgejo.test/pulls/10", DiffStat: "1 file changed",
		Branch: "deardev/issue-9",
	}
	plain, html := o.completionCard(task, "**Ready** <script>")
	for _, want := range []string{"✅", "@alice:matrix.test", task.PRURL, task.DiffStat} {
		if !strings.Contains(plain, want) || !strings.Contains(html, want) {
			t.Fatalf("missing %q in %q or %q", want, plain, html)
		}
	}
	if strings.Contains(plain, "@bob") || strings.Contains(html, "<script>") ||
		!strings.Contains(html, "<strong>Ready</strong> &lt;script&gt;") {
		t.Fatalf("unexpected card %s / %s", plain, html)
	}
	task.PRURL = ""
	_, html = o.completionCard(task, "")
	if !strings.Contains(html, task.IssueURL) {
		t.Fatalf("missing issue link in %q", html)
	}
	task.IssueURL = ""
	plain, html = o.completionCard(task, "done")
	if !strings.Contains(plain, task.Branch) || !strings.Contains(html, task.Branch) {
		t.Fatalf("missing branch fallback in %q / %q", plain, html)
	}
}

func TestProminentCardHints(t *testing.T) {
	o := &Orchestrator{matrix: matrix.NewClient("", "", "", []string{"@alice:matrix.test"})}
	task := &store.Task{ID: "test-1", ShortID: 1}
	qp, qh := o.prominentCard("❓", "Question from the agent", task, "Which **option**?")
	if !strings.Contains(qp, "Reply directly in this thread to continue") || !strings.Contains(qh, "Reply directly in this thread to continue") ||
		!strings.Contains(qh, "https://matrix.to/#/@alice:matrix.test") {
		t.Fatalf("unexpected question card:\n%s\n%s", qp, qh)
	}
	fp, fh := o.prominentCard("❌", "Task failed", task, "")
	if !strings.Contains(fp, "Task failed") || !strings.Contains(fp, "!logs") || !strings.Contains(fh, "!logs") ||
		!strings.Contains(fh, "https://matrix.to/#/@alice:matrix.test") {
		t.Fatalf("unexpected failure card:\n%s\n%s", fp, fh)
	}
}

func TestStatusAndTaskDetailFormatting(t *testing.T) {
	st := &ipc.StatusResponse{
		ActiveTasks:          []*store.Task{{ID: "t1", ShortID: 1, Status: store.StatusRunning, Agent: "codex", IssueTitle: "Fix login"}},
		WaitingTasks:         []*store.Task{{ID: "t2", ShortID: 2, Status: store.StatusWaiting, Agent: "agy", IssueTitle: "Need API spec"}},
		ActivitySummary:      "idle",
		ShutdownWhenIdle:     true,
		ShutdownPending:      true,
		ShutdownRemainingSec: 45,
	}
	sp, sh := formatStatusMessage(st)
	for _, want := range []string{"Running", "Waiting", "Recent", "Power", "45s", "Fix login", "Need API spec"} {
		if !strings.Contains(sp, want) || !strings.Contains(sh, want) {
			t.Errorf("status message missing %q:\nplain=%s\nhtml=%s", want, sp, sh)
		}
	}

	freeDet := &ipc.TaskDetailResponse{Task: &store.Task{
		ID: "free-3", ShortID: 3, Kind: store.TaskKindFreeform, Repo: "owner/repo",
		IssueNumber: 0, IssueTitle: "Refactor parser", Agent: "codex", Model: "gpt-5",
		Branch: "deardev/free-3", BaseBranch: "main", Status: store.StatusIdle,
	}}
	dp, dh := formatTaskDetailMessage(freeDet)
	if strings.Contains(dp, "#0") || strings.Contains(dh, "#0") {
		t.Fatalf("freeform task detail must not render #0:\n%s\n%s", dp, dh)
	}
	if !strings.Contains(dp, "freeform") || !strings.Contains(dp, "codex / gpt-5") {
		t.Fatalf("unexpected freeform task detail:\n%s", dp)
	}
}
