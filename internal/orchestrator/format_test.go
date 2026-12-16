package orchestrator

import (
	"strings"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func TestFormatTaskCompletedMessage_ReadyWithSummary(t *testing.T) {
	task := &store.Task{
		ID:          "cc-demo-42",
		ShortID:     42,
		IssueURL:    "https://forge.example/cc/demo/issues/42",
		PRNumber:    108,
		PRURL:       "https://forge.example/cc/demo/pulls/108",
		DiffStat:    "2 files changed, 15 insertions(+)",
		LastSummary: "  Added <details> helper & \"tests\".\nVerified output.  ",
	}

	plain, html := formatTaskCompletedMessage(task, 12*time.Second, 1, false)

	for _, want := range []string{
		"✅ [#42 cc-demo-42] Ready (12s)",
		"2 files changed, 15 insertions(+)",
		"PR #108: https://forge.example/cc/demo/pulls/108",
		"Remaining active: 1",
		"\n\nAgent reply:\nAdded <details> helper & \"tests\".\nVerified output.",
	} {
		if !strings.Contains(plain, want) {
			t.Errorf("plain message missing %q\ngot:\n%s", want, plain)
		}
	}

	for _, want := range []string{
		"✅",
		"Ready (12s)",
		`<a href="https://forge.example/cc/demo/issues/42">[#42 cc-demo-42]</a>`,
		`<code>2 files changed, 15 insertions(+)</code>`,
		`<a href="https://forge.example/cc/demo/pulls/108">PR #108</a>`,
		"Remaining active: 1",
		"<details><summary>Agent reply</summary>",
		"<pre><code>Added &lt;details&gt; helper &amp; &#34;tests&#34;.\nVerified output.</code></pre></details>",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("html message missing %q\ngot:\n%s", want, html)
		}
	}
}

func TestFormatTaskCompletedMessage_NoCommitsWithQuestion(t *testing.T) {
	task := &store.Task{
		ID:          "cc-demo-7",
		ShortID:     7,
		IssueURL:    "https://forge.example/cc/demo/issues/7",
		LastSummary: "Should <config> default to \"strict\" & fail fast?",
	}

	plain, html := formatTaskCompletedMessage(task, 5*time.Second, 0, true)

	for _, want := range []string{
		"⚠️ [#7 cc-demo-7] No new commits (5s)",
		"https://forge.example/cc/demo/issues/7",
		"Remaining active: 0",
		"Reply with !append or !rework to continue.",
		"\n\nAgent reply:\nShould <config> default to \"strict\" & fail fast?",
	} {
		if !strings.Contains(plain, want) {
			t.Errorf("plain message missing %q\ngot:\n%s", want, plain)
		}
	}
	if strings.Contains(plain, "✅") {
		t.Errorf("noCommits plain message should not contain ✅: %s", plain)
	}

	for _, want := range []string{
		"⚠️",
		"No new commits (5s)",
		"<code>!append</code>",
		"<code>!rework</code>",
		"<details><summary>Agent reply</summary>",
		"<pre><code>Should &lt;config&gt; default to &#34;strict&#34; &amp; fail fast?</code></pre></details>",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("html message missing %q\ngot:\n%s", want, html)
		}
	}
	if strings.Contains(html, "✅") {
		t.Errorf("noCommits html message should not contain ✅: %s", html)
	}
}

func TestFormatTaskCompletedMessage_EmptySummaryOmitsDetails(t *testing.T) {
	for _, noCommits := range []bool{false, true} {
		task := &store.Task{
			ID:          "cc-demo-9",
			LastSummary: "   \n\t ",
		}
		plain, html := formatTaskCompletedMessage(task, 3*time.Second, 0, noCommits)
		if strings.Contains(plain, "Agent reply:") {
			t.Errorf("noCommits=%v: plain should not include Agent reply when summary is empty:\n%s", noCommits, plain)
		}
		if strings.Contains(html, "<details>") {
			t.Errorf("noCommits=%v: html should not include <details> when summary is empty:\n%s", noCommits, html)
		}
	}
}
