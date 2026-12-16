package orchestrator

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/runner"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func taskTag(t *store.Task) string {
	if t == nil {
		return ""
	}
	if t.ShortID > 0 {
		return fmt.Sprintf("#%d %s", t.ShortID, t.ID)
	}
	return t.ID
}

func (o *Orchestrator) notifyTaskStarted(ctx context.Context, t *store.Task, kind string, docCount int) {
	runnerInfo := t.Agent
	if t.Model != "" {
		runnerInfo += " / " + t.Model
	}
	tag := taskTag(t)
	plain := fmt.Sprintf("🚀 [%s] Started (%s, %s)", tag, kind, runnerInfo)
	if docCount > 0 {
		plain += fmt.Sprintf(" — %d docs attached", docCount)
	}
	if t.IssueURL != "" {
		plain += "\n" + t.IssueURL
	}

	label := fmt.Sprintf("[%s]", tag)
	if t.IssueURL != "" {
		label = matrix.FormatLink(t.IssueURL, label)
	} else {
		label = matrix.FormatBold(label)
	}
	html := fmt.Sprintf("🚀 %s Started (%s, %s)", label, matrix.EscapeHTML(kind), matrix.FormatCode(runnerInfo))
	if docCount > 0 {
		html += fmt.Sprintf(" — %d docs attached", docCount)
	}
	o.notifyMatrixRef(ctx, plain, html, "task", t.ID)
}

func (o *Orchestrator) notifyTaskCompleted(ctx context.Context, t *store.Task, elapsed time.Duration, noCommits bool) {
	remaining, _ := o.activeTaskDescriptions(ctx, t.ID)
	plain, html := formatTaskCompletedMessage(t, elapsed, len(remaining), noCommits)
	o.notifyMatrixRef(ctx, plain, html, "task", t.ID)
}

func formatTaskCompletedMessage(t *store.Task, elapsed time.Duration, remainingCount int, noCommits bool) (string, string) {
	if t == nil {
		return "", ""
	}
	dur := elapsed.Round(time.Second).String()
	tag := taskTag(t)

	title := matrix.FormatBold("[" + tag + "]")
	if t.IssueURL != "" {
		title = matrix.FormatLink(t.IssueURL, "["+tag+"]")
	}

	plainHeader := fmt.Sprintf("✅ [%s] Ready (%s)", tag, dur)
	htmlHeader := fmt.Sprintf("✅ %s Ready (%s)", title, matrix.EscapeHTML(dur))
	if noCommits {
		plainHeader = fmt.Sprintf("⚠️ [%s] No new commits (%s)", tag, dur)
		htmlHeader = fmt.Sprintf("⚠️ %s No new commits (%s)", title, matrix.EscapeHTML(dur))
	}

	plainParts := []string{plainHeader}
	htmlParts := []string{htmlHeader}
	if t.DiffStat != "" {
		plainParts = append(plainParts, t.DiffStat)
		htmlParts = append(htmlParts, matrix.FormatCode(t.DiffStat))
	}
	if t.PRNumber > 0 && t.PRURL != "" {
		plainParts = append(plainParts, fmt.Sprintf("PR #%d: %s", t.PRNumber, t.PRURL))
		htmlParts = append(htmlParts, matrix.FormatLink(t.PRURL, fmt.Sprintf("PR #%d", t.PRNumber)))
	} else if t.IssueURL != "" {
		plainParts = append(plainParts, t.IssueURL)
	}
	remainingPart := fmt.Sprintf("Remaining active: %d", remainingCount)
	plainParts = append(plainParts, remainingPart)
	htmlParts = append(htmlParts, remainingPart)

	plain := strings.Join(plainParts, " | ")
	html := strings.Join(htmlParts, " | ")

	if noCommits {
		plain += "\nReply with !append or !rework to continue."
		html += "<br>Reply with " + matrix.FormatCode("!append") + " or " + matrix.FormatCode("!rework") + " to continue."
	}

	if summary := strings.TrimSpace(t.LastSummary); summary != "" {
		plain += "\n\nAgent reply:\n" + summary
		html += matrix.FormatDetails("Agent reply", summary)
	}
	return plain, html
}

func formatStatusMessage(st *ipc.StatusResponse) (string, string) {
	var plain, html strings.Builder
	plain.WriteString("deardev Status\n")
	html.WriteString("<b>deardev Status</b><br>")

	if len(st.ActiveTasks) == 0 {
		plain.WriteString("Active: none\n")
		html.WriteString("Active: <i>none</i><br>")
	} else {
		fmt.Fprintf(&plain, "Active (%d):\n", len(st.ActiveTasks))
		fmt.Fprintf(&html, "Active (%d):<ul>", len(st.ActiveTasks))
		for _, t := range st.ActiveTasks {
			line := fmt.Sprintf("- %s [%s] (%s)", taskTag(t), t.Status, t.Agent)
			plain.WriteString(line + "\n")
			if t.ShortID > 0 {
				fmt.Fprintf(&html, "<li>%s %s [%s] (%s)</li>", matrix.FormatBold(fmt.Sprintf("#%d", t.ShortID)), matrix.FormatCode(t.ID), matrix.EscapeHTML(t.Status), matrix.EscapeHTML(t.Agent))
			} else {
				fmt.Fprintf(&html, "<li>%s [%s] (%s)</li>", matrix.FormatCode(t.ID), matrix.EscapeHTML(t.Status), matrix.EscapeHTML(t.Agent))
			}
		}
		html.WriteString("</ul>")
	}

	if len(st.RecentTasks) > 0 {
		plain.WriteString("Recent:\n")
		html.WriteString("Recent:<ul>")
		count := 0
		for _, t := range st.RecentTasks {
			if t.Status == store.StatusRunning || t.Status == store.StatusQueued {
				continue
			}
			if count >= 5 {
				break
			}
			count++
			prPart := ""
			htmlPR := ""
			if t.PRNumber > 0 && t.PRURL != "" {
				prPart = fmt.Sprintf(" PR #%d", t.PRNumber)
				htmlPR = " " + matrix.FormatLink(t.PRURL, fmt.Sprintf("PR #%d", t.PRNumber))
			}
			fmt.Fprintf(&plain, "- %s [%s]%s\n", taskTag(t), t.Status, prPart)
			if t.ShortID > 0 {
				fmt.Fprintf(&html, "<li>%s %s [%s]%s</li>", matrix.FormatBold(fmt.Sprintf("#%d", t.ShortID)), matrix.FormatCode(t.ID), matrix.EscapeHTML(t.Status), htmlPR)
			} else {
				fmt.Fprintf(&html, "<li>%s [%s]%s</li>", matrix.FormatCode(t.ID), matrix.EscapeHTML(t.Status), htmlPR)
			}
		}
		html.WriteString("</ul>")
	}

	fmt.Fprintf(&plain, "System: %s\n", st.ActivitySummary)
	fmt.Fprintf(&html, "System: %s<br>", matrix.EscapeHTML(st.ActivitySummary))
	if st.ShutdownPending {
		fmt.Fprintf(&plain, "Power: shutdown in %ds (!shutdown cancel to abort)\n", st.ShutdownRemainingSec)
		fmt.Fprintf(&html, "Power: <b>shutdown in %ds</b> (send %s to abort)", st.ShutdownRemainingSec, matrix.FormatCode("!shutdown cancel"))
	} else if st.ShutdownWhenIdle {
		plain.WriteString("Power: auto-shutdown armed when idle\n")
		html.WriteString("Power: <b>auto-shutdown armed when idle</b>")
	}
	return strings.TrimSpace(plain.String()), html.String()
}

func formatTaskDetailMessage(det *ipc.TaskDetailResponse) (string, string) {
	t := det.Task
	tag := taskTag(t)
	var plain, html strings.Builder
	fmt.Fprintf(&plain, "Task %s (%s)\nRepo: %s #%d — %s\nAgent: %s\nBranch: %s -> %s\n",
		tag, t.Status, t.Repo, t.IssueNumber, t.IssueTitle, t.Agent, t.Branch, t.BaseBranch)
	fmt.Fprintf(&html, "<b>Task %s</b> [%s]<br>Repo: %s #%d — %s<br>Agent: %s<br>Branch: %s → %s<br>",
		matrix.EscapeHTML(tag), matrix.EscapeHTML(t.Status), matrix.EscapeHTML(t.Repo), t.IssueNumber,
		matrix.EscapeHTML(t.IssueTitle), matrix.FormatCode(t.Agent), matrix.FormatCode(t.Branch), matrix.FormatCode(t.BaseBranch))
	if t.SessionID != "" {
		fmt.Fprintf(&plain, "Session: %s\n", t.SessionID)
		fmt.Fprintf(&html, "Session: %s<br>", matrix.FormatCode(t.SessionID))
	}
	if t.AutoShutdown {
		plain.WriteString("Auto-shutdown: armed\n")
		html.WriteString("Auto-shutdown: <b>armed</b><br>")
	}
	if t.PRURL != "" {
		fmt.Fprintf(&plain, "PR: %s\n", t.PRURL)
		fmt.Fprintf(&html, "PR: %s<br>", matrix.FormatLink(t.PRURL, fmt.Sprintf("#%d", t.PRNumber)))
	}
	if t.DiffStat != "" {
		fmt.Fprintf(&plain, "Diff: %s\n", t.DiffStat)
		fmt.Fprintf(&html, "Diff: %s<br>", matrix.FormatCode(t.DiffStat))
	}
	if t.LastError != "" {
		fmt.Fprintf(&plain, "Error: %s\n", t.LastError)
		fmt.Fprintf(&html, "Error: %s<br>", matrix.EscapeHTML(t.LastError))
	}
	return strings.TrimSpace(plain.String()), html.String()
}

func splitOwnerRepo(full string) (string, string, bool) {
	parts := strings.Split(strings.Trim(strings.TrimSpace(full), "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}

func isAllowedUser(username string, allowed []string) bool {
	for _, a := range allowed {
		if strings.EqualFold(strings.TrimSpace(a), strings.TrimSpace(username)) {
			return true
		}
	}
	return false
}

func sanitizeFileName(name string) string {
	base := filepath.Base(strings.TrimSpace(name))
	if base == "." || base == "/" || base == ".." {
		return ""
	}
	return strings.Map(func(r rune) rune {
		if r == '/' || r == '\\' || r == 0 {
			return '_'
		}
		return r
	}, base)
}

func exitCodeOf(res *runner.RunResult) int {
	if res == nil {
		return 1
	}
	return res.ExitCode
}

func truncateString(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

func readLastLines(path string, n int) ([]string, error) {
	if path == "" || n <= 0 {
		return nil, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	const maxLineBytes = 8 << 10
	br := bufio.NewReader(f)
	ring := make([]string, min(n, matrix.MaxLogLines))
	count, next := 0, 0
	var line []byte
	for {
		fragment, readErr := br.ReadSlice('\n')
		line = append(line, fragment[:min(len(fragment), maxLineBytes-len(line))]...)
		if errors.Is(readErr, bufio.ErrBufferFull) {
			continue
		}
		if len(line) > 0 {
			ring[next] = strings.TrimRight(string(line), "\r\n")
			next = (next + 1) % len(ring)
			count = min(count+1, len(ring))
			line = line[:0]
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	if count < len(ring) {
		return ring[:count], nil
	}
	return append(ring[next:len(ring):len(ring)], ring[:next]...), nil
}
