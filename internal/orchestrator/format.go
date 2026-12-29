package orchestrator

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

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

func (o *Orchestrator) primaryMentionUserID() string {
	if o.matrix != nil {
		for _, user := range o.matrix.AllowedUsers() {
			if mention, _ := matrix.FormatMention(user); mention != "" {
				return user
			}
		}
	}
	return ""
}

func (o *Orchestrator) primaryMentionUsers() []string {
	if user := o.primaryMentionUserID(); user != "" {
		return []string{user}
	}
	return nil
}

func (o *Orchestrator) prominentCard(icon, title string, t *store.Task, body string) (string, string) {
	heading := title + " · " + taskTag(t)
	plain, html := icon+" "+heading, icon+" "+matrix.FormatBold(heading)
	if mention, pill := matrix.FormatMention(o.primaryMentionUserID()); mention != "" {
		plain += " " + mention
		html += " " + pill
	}
	if body != "" {
		plain += "\n\n" + body
		html += matrix.RenderMarkdownHTML(body)
	}
	switch icon {
	case "❓":
		const hint = "💬 Reply directly in this thread to continue"
		plain += "\n\n" + hint
		html += "<p><em>" + matrix.EscapeHTML(hint) + "</em></p>"
	case "❌":
		const hint = "Send !logs to inspect logs, or reply directly in this thread to retry"
		plain += "\n" + hint
		html += "<br><em>Send " + matrix.FormatCode("!logs") + " to inspect logs, or reply directly in this thread to retry</em>"
	}
	return plain, html
}

func (o *Orchestrator) completionCard(t *store.Task, summary string) (string, string) {
	plain, html := o.prominentCard("✅", "Task complete", t, summary)
	if t.DiffStat != "" {
		plain += "\n\nDiff:\n" + t.DiffStat
		html += "<p><strong>Diff</strong></p>" + matrix.FormatPre(t.DiffStat)
	}
	switch {
	case t.PRURL != "":
		label := fmt.Sprintf("PR #%d", t.PRNumber)
		plain += "\n🔗 " + label + ": " + t.PRURL
		html += "<p>🔗 " + matrix.FormatLink(t.PRURL, label) + "</p>"
	case t.IssueURL != "":
		label := fmt.Sprintf("Issue #%d", t.IssueNumber)
		plain += "\n🔗 " + label + ": " + t.IssueURL
		html += "<p>🔗 " + matrix.FormatLink(t.IssueURL, label) + "</p>"
	case t.Branch != "":
		plain += "\nBranch: " + t.Branch
		html += "<p>Branch: " + matrix.FormatCode(t.Branch) + "</p>"
	}
	return plain, html
}

func statusBadge(status string) string {
	switch status {
	case store.StatusQueued:
		return "⏳"
	case store.StatusRunning:
		return "🏃"
	case store.StatusWaiting:
		return "❓"
	case store.StatusIdle:
		return "✅"
	case store.StatusFailed:
		return "❌"
	case store.StatusCleaned:
		return "🧹"
	default:
		return "•"
	}
}

func formatStatusMessage(st *ipc.StatusResponse) (string, string) {
	var plain, html strings.Builder
	plain.WriteString("deardev status\n")
	html.WriteString("<strong>deardev status</strong>")
	for _, group := range []struct {
		name  string
		tasks []*store.Task
	}{
		{"Running", st.ActiveTasks},
		{"Waiting", st.WaitingTasks},
		{"Connections", nil},
		{"Recent", st.RecentTasks},
	} {
		if group.name == "Connections" {
			plain.WriteString("\nConnections:\n")
			html.WriteString("<h5>Connections</h5>")
			if len(st.Connections) == 0 {
				plain.WriteString("  none\n")
				html.WriteString("<p><em>none</em></p>")
			} else {
				html.WriteString("<ul>")
				for _, c := range st.Connections {
					line := fmt.Sprintf("%s [%s] · %d unread", c.Agent, mxDisplayState(c), c.UnreadCount)
					if c.Title != "" {
						line += " — " + c.Title
					}
					fmt.Fprintf(&plain, "  %s %s\n", c.Tag, line)
					fmt.Fprintf(&html, "<li>%s %s</li>", matrix.FormatCode(c.Tag), matrix.EscapeHTML(line))
				}
				html.WriteString("</ul>")
			}
			continue
		}
		fmt.Fprintf(&plain, "\n%s:\n", group.name)
		html.WriteString("<h5>" + matrix.EscapeHTML(group.name) + "</h5>")
		if len(group.tasks) == 0 {
			plain.WriteString("  none\n")
			html.WriteString("<p><em>none</em></p>")
			continue
		}
		html.WriteString("<ul>")
		for _, t := range group.tasks {
			tag := taskTag(t)
			badge := statusBadge(t.Status)
			title := strings.TrimSpace(t.IssueTitle)
			if title != "" {
				title = truncateString(title, 60)
				fmt.Fprintf(&plain, "  %s %s [%s] %s — %s\n", badge, tag, t.Status, t.Agent, title)
				fmt.Fprintf(&html, "<li>%s %s [%s] %s &mdash; %s</li>",
					badge, matrix.FormatCode(tag), matrix.EscapeHTML(t.Status), matrix.FormatCode(t.Agent), matrix.EscapeHTML(title))
			} else {
				fmt.Fprintf(&plain, "  %s %s [%s] %s\n", badge, tag, t.Status, t.Agent)
				fmt.Fprintf(&html, "<li>%s %s [%s] %s</li>",
					badge, matrix.FormatCode(tag), matrix.EscapeHTML(t.Status), matrix.FormatCode(t.Agent))
			}
		}
		html.WriteString("</ul>")
	}
	fmt.Fprintf(&plain, "\nSystem: %s", st.ActivitySummary)
	fmt.Fprintf(&html, "<p><strong>System:</strong> %s", matrix.EscapeHTML(st.ActivitySummary))
	if st.ShutdownPending {
		fmt.Fprintf(&plain, "\nPower: shutting down in %ds (!shutdown cancel to abort)", st.ShutdownRemainingSec)
		fmt.Fprintf(&html, "<br><strong>Power:</strong> shutting down in %ds (%s to abort)", st.ShutdownRemainingSec, matrix.FormatCode("!shutdown cancel"))
	} else if st.ShutdownWhenIdle {
		plain.WriteString("\nPower: armed to shut down when idle (!shutdown cancel to abort)")
		fmt.Fprintf(&html, "<br><strong>Power:</strong> armed to shut down when idle (%s to abort)", matrix.FormatCode("!shutdown cancel"))
	}
	html.WriteString("</p>")
	return plain.String(), html.String()
}

func mxDisplayState(c *ipc.MXConnectionSummary) string {
	if c.StaleProcess {
		return c.State + ", process exited or changed"
	}
	return c.State
}

func formatMXConnectionDetail(c *ipc.MXConnectionSummary) (string, string) {
	yesNo := func(value bool) string {
		if value {
			return "yes"
		}
		return "no"
	}
	watcher := "detached"
	if c.WatcherAttached {
		watcher = "attached"
	}
	title := "Connection " + c.Tag
	if c.Title != "" {
		title += " — " + c.Title
	}
	rows := [][2]string{
		{"Agent", c.Agent}, {"Mode", c.Mode}, {"State", mxDisplayState(c)},
		{"Watcher", watcher}, {"Unread", fmt.Sprint(c.UnreadCount)}, {"Waiting for an answer", yesNo(c.WaitingAsk)},
		{"Auto-shutdown", yesNo(c.AutoShutdown)}, {"Expires", c.ExpiresAt.UTC().Format("2006-01-02 15:04 UTC")},
	}
	var plain, html strings.Builder
	plain.WriteString(title)
	html.WriteString(matrix.FormatBold(title) + "<ul>")
	for _, row := range rows {
		value := row[1]
		if row[0] == "State" && c.StateDetail != "" {
			value += " — " + c.StateDetail
		}
		fmt.Fprintf(&plain, "\n%s: %s", row[0], value)
		fmt.Fprintf(&html, "<li>%s: %s</li>", row[0], matrix.EscapeHTML(value))
	}
	html.WriteString("</ul>")
	return plain.String(), html.String()
}

func formatTaskDetailMessage(det *ipc.TaskDetailResponse) (string, string) {
	t := det.Task
	tag := taskTag(t)
	badge := statusBadge(t.Status)
	var plain, html strings.Builder

	fmt.Fprintf(&plain, "%s Task %s [%s]\n", badge, tag, t.Status)
	fmt.Fprintf(&html, "%s <strong>Task %s</strong> [%s]<br>", badge, matrix.EscapeHTML(tag), matrix.EscapeHTML(t.Status))

	if t.IssueNumber > 0 {
		fmt.Fprintf(&plain, "Repo: %s #%d — %s\n", t.Repo, t.IssueNumber, t.IssueTitle)
		fmt.Fprintf(&html, "Repo: %s #%d &mdash; %s<br>", matrix.FormatCode(t.Repo), t.IssueNumber, matrix.EscapeHTML(t.IssueTitle))
		if t.IssueURL != "" {
			fmt.Fprintf(&plain, "Issue: %s\n", t.IssueURL)
			fmt.Fprintf(&html, "Issue: %s<br>", matrix.FormatLink(t.IssueURL, fmt.Sprintf("#%d", t.IssueNumber)))
		}
	} else {
		fmt.Fprintf(&plain, "Repo: %s (freeform) — %s\n", t.Repo, t.IssueTitle)
		fmt.Fprintf(&html, "Repo: %s (freeform) &mdash; %s<br>", matrix.FormatCode(t.Repo), matrix.EscapeHTML(t.IssueTitle))
	}

	agentText := t.Agent
	if t.Model != "" {
		agentText += " / " + t.Model
	}
	fmt.Fprintf(&plain, "Agent: %s\nBranch: %s → %s\n", agentText, t.Branch, t.BaseBranch)
	fmt.Fprintf(&html, "Agent: %s<br>Branch: %s → %s<br>", matrix.FormatCode(agentText), matrix.FormatCode(t.Branch), matrix.FormatCode(t.BaseBranch))
	if t.SessionID != "" {
		fmt.Fprintf(&plain, "Session: %s\n", t.SessionID)
		fmt.Fprintf(&html, "Session: %s<br>", matrix.FormatCode(t.SessionID))
	}
	if t.AutoShutdown {
		plain.WriteString("Auto-shutdown: armed\n")
		html.WriteString("Auto-shutdown: <strong>armed</strong><br>")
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
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max] + "…"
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
