package forgejo

import (
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// ParsedTarget represents a parsed Forgejo issue or issue comment reference.
type ParsedTarget struct {
	Repo        string
	IssueNumber int
	CommentID   int64
}

// NoteWithCommentFocus adds guidance when the target points to an issue comment.
func (t ParsedTarget) NoteWithCommentFocus(note string) string {
	if t.CommentID <= 0 {
		return note
	}
	if note != "" {
		note += "\n\n"
	}
	return note + "Focus on comment #" + strconv.FormatInt(t.CommentID, 10)
}

var attachmentURLRegex = regexp.MustCompile(`(?:https?://[^\s\)\]"'<>]+|/[^\s\)\]"'<>]*)?/attachments/[0-9a-zA-Z-]+`)

// StripIgnoredSections removes Markdown ATX sections whose heading title matches
// any name in ignoreSections (case-insensitive, ignoring trailing '#', ':', or '：').
// Fenced code blocks are respected so headings inside code blocks are not treated
// as section boundaries. Excess trailing blank lines are trimmed.
func StripIgnoredSections(markdown string, ignoreSections []string) string {
	if markdown == "" || len(ignoreSections) == 0 {
		return markdown
	}

	ignored := make(map[string]struct{}, len(ignoreSections))
	for _, s := range ignoreSections {
		if norm := normalizeSectionTitle(s); norm != "" {
			ignored[norm] = struct{}{}
		}
	}
	if len(ignored) == 0 {
		return markdown
	}

	normalized := strings.ReplaceAll(markdown, "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
	lines := strings.Split(normalized, "\n")

	var out []string
	inFence := false
	var fenceChar byte
	var fenceCount int
	skipLevel := 0

	for _, line := range lines {
		if ch, count, info, ok := parseFenceLine(line); ok {
			if !inFence {
				if ch != '`' || !strings.ContainsRune(info, '`') {
					inFence = true
					fenceChar = ch
					fenceCount = count
				}
			} else if ch == fenceChar && count >= fenceCount && strings.Trim(info, " \t") == "" {
				inFence = false
				fenceChar = 0
				fenceCount = 0
			}
			if skipLevel == 0 {
				out = append(out, line)
			}
			continue
		}

		if !inFence {
			if level, title, ok := parseATXHeading(line); ok {
				if skipLevel > 0 && level <= skipLevel {
					skipLevel = 0
				}
				if skipLevel == 0 {
					if _, match := ignored[normalizeSectionTitle(title)]; match {
						skipLevel = level
						continue
					}
				}
			}
		}

		if skipLevel > 0 {
			continue
		}
		if len(out) == 0 && strings.TrimSpace(line) == "" {
			// Avoid leaving leading blank lines if top-level sections were stripped.
			continue
		}
		out = append(out, line)
	}

	for len(out) > 0 && strings.TrimSpace(out[len(out)-1]) == "" {
		out = out[:len(out)-1]
	}
	return strings.Join(out, "\n")
}

func parseFenceLine(line string) (ch byte, count int, rest string, ok bool) {
	i := 0
	for i < len(line) && i < 3 && line[i] == ' ' {
		i++
	}
	if i >= len(line) {
		return 0, 0, "", false
	}
	if line[i] != '`' && line[i] != '~' {
		return 0, 0, "", false
	}
	ch = line[i]
	j := i
	for j < len(line) && line[j] == ch {
		j++
	}
	count = j - i
	if count < 3 {
		return 0, 0, "", false
	}
	return ch, count, line[j:], true
}

func parseATXHeading(line string) (level int, title string, ok bool) {
	i := 0
	for i < len(line) && i < 3 && line[i] == ' ' {
		i++
	}
	if i >= len(line) || line[i] != '#' {
		return 0, "", false
	}
	j := i
	for j < len(line) && line[j] == '#' {
		j++
	}
	level = j - i
	if level < 1 || level > 6 {
		return 0, "", false
	}
	if j < len(line) && line[j] != ' ' && line[j] != '\t' {
		return 0, "", false
	}

	text := strings.Trim(line[j:], " \t")
	// Strip optional ATX closing hashes preceded by whitespace (or sole hashes).
	if strings.HasSuffix(text, "#") {
		k := len(text)
		for k > 0 && text[k-1] == '#' {
			k--
		}
		if k == 0 || text[k-1] == ' ' || text[k-1] == '\t' {
			text = strings.Trim(text[:k], " \t")
		}
	}
	return level, text, true
}

func normalizeSectionTitle(s string) string {
	s = strings.TrimSpace(s)
	for {
		trimmed := strings.TrimRight(s, " \t#:：")
		if trimmed == s {
			break
		}
		s = trimmed
	}
	return strings.ToLower(s)
}

// ParseIssueTarget parses a Forgejo issue/comment URL or shorthand target:
//   - https://forge.example.com/owner/repo/issues/42
//   - https://forge.example.com/owner/repo/issues/42#issuecomment-8812
//   - owner/repo#42
//   - repo#42
//   - repo#42#c8812
//   - repo#42#issuecomment-8812
func ParseIssueTarget(input string) (ParsedTarget, error) {
	s := strings.TrimSpace(input)
	if s == "" {
		return ParsedTarget{}, fmt.Errorf("parse issue target: empty input")
	}

	if strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") {
		return parseIssueURL(s)
	}
	return parseIssueShorthand(s)
}

func parseIssueURL(rawURL string) (ParsedTarget, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ParsedTarget{}, fmt.Errorf("parse issue URL %q: %w", rawURL, err)
	}
	if u.Host == "" {
		return ParsedTarget{}, fmt.Errorf("parse issue URL %q: missing host", rawURL)
	}

	trimmedPath := strings.Trim(u.Path, "/")
	parts := strings.Split(trimmedPath, "/")
	issuesIdx := -1
	for i := len(parts) - 2; i >= 2; i-- {
		if parts[i] == "issues" {
			issuesIdx = i
			break
		}
	}
	if issuesIdx < 2 || issuesIdx+1 >= len(parts) || issuesIdx+2 != len(parts) {
		return ParsedTarget{}, fmt.Errorf("parse issue URL %q: expected /<owner>/<repo>/issues/<number>", rawURL)
	}

	owner := parts[issuesIdx-2]
	repo := parts[issuesIdx-1]
	if owner == "" || repo == "" {
		return ParsedTarget{}, fmt.Errorf("parse issue URL %q: invalid owner/repo", rawURL)
	}

	num, err := strconv.Atoi(parts[issuesIdx+1])
	if err != nil || num <= 0 {
		return ParsedTarget{}, fmt.Errorf("parse issue URL %q: invalid issue number %q", rawURL, parts[issuesIdx+1])
	}

	var commentID int64
	if u.Fragment != "" {
		commentID, err = parseCommentFragment(u.Fragment)
		if err != nil {
			return ParsedTarget{}, fmt.Errorf("parse issue URL %q: %w", rawURL, err)
		}
	}

	return ParsedTarget{
		Repo:        owner + "/" + repo,
		IssueNumber: num,
		CommentID:   commentID,
	}, nil
}

func parseIssueShorthand(s string) (ParsedTarget, error) {
	parts := strings.Split(s, "#")
	if len(parts) < 2 || len(parts) > 3 {
		return ParsedTarget{}, fmt.Errorf("parse issue target %q: expected [owner/]repo#number[#cID]", s)
	}

	repo := strings.TrimSpace(parts[0])
	if repo == "" {
		return ParsedTarget{}, fmt.Errorf("parse issue target %q: missing repository", s)
	}
	if strings.Contains(repo, "/") {
		slashParts := strings.Split(repo, "/")
		if len(slashParts) != 2 || slashParts[0] == "" || slashParts[1] == "" {
			return ParsedTarget{}, fmt.Errorf("parse issue target %q: invalid repository %q", s, repo)
		}
	}

	numStr := strings.TrimSpace(parts[1])
	num, err := strconv.Atoi(numStr)
	if err != nil || num <= 0 {
		return ParsedTarget{}, fmt.Errorf("parse issue target %q: invalid issue number %q", s, numStr)
	}

	var commentID int64
	if len(parts) == 3 {
		commentID, err = parseCommentFragment(parts[2])
		if err != nil {
			return ParsedTarget{}, fmt.Errorf("parse issue target %q: %w", s, err)
		}
	}

	return ParsedTarget{
		Repo:        repo,
		IssueNumber: num,
		CommentID:   commentID,
	}, nil
}

func parseCommentFragment(frag string) (int64, error) {
	frag = strings.TrimSpace(frag)
	var idStr string
	switch {
	case strings.HasPrefix(frag, "issuecomment-"):
		idStr = strings.TrimPrefix(frag, "issuecomment-")
	case strings.HasPrefix(frag, "c"):
		idStr = strings.TrimPrefix(frag, "c")
	default:
		return 0, fmt.Errorf("unsupported comment fragment %q", frag)
	}
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil || id <= 0 {
		return 0, fmt.Errorf("invalid comment ID in fragment %q", frag)
	}
	return id, nil
}

// ExtractAttachmentURLs extracts unique inline Forgejo /attachments/<uuid> URLs from markdown.
// Relative /attachments/<uuid> paths are resolved against forgejoBaseURL when provided,
// and absolute URLs from a different origin are excluded.
func ExtractAttachmentURLs(markdown, forgejoBaseURL string) []string {
	if markdown == "" {
		return nil
	}

	trimmedBase := strings.TrimRight(strings.TrimSpace(forgejoBaseURL), "/")
	var baseParsed *url.URL
	if trimmedBase != "" {
		if parsed, err := url.Parse(trimmedBase); err == nil && parsed.Host != "" {
			baseParsed = parsed
		}
	}

	matches := attachmentURLRegex.FindAllString(markdown, -1)
	if len(matches) == 0 {
		return nil
	}

	seen := make(map[string]struct{}, len(matches))
	var urls []string
	for _, m := range matches {
		parsed, err := url.Parse(m)
		if err != nil {
			continue
		}

		resolved := m
		if parsed.Scheme != "" || parsed.Host != "" {
			if baseParsed != nil && !sameOrigin(parsed, baseParsed) {
				continue
			}
			resolved = parsed.String()
		} else if baseParsed != nil && baseParsed.Scheme != "" {
			basePath := strings.TrimRight(baseParsed.Path, "/")
			if basePath != "" && !strings.HasPrefix(m, basePath+"/") {
				resolved = trimmedBase + m
			} else {
				resolved = baseParsed.Scheme + "://" + baseParsed.Host + m
			}
		}

		if _, exists := seen[resolved]; exists {
			continue
		}
		seen[resolved] = struct{}{}
		urls = append(urls, resolved)
	}
	return urls
}
