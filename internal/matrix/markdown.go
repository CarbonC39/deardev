package matrix

import (
	"html"
	"strings"
	"unicode"
)

const (
	// Bound per-link URL scans and emphasis lookahead so pathological input stays fast.
	maxMarkdownURLScanBytes = 2048
	maxEmphasisScanBytes    = 4096
)

// RenderMarkdownHTML converts a focused subset of Markdown into XSS-safe HTML
// suitable for Matrix org.matrix.custom.html message bodies.
//
// Supported syntax:
//   - Fenced code blocks (```lang ... ```, respecting opening backtick count)
//   - Inline code (`...`)
//   - Bold (**...**) and italic (*...*)
//   - Links ([label](https://...)) — only http:// and https:// schemes, no nested <a>
//   - Headings (# through ###### -> <h4>/<h5>/<h6>)
//   - Unordered (-, *, +) and ordered (1.) lists
//   - Blockquotes (> ...)
//   - Paragraphs separated by blank lines; single newlines become <br>
//
// Input is bounded to maxPlainBodyBytes before parsing, and all raw text nodes
// and attributes are HTML-escaped so arbitrary HTML tags or javascript: URLs
// can never pass through unescaped.
func RenderMarkdownHTML(md string) string {
	// Bound input before allocating normalized copies or running parsers.
	md = truncateUTF8(md, maxPlainBodyBytes, "\n... (truncated)")
	md = strings.ReplaceAll(md, "\r\n", "\n")
	md = strings.ReplaceAll(md, "\r", "\n")
	if strings.TrimSpace(md) == "" {
		return ""
	}

	lines := strings.Split(md, "\n")
	var out []string

	for i := 0; i < len(lines); {
		line := lines[i]
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			i++
			continue
		}

		// Fenced code block (closing fence must have at least as many backticks).
		if fenceLen, lang, ok := parseFenceOpen(line); ok {
			var codeLines []string
			i++
			for i < len(lines) {
				if isFenceClose(lines[i], fenceLen) {
					i++
					break
				}
				codeLines = append(codeLines, lines[i])
				i++
			}
			code := html.EscapeString(strings.Join(codeLines, "\n"))
			if safeLang := sanitizeCodeLang(lang); safeLang != "" {
				out = append(out, `<pre><code class="language-`+safeLang+`">`+code+`</code></pre>`)
			} else {
				out = append(out, `<pre><code>`+code+`</code></pre>`)
			}
			continue
		}

		// Heading (# .. ######).
		if level, text, ok := parseHeading(line); ok {
			tag := headingTag(level)
			out = append(out, "<"+tag+">"+renderInlineMarkdown(text)+"</"+tag+">")
			i++
			continue
		}

		// Blockquote (> ...).
		if _, ok := parseBlockquoteLine(line); ok {
			var quoteLines []string
			for i < len(lines) {
				qt, isQ := parseBlockquoteLine(lines[i])
				if !isQ {
					break
				}
				quoteLines = append(quoteLines, qt)
				i++
			}
			inner := renderQuoteBody(quoteLines)
			out = append(out, "<blockquote>"+inner+"</blockquote>")
			continue
		}

		// Unordered list (- / * / +).
		if _, ok := parseUnorderedItem(line); ok {
			var items []string
			for i < len(lines) {
				item, isItem := parseUnorderedItem(lines[i])
				if !isItem {
					break
				}
				items = append(items, "<li>"+renderInlineMarkdown(item)+"</li>")
				i++
			}
			out = append(out, "<ul>"+strings.Join(items, "")+"</ul>")
			continue
		}

		// Ordered list (1. / 2. ...).
		if _, ok := parseOrderedItem(line); ok {
			var items []string
			for i < len(lines) {
				item, isItem := parseOrderedItem(lines[i])
				if !isItem {
					break
				}
				items = append(items, "<li>"+renderInlineMarkdown(item)+"</li>")
				i++
			}
			out = append(out, "<ol>"+strings.Join(items, "")+"</ol>")
			continue
		}

		// Paragraph: group consecutive lines until a blank line or another block opener.
		var paraLines []string
		for i < len(lines) {
			cur := lines[i]
			if strings.TrimSpace(cur) == "" {
				break
			}
			if len(paraLines) > 0 && isBlockStart(cur) {
				break
			}
			paraLines = append(paraLines, renderInlineMarkdown(cur))
			i++
		}
		out = append(out, "<p>"+strings.Join(paraLines, "<br>")+"</p>")
	}

	return strings.Join(out, "")
}

func renderQuoteBody(lines []string) string {
	var parts []string
	var cur []string
	flush := func() {
		if len(cur) > 0 {
			parts = append(parts, strings.Join(cur, "<br>"))
			cur = nil
		}
	}
	for _, l := range lines {
		if strings.TrimSpace(l) == "" {
			flush()
			continue
		}
		cur = append(cur, renderInlineMarkdown(l))
	}
	flush()
	if len(parts) == 1 {
		return parts[0]
	}
	var b strings.Builder
	for _, p := range parts {
		b.WriteString("<p>")
		b.WriteString(p)
		b.WriteString("</p>")
	}
	return b.String()
}

func isBlockStart(line string) bool {
	if _, _, ok := parseFenceOpen(line); ok {
		return true
	}
	if _, _, ok := parseHeading(line); ok {
		return true
	}
	if _, ok := parseBlockquoteLine(line); ok {
		return true
	}
	if _, ok := parseUnorderedItem(line); ok {
		return true
	}
	if _, ok := parseOrderedItem(line); ok {
		return true
	}
	return false
}

func parseFenceOpen(line string) (fenceLen int, lang string, ok bool) {
	trimmed := strings.TrimLeft(line, " \t")
	n := 0
	for n < len(trimmed) && trimmed[n] == '`' {
		n++
	}
	if n < 3 {
		return 0, "", false
	}
	rest := strings.TrimSpace(trimmed[n:])
	// Inline backtick runs on a single line (e.g. ```foo```) are not a fenced block.
	if strings.Contains(rest, strings.Repeat("`", n)) {
		return 0, "", false
	}
	return n, rest, true
}

func isFenceClose(line string, minFenceLen int) bool {
	trimmed := strings.TrimSpace(line)
	n := 0
	for n < len(trimmed) && trimmed[n] == '`' {
		n++
	}
	if n < minFenceLen {
		return false
	}
	return strings.TrimSpace(trimmed[n:]) == ""
}

func sanitizeCodeLang(lang string) string {
	if lang == "" {
		return ""
	}
	// Take only the first info-string token.
	if idx := strings.IndexFunc(lang, unicode.IsSpace); idx >= 0 {
		lang = lang[:idx]
	}
	var b strings.Builder
	for _, r := range lang {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' || r == '+' {
			b.WriteRune(r)
		} else {
			return ""
		}
	}
	return b.String()
}

func parseHeading(line string) (level int, text string, ok bool) {
	trimmed := strings.TrimLeft(line, " \t")
	n := 0
	for n < len(trimmed) && trimmed[n] == '#' {
		n++
	}
	if n == 0 || n > 6 || n >= len(trimmed) || (trimmed[n] != ' ' && trimmed[n] != '\t') {
		return 0, "", false
	}
	return n, strings.TrimSpace(trimmed[n:]), true
}

func headingTag(level int) string {
	switch level {
	case 1:
		return "h4"
	case 2:
		return "h5"
	default:
		return "h6"
	}
}

func parseBlockquoteLine(line string) (string, bool) {
	trimmed := strings.TrimLeft(line, " \t")
	if !strings.HasPrefix(trimmed, ">") {
		return "", false
	}
	rest := trimmed[1:]
	if strings.HasPrefix(rest, " ") {
		rest = rest[1:]
	}
	return rest, true
}

func parseUnorderedItem(line string) (string, bool) {
	trimmed := strings.TrimLeft(line, " \t")
	if len(trimmed) < 2 {
		return "", false
	}
	if (trimmed[0] == '-' || trimmed[0] == '*' || trimmed[0] == '+') && (trimmed[1] == ' ' || trimmed[1] == '\t') {
		return strings.TrimSpace(trimmed[2:]), true
	}
	return "", false
}

func parseOrderedItem(line string) (string, bool) {
	trimmed := strings.TrimLeft(line, " \t")
	i := 0
	for i < len(trimmed) && trimmed[i] >= '0' && trimmed[i] <= '9' {
		i++
	}
	if i == 0 || i+1 >= len(trimmed) || trimmed[i] != '.' || (trimmed[i+1] != ' ' && trimmed[i+1] != '\t') {
		return "", false
	}
	return strings.TrimSpace(trimmed[i+2:]), true
}

func renderInlineMarkdown(s string) string {
	return renderInlineMarkdownMode(s, false)
}

// renderInlineMarkdownMode renders inline code, links, bold, and italic while
// HTML-escaping every raw text span and URL. When inLink is true, nested links
// are suppressed so invalid nested <a> elements are never emitted.
func renderInlineMarkdownMode(s string, inLink bool) string {
	var bracketPairs map[int]int
	if !inLink && strings.Contains(s, "](") {
		bracketPairs = buildBracketPairs(s)
	}
	lastBold := strings.LastIndex(s, "**")
	lastStar := strings.LastIndexByte(s, '*')

	var b strings.Builder
	for i := 0; i < len(s); {
		ch := s[i]

		// Inline code: `...`
		if ch == '`' {
			end := i + 1
			for end < len(s) && s[end] == '`' {
				end++
			}
			delim := s[i:end]
			if closeIdx := strings.Index(s[end:], delim); closeIdx >= 0 {
				code := s[end : end+closeIdx]
				b.WriteString("<code>")
				b.WriteString(html.EscapeString(code))
				b.WriteString("</code>")
				i = end + closeIdx + len(delim)
				continue
			}
			b.WriteString(html.EscapeString(delim))
			i = end
			continue
		}

		// Link: [label](url) — O(1) lookup via precomputed bracketPairs.
		if !inLink && ch == '[' && bracketPairs != nil {
			if closeBracket, ok := bracketPairs[i]; ok {
				if label, href, end, ok := parseMarkdownLinkTarget(s, i, closeBracket); ok {
					trimmed := strings.TrimSpace(href)
					lower := strings.ToLower(trimmed)
					if strings.HasPrefix(lower, "https://") || strings.HasPrefix(lower, "http://") {
						b.WriteString(`<a href="`)
						b.WriteString(html.EscapeString(trimmed))
						b.WriteString(`">`)
						b.WriteString(renderInlineMarkdownMode(label, true))
						b.WriteString(`</a>`)
					} else {
						b.WriteString(html.EscapeString(label))
					}
					i = end
					continue
				}
			}
		}

		// Bold: **...**
		if ch == '*' && i+1 < len(s) && s[i+1] == '*' && i+2 < lastBold {
			if inner, end, ok := findClosingEmphasis(s, i+2, "**", lastBold); ok {
				b.WriteString("<strong>")
				b.WriteString(renderInlineMarkdownMode(inner, inLink))
				b.WriteString("</strong>")
				i = end
				continue
			}
		}

		// Italic: *...*
		if ch == '*' && i+1 <= lastStar {
			if inner, end, ok := findClosingEmphasis(s, i+1, "*", lastStar); ok {
				b.WriteString("<em>")
				b.WriteString(renderInlineMarkdownMode(inner, inLink))
				b.WriteString("</em>")
				i = end
				continue
			}
		}

		b.WriteString(html.EscapeString(s[i : i+1]))
		i++
	}
	return b.String()
}

// buildBracketPairs matches '[' and ']' in a single O(N) pass while skipping
// inline code spans so brackets inside backticks never break link labels.
func buildBracketPairs(s string) map[int]int {
	var stack []int
	var pairs map[int]int
	for i := 0; i < len(s); i++ {
		if s[i] == '`' {
			tickEnd := i + 1
			for tickEnd < len(s) && s[tickEnd] == '`' {
				tickEnd++
			}
			tick := s[i:tickEnd]
			if closeIdx := strings.Index(s[tickEnd:], tick); closeIdx >= 0 {
				i = tickEnd + closeIdx + len(tick) - 1
				continue
			}
			i = tickEnd - 1
			continue
		}
		if s[i] == '[' {
			stack = append(stack, i)
		} else if s[i] == ']' && len(stack) > 0 {
			open := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if pairs == nil {
				pairs = make(map[int]int)
			}
			pairs[open] = i
		}
	}
	return pairs
}

func parseMarkdownLinkTarget(s string, openBracket, closeBracket int) (label, href string, end int, ok bool) {
	if closeBracket+1 >= len(s) || s[closeBracket+1] != '(' {
		return "", "", 0, false
	}

	// Find matching ')' allowing balanced parentheses in URLs, with a bounded scan.
	urlStart := closeBracket + 2
	limit := min(len(s), urlStart+maxMarkdownURLScanBytes)
	parenDepth := 1
	closeParen := -1
	for i := urlStart; i < limit; i++ {
		switch s[i] {
		case '(':
			parenDepth++
		case ')':
			parenDepth--
			if parenDepth == 0 {
				closeParen = i
			}
		}
		if closeParen >= 0 {
			break
		}
	}
	if closeParen < 0 {
		return "", "", 0, false
	}

	label = s[openBracket+1 : closeBracket]
	href = strings.TrimSpace(s[urlStart:closeParen])
	if href == "" {
		return "", "", 0, false
	}
	return label, href, closeParen + 1, true
}

func findClosingEmphasis(s string, start int, delim string, lastPos int) (inner string, end int, ok bool) {
	if start >= len(s) || isSpaceByte(s[start]) {
		return "", 0, false
	}
	dlen := len(delim)
	limit := min(len(s)-dlen, lastPos, start+maxEmphasisScanBytes)
	for j := start; j <= limit; j++ {
		// Skip inline code spans so asterisks inside backticks don't close emphasis.
		if s[j] == '`' {
			tickEnd := j + 1
			for tickEnd < len(s) && s[tickEnd] == '`' {
				tickEnd++
			}
			tick := s[j:tickEnd]
			if closeIdx := strings.Index(s[tickEnd:], tick); closeIdx >= 0 {
				j = tickEnd + closeIdx + len(tick) - 1
				continue
			}
			j = tickEnd - 1
			continue
		}
		if s[j:j+dlen] == delim && j > start && !isSpaceByte(s[j-1]) {
			if dlen == 1 {
				// Avoid matching inside a ** delimiter.
				if j+1 < len(s) && s[j+1] == '*' {
					j++
					continue
				}
			}
			return s[start:j], j + dlen, true
		}
	}
	return "", 0, false
}

func isSpaceByte(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}
