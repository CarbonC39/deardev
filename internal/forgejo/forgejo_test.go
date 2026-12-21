package forgejo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/childenv"
)

func TestUserUnmarshalJSON(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "username field", raw: `{"username":"alice"}`, want: "alice"},
		{name: "login field", raw: `{"login":"bob"}`, want: "bob"},
		{name: "both prefers username", raw: `{"username":"alice","login":"bob"}`, want: "alice"},
		{name: "null", raw: `null`, want: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var u User
			if err := json.Unmarshal([]byte(tc.raw), &u); err != nil {
				t.Fatalf("unmarshal failed: %v", err)
			}
			if u.Username != tc.want {
				t.Fatalf("got %q, want %q", u.Username, tc.want)
			}
		})
	}
}

func TestPRReviewCommentLineFallback(t *testing.T) {
	tests := []struct {
		name     string
		raw      string
		wantLine int
	}{
		{name: "line present", raw: `{"id":1,"line":42,"new_position":10,"position":5}`, wantLine: 42},
		{name: "new_position fallback", raw: `{"id":2,"line":0,"new_position":18,"position":5}`, wantLine: 18},
		{name: "position fallback", raw: `{"id":3,"position":9}`, wantLine: 9},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var c PRReviewComment
			if err := json.Unmarshal([]byte(tc.raw), &c); err != nil {
				t.Fatalf("unmarshal failed: %v", err)
			}
			if c.Line != tc.wantLine {
				t.Fatalf("got line %d, want %d", c.Line, tc.wantLine)
			}
		})
	}
}

func TestClientPing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/user" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "token secret-tok" {
			t.Fatalf("unexpected auth header: %q", got)
		}
		_, _ = w.Write([]byte(`{"login":"botuser"}`))
	}))
	defer srv.Close()

	// Trailing slash should be trimmed cleanly.
	client := NewClient(srv.URL+"/", "secret-tok")
	username, err := client.Ping(context.Background())
	if err != nil {
		t.Fatalf("Ping error: %v", err)
	}
	if username != "botuser" {
		t.Fatalf("got username %q, want %q", username, "botuser")
	}
}

func TestClientAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"message":"unauthorized"}`))
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "bad-tok")
	_, err := client.Ping(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("got status %d, want %d", apiErr.StatusCode, http.StatusUnauthorized)
	}
}

func TestClientIssuesAndLabels(t *testing.T) {
	now := time.Date(2026, 12, 8, 1, 0, 0, 0, time.UTC)
	var deletedPath string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/org/repo/issues":
			q := r.URL.Query()
			if q.Get("state") != "open" || q.Get("type") != "issues" || q.Get("labels") != "agent:ready" || q.Get("limit") != "50" {
				t.Fatalf("unexpected query params: %v", q)
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"id":         101,
					"number":     7,
					"title":      "Real issue",
					"body":       "Fix bug",
					"state":      "open",
					"html_url":   "https://forge.example.com/org/repo/issues/7",
					"user":       map[string]any{"login": "alice"},
					"labels":     []map[string]any{{"id": 10, "name": "agent:ready"}},
					"updated_at": now,
				},
				{
					"id":           102,
					"number":       8,
					"title":        "PR disguised as issue",
					"state":        "open",
					"user":         map[string]any{"username": "bob"},
					"pull_request": map[string]any{"merged": false},
					"updated_at":   now,
				},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/org/repo/issues/7":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":       101,
				"number":   7,
				"title":    "Real issue",
				"labels":   []map[string]any{{"id": 10, "name": "agent:ready"}},
				"user":     map[string]any{"username": "alice"},
				"html_url": "https://forge.example.com/org/repo/issues/7",
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/org/repo/issues/9":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     109,
				"number": 9,
				"title":  "Issue without label cached",
				"labels": []map[string]any{},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/org/repo/labels":
			_ = json.NewEncoder(w).Encode([]Label{
				{ID: 10, Name: "agent:ready"},
				{ID: 22, Name: "bug"},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/orgs/org/labels":
			_ = json.NewEncoder(w).Encode([]Label{})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/repos/org/repo/issues":
			var body struct {
				Title  string  `json:"title"`
				Body   string  `json:"body"`
				Labels []int64 `json:"labels"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatalf("decode create issue body: %v", err)
			}
			if body.Title != "New Task" || !reflect.DeepEqual(body.Labels, []int64{22, 10}) {
				t.Fatalf("unexpected create payload: %+v", body)
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     200,
				"number": 15,
				"title":  body.Title,
				"body":   body.Body,
			})

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v1/repos/org/repo/issues/"):
			deletedPath = r.URL.Path
			w.WriteHeader(http.StatusNoContent)

		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.String())
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "tok")
	ctx := context.Background()

	issues, err := client.ListOpenIssuesByLabel(ctx, "org", "repo", "agent:ready")
	if err != nil {
		t.Fatalf("ListOpenIssuesByLabel: %v", err)
	}
	if len(issues) != 2 {
		t.Fatalf("got %d issues, want 2", len(issues))
	}
	if issues[0].User.Username != "alice" || issues[0].PullRequest != nil {
		t.Fatalf("unexpected issue[0]: %+v", issues[0])
	}
	if issues[1].User.Username != "bob" || issues[1].PullRequest == nil {
		t.Fatalf("unexpected issue[1]: %+v", issues[1])
	}

	got, err := client.GetIssue(ctx, "org", "repo", 7)
	if err != nil {
		t.Fatalf("GetIssue: %v", err)
	}
	if got.Number != 7 || got.Title != "Real issue" {
		t.Fatalf("unexpected GetIssue result: %+v", got)
	}

	created, err := client.CreateIssue(ctx, "org", "repo", "New Task", "Details", []string{"bug", "AGENT:READY"})
	if err != nil {
		t.Fatalf("CreateIssue: %v", err)
	}
	if created.Number != 15 {
		t.Fatalf("got created number %d, want 15", created.Number)
	}

	if _, err := client.CreateIssue(ctx, "org", "repo", "Fail", "Details", []string{"nonexistent"}); err == nil {
		t.Fatal("expected error for missing label")
	}

	if err := client.RemoveIssueLabelByName(ctx, "org", "repo", 7, "agent:ready"); err != nil {
		t.Fatalf("RemoveIssueLabelByName (on issue): %v", err)
	}
	if deletedPath != "/api/v1/repos/org/repo/issues/7/labels/10" {
		t.Fatalf("unexpected delete path: %s", deletedPath)
	}

	// Fallback to repo labels when issue.Labels does not include it.
	if err := client.RemoveIssueLabelByName(ctx, "org", "repo", 9, "bug"); err != nil {
		t.Fatalf("RemoveIssueLabelByName (repo fallback): %v", err)
	}
	if deletedPath != "/api/v1/repos/org/repo/issues/9/labels/22" {
		t.Fatalf("unexpected delete path: %s", deletedPath)
	}
}

func TestClientCommentsAttachmentsReactionsAndDownload(t *testing.T) {
	var externalAuth string
	extSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		externalAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte("external-bytes"))
	}))
	defer extSrv.Close()

	var sameHostAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/org/repo/issues/42/assets":
			_ = json.NewEncoder(w).Encode([]Attachment{
				{ID: 1, UUID: "uuid-1", Name: "spec.txt", DownloadURL: "https://forge.example.com/attachments/uuid-1"},
			})
		case "/api/v1/repos/org/repo/issues/42/comments":
			_ = json.NewEncoder(w).Encode([]Comment{
				{ID: 88, Body: "Please check", User: User{Username: "carol"}},
			})
		case "/api/v1/repos/org/repo/issues/comments/88":
			_ = json.NewEncoder(w).Encode(Comment{
				ID:   88,
				Body: "Single comment",
				User: User{Username: "carol"},
				Assets: []Attachment{
					{ID: 2, UUID: "uuid-2", Name: "log.txt", DownloadURL: "/attachments/uuid-2"},
				},
			})
		case "/api/v1/repos/org/repo/issues/comments/88/assets":
			_ = json.NewEncoder(w).Encode([]Attachment{
				{ID: 2, UUID: "uuid-2", Name: "log.txt", DownloadURL: "/attachments/uuid-2"},
			})
		case "/api/v1/repos/org/repo/issues/comments/88/reactions":
			_ = json.NewEncoder(w).Encode([]Reaction{
				{User: User{Username: "Alice"}, Content: "rocket"},
				{User: User{Username: "Mallory"}, Content: "+1"},
			})
		case "/attachments/uuid-2":
			sameHostAuth = r.Header.Get("Authorization")
			_, _ = w.Write([]byte("hello attachment"))
		case "/attachments/missing":
			w.WriteHeader(http.StatusNotFound)
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "my-secret")
	ctx := context.Background()

	issueAssets, err := client.ListIssueAttachments(ctx, "org", "repo", 42)
	if err != nil || len(issueAssets) != 1 || issueAssets[0].UUID != "uuid-1" {
		t.Fatalf("ListIssueAttachments: len=%d err=%v", len(issueAssets), err)
	}

	comments, err := client.ListIssueComments(ctx, "org", "repo", 42)
	if err != nil || len(comments) != 1 || comments[0].ID != 88 {
		t.Fatalf("ListIssueComments: %+v err=%v", comments, err)
	}

	comment, err := client.GetIssueComment(ctx, "org", "repo", 88)
	if err != nil || comment.ID != 88 || len(comment.Assets) != 1 {
		t.Fatalf("GetIssueComment: %+v err=%v", comment, err)
	}

	commentAssets, err := client.ListCommentAttachments(ctx, "org", "repo", 88)
	if err != nil || len(commentAssets) != 1 {
		t.Fatalf("ListCommentAttachments: %+v err=%v", commentAssets, err)
	}

	reactions, err := client.ListCommentReactions(ctx, "org", "repo", 88)
	if err != nil || len(reactions) != 2 {
		t.Fatalf("ListCommentReactions: %+v err=%v", reactions, err)
	}

	if !client.HasReactionByAllowedUser(reactions, "ROCKET", []string{"alice", "bob"}) {
		t.Fatal("expected HasReactionByAllowedUser to match Alice case-insensitively")
	}
	if client.HasReactionByAllowedUser(reactions, "rocket", []string{"mallory"}) {
		t.Fatal("expected HasReactionByAllowedUser not to match mallory for rocket")
	}
	if !client.HasReactionByAllowedUser(reactions, "+1", nil) {
		t.Fatal("expected HasReactionByAllowedUser with empty allowedUsers to match any user")
	}
	if client.HasReactionByAllowedUser(reactions, "heart", nil) {
		t.Fatal("expected HasReactionByAllowedUser not to match absent reaction")
	}

	tmpDir := t.TempDir()
	dest := filepath.Join(tmpDir, "nested", "file.txt")
	n, err := client.DownloadAttachment(ctx, "/attachments/uuid-2", dest)
	if err != nil {
		t.Fatalf("DownloadAttachment same-host: %v", err)
	}
	if n != int64(len("hello attachment")) {
		t.Fatalf("got %d bytes, want %d", n, len("hello attachment"))
	}
	if sameHostAuth != "token my-secret" {
		t.Fatalf("expected auth header on same-host download, got %q", sameHostAuth)
	}
	data, err := os.ReadFile(dest)
	if err != nil || string(data) != "hello attachment" {
		t.Fatalf("unexpected downloaded file content: %q err=%v", string(data), err)
	}

	// Cross-host download must NOT leak the Forgejo token.
	extDest := filepath.Join(tmpDir, "ext.txt")
	n, err = client.DownloadAttachment(ctx, extSrv.URL+"/file.txt", extDest)
	if err != nil {
		t.Fatalf("DownloadAttachment cross-host: %v", err)
	}
	if n != int64(len("external-bytes")) || externalAuth != "" {
		t.Fatalf("unexpected cross-host download: n=%d auth=%q", n, externalAuth)
	}

	// 404 should error and not create file.
	missingDest := filepath.Join(tmpDir, "missing.txt")
	if _, err := client.DownloadAttachment(ctx, srv.URL+"/attachments/missing", missingDest); err == nil {
		t.Fatal("expected 404 download to fail")
	}
	if _, err := os.Stat(missingDest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected missingDest not to exist, got err=%v", err)
	}
}

func TestClientPullRequestsAndReviews(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/org/repo/pulls":
			q := r.URL.Query()
			if q.Get("state") != "all" || q.Get("limit") != "50" {
				t.Fatalf("unexpected pulls query: %v", q)
			}
			_ = json.NewEncoder(w).Encode([]PullRequest{
				{ID: 1, Number: 10, State: "closed", Head: PRBranch{Ref: "feat/x", SHA: "111"}},
				{ID: 2, Number: 12, State: "open", Head: PRBranch{Ref: "feat/x", SHA: "222"}, Base: PRBranch{Ref: "main", SHA: "000"}},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/org/repo/pulls/12":
			_ = json.NewEncoder(w).Encode(PullRequest{
				ID:     2,
				Number: 12,
				Title:  "Feature X",
				State:  "open",
				Merged: false,
				Head:   PRBranch{Ref: "feat/x", SHA: "222"},
				Base:   PRBranch{Ref: "main", SHA: "000"},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/repos/org/repo/pulls":
			var body struct {
				Title string `json:"title"`
				Body  string `json:"body"`
				Head  string `json:"head"`
				Base  string `json:"base"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatalf("decode create PR: %v", err)
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(PullRequest{
				ID:     3,
				Number: 13,
				Title:  body.Title,
				Body:   body.Body,
				Head:   PRBranch{Ref: body.Head},
				Base:   PRBranch{Ref: body.Base},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/org/repo/pulls/12/reviews":
			_ = json.NewEncoder(w).Encode([]PRReview{
				{ID: 500, User: User{Username: "reviewer"}, Body: "Needs changes", State: "REQUEST_CHANGES"},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/org/repo/pulls/12/reviews/500/comments":
			_, _ = w.Write([]byte(`[{"id":900,"user":{"login":"reviewer"},"body":"Fix nil check","path":"main.go","new_position":27}]`))

		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.String())
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "tok")
	ctx := context.Background()

	pr, err := client.FindPRByHeadBranch(ctx, "org", "repo", "feat/x")
	if err != nil {
		t.Fatalf("FindPRByHeadBranch: %v", err)
	}
	if pr == nil || pr.Number != 12 {
		t.Fatalf("expected open PR #12, got %+v", pr)
	}

	none, err := client.FindPRByHeadBranch(ctx, "org", "repo", "feat/missing")
	if err != nil {
		t.Fatalf("FindPRByHeadBranch missing: %v", err)
	}
	if none != nil {
		t.Fatalf("expected nil PR, got %+v", none)
	}

	gotPR, err := client.GetPR(ctx, "org", "repo", 12)
	if err != nil || gotPR.Title != "Feature X" {
		t.Fatalf("GetPR: %+v err=%v", gotPR, err)
	}

	createdPR, err := client.CreatePR(ctx, "org", "repo", "New PR", "Desc", "feat/y", "main")
	if err != nil || createdPR.Number != 13 || createdPR.Head.Ref != "feat/y" {
		t.Fatalf("CreatePR: %+v err=%v", createdPR, err)
	}

	reviews, err := client.ListPRReviews(ctx, "org", "repo", 12)
	if err != nil || len(reviews) != 1 || reviews[0].State != "REQUEST_CHANGES" {
		t.Fatalf("ListPRReviews: %+v err=%v", reviews, err)
	}

	revComments, err := client.ListPRReviewComments(ctx, "org", "repo", 12, 500)
	if err != nil || len(revComments) != 1 || revComments[0].Line != 27 || revComments[0].User.Username != "reviewer" {
		t.Fatalf("ListPRReviewComments: %+v err=%v", revComments, err)
	}
}

func TestStripIgnoredSections(t *testing.T) {
	ignore := []string{"Memo", "Notes", "备忘"}

	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "strip middle and trailing ignored sections",
			in:   "## Goal\nImplement feature.\n\n## Memo\nPrivate notes.\n### Sub-memo\nMore private.\n\n## Acceptance\nTests pass.\n\n## Notes:\nIgnore me too.\n\n",
			want: "## Goal\nImplement feature.\n\n## Acceptance\nTests pass.",
		},
		{
			name: "ignore headings inside fenced code blocks",
			in:   "## Goal\n```markdown\n## Memo\nInside code block should stay.\n```\n\n## 备忘：\nSecret\n",
			want: "## Goal\n```markdown\n## Memo\nInside code block should stay.\n```",
		},
		{
			name: "headings inside ignored code block do not terminate skip",
			in:   "## Memo\n~~~markdown\n## Acceptance\nNot a real heading\n~~~\nStill ignored\n\n## Real Section\nKeep this.\n",
			want: "## Real Section\nKeep this.",
		},
		{
			name: "trailing hashes and fullwidth colon and case insensitivity",
			in:   "## memo ###\nHidden\n## NOTES：\nHidden\n## Keep\nVisible\n",
			want: "## Keep\nVisible",
		},
		{
			name: "higher level heading ends ignored subsection",
			in:   "### Notes\nHidden\n## Next\nKept\n",
			want: "## Next\nKept",
		},
		{
			name: "entire document ignored",
			in:   "# Memo\nNothing to see\n",
			want: "",
		},
		{
			name: "crlf normalized",
			in:   "## Task\r\nDo work\r\n\r\n## Memo\r\nDrop\r\n",
			want: "## Task\nDo work",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := StripIgnoredSections(tc.in, ignore)
			if got != tc.want {
				t.Fatalf("got:\n%q\nwant:\n%q", got, tc.want)
			}
		})
	}
}

func TestParseIssueTarget(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    ParsedTarget
		wantErr bool
	}{
		{
			name:  "full issue url",
			input: "https://forge.example.com/owner/repo/issues/42",
			want:  ParsedTarget{Repo: "owner/repo", IssueNumber: 42},
		},
		{
			name:  "full issue url with trailing slash and subpath",
			input: "https://forge.example.com/git/owner/repo/issues/42/",
			want:  ParsedTarget{Repo: "owner/repo", IssueNumber: 42},
		},
		{
			name:  "full comment url",
			input: "https://forge.example.com/owner/repo/issues/42#issuecomment-8812",
			want:  ParsedTarget{Repo: "owner/repo", IssueNumber: 42, CommentID: 8812},
		},
		{
			name:  "owner/repo shorthand",
			input: "owner/repo#42",
			want:  ParsedTarget{Repo: "owner/repo", IssueNumber: 42},
		},
		{
			name:  "short repo shorthand",
			input: "repo#42",
			want:  ParsedTarget{Repo: "repo", IssueNumber: 42},
		},
		{
			name:  "short repo comment #c",
			input: "repo#42#c8812",
			want:  ParsedTarget{Repo: "repo", IssueNumber: 42, CommentID: 8812},
		},
		{
			name:  "short repo comment #issuecomment-",
			input: "repo#42#issuecomment-8812",
			want:  ParsedTarget{Repo: "repo", IssueNumber: 42, CommentID: 8812},
		},
		{
			name:    "empty",
			input:   "   ",
			wantErr: true,
		},
		{
			name:    "pull request url rejected",
			input:   "https://forge.example.com/owner/repo/pulls/42",
			wantErr: true,
		},
		{
			name:    "zero issue number rejected",
			input:   "owner/repo#0",
			wantErr: true,
		},
		{
			name:    "bad comment fragment rejected",
			input:   "https://forge.example.com/owner/repo/issues/42#unknown",
			wantErr: true,
		},
		{
			name:    "too many slashes in shorthand",
			input:   "a/b/c#42",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseIssueTarget(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got %+v", tc.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tc.input, err)
			}
			if got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestExtractAttachmentURLs(t *testing.T) {
	md := `
Look at ![screen](https://forge.example.com/attachments/11111111-2222-3333-4444-555555555555)
and [log](/attachments/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee)
and duplicate ![screen](https://forge.example.com/attachments/11111111-2222-3333-4444-555555555555)
and <img src="/attachments/abc-123" />
and external [other](https://other.example.com/attachments/99999999-8888-7777-6666-555555555555)
`
	got := ExtractAttachmentURLs(md, "https://forge.example.com/")
	want := []string{
		"https://forge.example.com/attachments/11111111-2222-3333-4444-555555555555",
		"https://forge.example.com/attachments/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
		"https://forge.example.com/attachments/abc-123",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestAttachmentOriginAndRedirectCredentials(t *testing.T) {
	got := ExtractAttachmentURLs("https://forge.example:443/attachments/yes http://forge.example/attachments/no https://forge.example:444/attachments/no", "https://FORGE.example")
	if len(got) != 1 || !strings.HasSuffix(got[0], "/yes") {
		t.Fatalf("matching attachments = %v", got)
	}

	outside := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if auth := r.Header.Get("Authorization"); auth != "" {
			t.Errorf("cross-origin attachment received authorization")
		}
		_, _ = w.Write([]byte("attachment"))
	}))
	defer outside.Close()
	trusted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "token secret" {
			t.Error("trusted origin missed authorization")
		}
		http.Redirect(w, r, outside.URL+"/attachment", http.StatusFound)
	}))
	defer trusted.Close()
	c := NewClient(trusted.URL, "secret")
	for i, u := range []string{trusted.URL, outside.URL} {
		if _, err := c.DownloadAttachment(context.Background(), u, filepath.Join(t.TempDir(), string(rune('a'+i)))); err != nil {
			t.Fatal(err)
		}
	}
	tls := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, outside.URL, http.StatusFound)
	}))
	defer tls.Close()
	c = NewClient(tls.URL, "secret")
	c.downloadClient.Transport = tls.Client().Transport
	if _, err := c.DownloadAttachment(context.Background(), tls.URL, filepath.Join(t.TempDir(), "file")); err == nil || !strings.Contains(err.Error(), "redirect to HTTP") {
		t.Fatalf("HTTPS downgrade = %v", err)
	}
}

func TestFindOpenPRSkipsForks(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[
   {"number":1,"head":{"ref":"issue","repo":{"full_name":"fork/repo"}}},
   {"number":2,"head":{"ref":"issue","repo":{"full_name":"OWNER/REPO"}}}
  ]`))
	}))
	defer server.Close()
	pr, err := NewClient(server.URL, "").FindOpenPRByHeadBranch(context.Background(), "owner", "repo", "issue", "")
	if err != nil || pr == nil || pr.Number != 2 {
		t.Fatalf("matching PR = %+v, %v", pr, err)
	}
}

func TestCheckPRCapability(t *testing.T) {
	for _, tc := range []struct {
		name, body, scopes, want string
		status                   int
	}{
		{"ok", `{"has_pull_requests":true,"permissions":{"push":true}}`, "", "", 200},
		{"write scope", `{"has_pull_requests":true,"permissions":{"push":true}}`, "read:user, read:issue write:repository", "", 200},
		{"all scope", `{"has_pull_requests":true,"permissions":{"push":true}}`, "all", "", 200},
		{"legacy scope", `{"has_pull_requests":true,"permissions":{"push":true}}`, "repo", "", 200},
		{"archived", `{"archived":true}`, "", "is archived", 200},
		{"disabled", `{"permissions":{"push":true}}`, "", "pull requests disabled", 200},
		{"no push", `{"has_pull_requests":true,"permissions":{"pull":true}}`, "", "lacks push permission", 200},
		{"read scope", `{"has_pull_requests":true,"permissions":{"push":true}}`, "read:repository", "lack write:repository", 200},
		{"forbidden", "", "", "", 403},
		{"missing", "", "", "", 404},
		{"server failure", "", "", "", 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/api/v1/repos/owner/repo" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("X-OAuth-Scopes", tc.scopes)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			err := NewClient(srv.URL, "").CheckPRCapability(context.Background(), "owner", "repo")
			switch {
			case tc.status != 200:
				var apiErr *APIError
				if !errors.As(err, &apiErr) || apiErr.StatusCode != tc.status {
					t.Fatalf("want API status %d, got %v", tc.status, err)
				}
			case tc.want != "":
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("want %q, got %v", tc.want, err)
				}
			case err != nil:
				t.Fatal(err)
			}
		})
	}
}

func TestDoRaw(t *testing.T) {
	const path = "/api/v1/repos/owner/repo/issues?state=open"
	const payload = `{"title":"Raw JSON"}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != "/forge"+path {
			t.Errorf("request URI = %q", r.URL.RequestURI())
		}
		if r.Header.Get("Authorization") != "token test-token" || r.Header.Get("Accept") != "application/json" {
			t.Errorf("unexpected API headers")
		}
		if r.Method == http.MethodGet {
			w.WriteHeader(http.StatusNotFound)
		} else {
			raw, err := io.ReadAll(r.Body)
			if err != nil || string(raw) != payload || r.Header.Get("Content-Type") != "application/json" {
				t.Errorf("invalid request payload %q: %v", raw, err)
			}
			w.WriteHeader(http.StatusAccepted)
		}
		_, _ = fmt.Fprintf(w, "%s result", r.Method)
	}))
	defer server.Close()
	client := NewClient(server.URL+"/forge/", "test-token")

	for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			body, wantStatus := []byte(payload), http.StatusAccepted
			if method == http.MethodGet {
				body, wantStatus = nil, http.StatusNotFound
			}
			status, got, err := client.DoRaw(context.Background(), method, path, body)
			if err != nil || status != wantStatus || string(got) != method+" result" {
				t.Fatalf("DoRaw = (%d, %q, %v)", status, got, err)
			}
		})
	}
}

func TestDoRawBlocksInvalidRequests(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("blocked request reached server: %s %s", r.Method, r.URL)
	}))
	defer server.Close()
	client := NewClient(server.URL, "")
	for _, tc := range []struct{ method, path string }{
		{http.MethodHead, "/api/v1/user"},
		{http.MethodGet, server.URL + "/api/v1/user"},
		{http.MethodGet, "//forge.example/api/v1/user"},
		{http.MethodGet, "/not-an-api"},
		{http.MethodGet, "/api/v1/user#fragment"},
		{http.MethodGet, "/api/v1/../user"},
		{http.MethodGet, "/api/v1/%2e%2e/user"},
		{http.MethodGet, "/api/v1/%252e%252e/user"},
		{http.MethodGet, "/api/v1/repos%2fowner/repo"},
		{http.MethodGet, "/api/v1/repos\\owner/repo"},
		{http.MethodGet, "/api/v1/repos//owner/repo"},
		{http.MethodDelete, "/api/v1/repos/owner/repo"},
		{http.MethodDelete, "/api/v1/repos/owner/repo/?query=1"},
		{http.MethodDelete, "/api/v1/%72epos/owner/repo"},
		{http.MethodDelete, "/api/v1/user"},
		{http.MethodDelete, "/api/v1/user/keys/2"},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			status, body, err := client.DoRaw(context.Background(), tc.method, tc.path, nil)
			if err == nil || status != 0 || body != nil {
				t.Fatalf("DoRaw = (%d, %q, %v), want validation error", status, body, err)
			}
		})
	}
}

func TestDoRawResponseLimitAndRedirect(t *testing.T) {
	limitBody := strings.Repeat("x", maxRawResponseBytes)
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/limit", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, limitBody)
		if r.URL.Query().Has("over") {
			_, _ = io.WriteString(w, "x")
		}
	})
	mux.HandleFunc("/api/v1/redirect", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/target", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/target", func(w http.ResponseWriter, r *http.Request) {
		t.Error("DoRaw followed the redirect")
	})
	mux.HandleFunc("DELETE /api/v1/{$}", func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	client := NewClient(server.URL, "")

	status, body, err := client.DoRaw(context.Background(), http.MethodGet, "/api/v1/limit", nil)
	if err != nil || status != http.StatusOK || len(body) != maxRawResponseBytes {
		t.Fatalf("exact limit = (%d, %d bytes, %v)", status, len(body), err)
	}
	status, body, err = client.DoRaw(context.Background(), http.MethodGet, "/api/v1/limit?over=1", nil)
	if err == nil || status != http.StatusOK || body != nil {
		t.Fatalf("over limit = (%d, %d bytes, %v)", status, len(body), err)
	}
	status, _, err = client.DoRaw(context.Background(), http.MethodGet, "/api/v1/redirect", nil)
	if err != nil || status != http.StatusTemporaryRedirect {
		t.Fatalf("redirect = (%d, %v)", status, err)
	}
	status, _, err = client.DoRaw(context.Background(), http.MethodDelete, "/api/v1/", nil)
	if err != nil || status != http.StatusNotFound {
		t.Fatalf("API root = (%d, %v)", status, err)
	}
}

func writeFakeFJ(t *testing.T, script string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "fj")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nset -eu\n"+script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin
}

func TestRunFJPolicy(t *testing.T) {
	bin := writeFakeFJ(t, "printf 'executed'")
	for _, tc := range []struct {
		args       []string
		allowMerge bool
		wantError  string
	}{
		{[]string{"auth", "list"}, true, "fj auth is blocked"},
		{[]string{"-H", "forge.example", "--style=minimal", "auth", "list"}, false, "fj auth is blocked"},
		{[]string{"--host=forge.example", "repo", "--host", "forge.example", "delete"}, true, "fj repo delete is blocked"},
		{[]string{"-Hforge.example", "repo", "delete"}, false, "fj repo delete is blocked"},
		{[]string{"-R", "auth", "pr", "merge", "42"}, false, "fj pr merge is disabled"},
		{[]string{"-H", "forge.example", "pr", "-Rorigin", "merge", "42"}, false, "fj pr merge is disabled"},
		{[]string{"pr", "--remote=origin", "merge", "42"}, true, ""},
		{[]string{"-C", "/tmp", "issue", "view", "1"}, false, "working directory overrides are blocked"},
		{[]string{"issue", "--cwd=/tmp", "view", "1"}, false, "working directory overrides are blocked"},
		{[]string{"issue", "view", "1", "-C/tmp"}, false, "working directory overrides are blocked"},
		{[]string{"--cwd", "./same-worktree", "pr", "view"}, false, "working directory overrides are blocked"},
		{[]string{"--host", "-C", "auth"}, false, "fj auth is blocked"},
		{[]string{"issue", "view", "1", "-hC/tmp"}, false, "working directory overrides are blocked"},
		{[]string{"pr", "-r", "other/repo", "merge", "42"}, false, "fj pr merge is disabled"},
		{[]string{"issue", "view", "-r", "other/repo", "1"}, false, ""},
		{[]string{"issue", "create", "--", "-C title", "--cwd=body"}, false, ""},
		{[]string{"issue", "create", "-b--cwd", "--title=-C"}, false, ""},
		{[]string{"issue", "create", "--body", "-C", "--cwd=/tmp"}, false, "working directory overrides are blocked"},
		{[]string{"issue", "create", "--body"}, false, "requires a value"},
		{[]string{"--host", "auth", "issue", "view", "1"}, false, ""},
		{[]string{"pr", "--remote", "merge", "status", "1"}, false, ""},
		{[]string{"issue", "comment", "1", "--body", "repo delete"}, false, ""},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			out, err := RunFJ(context.Background(), FJExecOptions{Bin: bin, Args: tc.args, AllowMerge: tc.allowMerge})
			if tc.wantError != "" {
				if !errors.Is(err, ErrFJBlocked) || !strings.Contains(err.Error(), tc.wantError) || out != nil {
					t.Fatalf("policy result = (%+v, %v), want %q", out, err, tc.wantError)
				}
			} else if err != nil || out.Stdout != "executed" || out.ExitCode != 0 {
				t.Fatalf("allowed result = (%+v, %v)", out, err)
			}
		})
	}
}

func TestRunFJEnvironmentAndExit(t *testing.T) {
	for key, value := range map[string]string{
		"EDITOR": "vim", "VISUAL": "nano", "GIT_TERMINAL_PROMPT": "1",
		"FJ_FALLBACK_HOST": "inherited.example", "XDG_DATA_HOME": "/old",
		"FORGEJO_TOKEN": "secret", "MATRIX_ACCESS_TOKEN": "secret", "CUSTOM_SECRET": "secret",
	} {
		t.Setenv(key, value)
	}
	bin := writeFakeFJ(t, `
test "$EDITOR" = false
test "$VISUAL" = false
test "$GIT_TERMINAL_PROMPT" = 0
test "$FJ_FALLBACK_HOST" = forge.example:8443
test -z "${FORGEJO_TOKEN+x}${MATRIX_ACCESS_TOKEN+x}${CUSTOM_SECRET+x}"
printf '%s\n' "$PWD" "$XDG_DATA_HOME" "$@"
printf 'diagnostic' >&2
exit 7`)
	ctx := childenv.WithSecrets(context.Background(), "CUSTOM_SECRET")
	dir, dataDir := t.TempDir(), t.TempDir()
	out, err := RunFJ(ctx, FJExecOptions{
		Bin: bin, WorkDir: dir, Args: []string{"pr", "view", "42"},
		FallbackHost: "forge.example:8443", DataDir: dataDir,
	})
	want := strings.Join([]string{dir, dataDir, "pr", "view", "42", ""}, "\n")
	if err != nil || out.ExitCode != 7 || out.Stderr != "diagnostic" || out.Stdout != want {
		t.Fatalf("RunFJ = (%+v, %v), want exit 7, diagnostic, and stdout %q", out, err, want)
	}
}

func TestRunFJOutputLimitAndTimeout(t *testing.T) {
	bin := writeFakeFJ(t, "head -c 2200000 /dev/zero; head -c 2300000 /dev/zero >&2")
	out, err := RunFJ(context.Background(), FJExecOptions{Bin: bin, Args: []string{"version"}})
	if err != nil || out.ExitCode != 0 {
		t.Fatalf("RunFJ with large output failed: %v", err)
	}
	if len(out.Stdout) != maxFJOutputBytes || len(out.Stderr) != maxFJOutputBytes {
		t.Fatalf("stdout length = %d, stderr length = %d", len(out.Stdout), len(out.Stderr))
	}

	bin = writeFakeFJ(t, "sleep 10 &\nwait")
	start := time.Now()
	out, err = RunFJ(context.Background(), FJExecOptions{
		Bin: bin, Args: []string{"version"}, Timeout: 100 * time.Millisecond,
	})
	if out != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("RunFJ timeout = (%+v, %v)", out, err)
	}
	if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
		t.Fatalf("timed out process group took %v to stop", elapsed)
	}
}

func TestFJValueFlagsAcceptCWDLikeValues(t *testing.T) {
	for _, flag := range strings.Fields("--body -b --body-file --title -t --base --head -r --repo --milestone -H --host -R --remote --style -o --output --labels --assignees --state --limit --page") {
		t.Run(flag, func(t *testing.T) {
			for _, value := range []string{"-C", "--cwd=/tmp"} {
				if err := validateFJArgs([]string{"issue", "create", flag, value}, false); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestDoRawTaskPolicy(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client := NewClient(server.URL, "token")
	for _, tc := range []struct {
		method, path        string
		allowMerge, blocked bool
	}{
		{"GET", "/api/v1/repos/other/repo/pulls/1/merge", false, false},
		{"GET", "/api/v1/user", false, false},
		{"POST", "/api/v1/repos/other/repo/issues", false, true},
		{"PUT", "/api/v1/repos/owner/other/issues/1", false, true},
		{"PATCH", "/api/v1/repos/owner/repo-suffix/issues/1", false, true},
		{"DELETE", "/api/v1/repos/other/repo/issues/1", false, true},
		{"POST", "/api/v1/repos/OWNER/REPO/issues", false, false},
		{"PATCH", "/api/v1/repos/owner/repo/issues/1", false, false},
		{"PUT", "/api/v1/repos/owner/repo/issues/1/labels", false, false},
		{"DELETE", "/api/v1/repos/owner/repo/issues/1/comments/2", false, false},
		{"POST", "/api/v1/repos/owner/repo/pulls/1/%6derge/?ignored=1", false, true},
		{"POST", "/api/v1/repos/owner/repo/pulls/1/merge", true, false},
		{"POST", "/api/v1/repos/other/repo/pulls/1/merge", true, true},
		{"DELETE", "/api/v1/repos/owner/repo/", true, true},
		{"DELETE", "/api/v1/user/keys/1", true, true},
	} {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			status, _, err := client.DoRawWithPolicy(context.Background(), tc.method, tc.path, nil, RawPolicy{
				TaskRepo: "owner/repo", AllowMerge: tc.allowMerge,
			})
			if tc.blocked {
				if status != 0 || !errors.Is(err, ErrRawBlocked) {
					t.Fatalf("blocked request returned status %d, error %v", status, err)
				}
			} else if err != nil || status != http.StatusNoContent {
				t.Fatalf("allowed request returned status %d, error %v", status, err)
			}
		})
	}
}

func TestGetRepoCloneMetadata(t *testing.T) {
	const cloneURL = "https://forge.example.com/Owner/Repo.git"
	const sshURL = "git@forge.example.com:Owner/Repo.git"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/repos/Owner/Repo" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if got := r.Header.Get("Authorization"); got != "token test-token" {
			t.Errorf("Authorization = %q", got)
		}
		fmt.Fprintf(w, `{"full_name":"Owner/Repo","clone_url":%q,"ssh_url":%q,"default_branch":"trunk","archived":true}`, cloneURL, sshURL)
	}))
	defer server.Close()

	repo, err := NewClient(server.URL, "test-token").GetRepo(context.Background(), "Owner", "Repo")
	if err != nil || repo.FullName != "Owner/Repo" || repo.CloneURL != cloneURL || repo.SSHURL != sshURL ||
		repo.DefaultBranch != "trunk" || !repo.Archived {
		t.Fatalf("repository = %+v, %v", repo, err)
	}
}
