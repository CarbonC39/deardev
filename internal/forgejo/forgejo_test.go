package forgejo

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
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
