package forgejo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const defaultHTTPTimeout = 30 * time.Second

// APIError represents a non-2xx HTTP response from the Forgejo API.
type APIError struct {
	StatusCode int
	Method     string
	Path       string
	Body       string
}

func (e *APIError) Error() string {
	if e.Body != "" {
		return fmt.Sprintf("forgejo %s %s: HTTP %d: %s", e.Method, e.Path, e.StatusCode, e.Body)
	}
	return fmt.Sprintf("forgejo %s %s: HTTP %d", e.Method, e.Path, e.StatusCode)
}

// User represents a Forgejo user account.
// Forgejo returns "login" on some endpoints and "username" on others.
type User struct {
	Username string `json:"username"`
}

// UnmarshalJSON accepts either "username" or "login" from Forgejo payloads.
func (u *User) UnmarshalJSON(data []byte) error {
	if string(bytes.TrimSpace(data)) == "null" {
		return nil
	}
	var raw struct {
		Username string `json:"username"`
		Login    string `json:"login"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.Username != "" {
		u.Username = raw.Username
	} else {
		u.Username = raw.Login
	}
	return nil
}

// Label represents an issue or repository label.
type Label struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

// Attachment represents a file attached to an issue or comment.
type Attachment struct {
	ID          int64  `json:"id"`
	UUID        string `json:"uuid"`
	Name        string `json:"name"`
	DownloadURL string `json:"browser_download_url"`
}

// IssuePRRef is non-nil on Issue entries that actually represent a pull request.
type IssuePRRef struct {
	Merged   bool       `json:"merged"`
	MergedAt *time.Time `json:"merged_at,omitempty"`
}

// Issue represents a Forgejo issue.
type Issue struct {
	ID          int64       `json:"id"`
	Number      int         `json:"number"`
	Title       string      `json:"title"`
	Body        string      `json:"body"`
	State       string      `json:"state"`
	HTMLURL     string      `json:"html_url"`
	User        User        `json:"user"`
	Labels      []Label     `json:"labels"`
	UpdatedAt   time.Time   `json:"updated_at"`
	PullRequest *IssuePRRef `json:"pull_request"`
}

// Comment represents an issue or PR comment.
type Comment struct {
	ID        int64        `json:"id"`
	Body      string       `json:"body"`
	HTMLURL   string       `json:"html_url"`
	User      User         `json:"user"`
	CreatedAt time.Time    `json:"created_at"`
	UpdatedAt time.Time    `json:"updated_at"`
	Assets    []Attachment `json:"assets"`
}

// Reaction represents an emoji reaction on a comment.
type Reaction struct {
	User    User   `json:"user"`
	Content string `json:"content"`
}

// PRBranch identifies a pull request head or base branch.
type PRBranch struct {
	Ref string `json:"ref"`
	SHA string `json:"sha"`
}

// PullRequest represents a Forgejo pull request.
type PullRequest struct {
	ID        int64     `json:"id"`
	Number    int       `json:"number"`
	Title     string    `json:"title"`
	Body      string    `json:"body"`
	State     string    `json:"state"`
	HTMLURL   string    `json:"html_url"`
	Merged    bool      `json:"merged"`
	Head      PRBranch  `json:"head"`
	Base      PRBranch  `json:"base"`
	UpdatedAt time.Time `json:"updated_at"`
}

// PRReview represents a review submitted on a pull request.
type PRReview struct {
	ID          int64     `json:"id"`
	User        User      `json:"user"`
	Body        string    `json:"body"`
	State       string    `json:"state"`
	SubmittedAt time.Time `json:"submitted_at"`
}

// PRReviewComment represents an inline review comment on a pull request diff.
type PRReviewComment struct {
	ID        int64     `json:"id"`
	User      User      `json:"user"`
	Body      string    `json:"body"`
	Path      string    `json:"path"`
	Line      int       `json:"line"`
	CreatedAt time.Time `json:"created_at"`
}

// UnmarshalJSON populates Line and falls back to new_position or position when Line is zero.
func (c *PRReviewComment) UnmarshalJSON(data []byte) error {
	if string(bytes.TrimSpace(data)) == "null" {
		return nil
	}
	type alias PRReviewComment
	var raw struct {
		alias
		NewPosition int `json:"new_position"`
		Position    int `json:"position"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*c = PRReviewComment(raw.alias)
	if c.Line == 0 {
		if raw.NewPosition != 0 {
			c.Line = raw.NewPosition
		} else if raw.Position != 0 {
			c.Line = raw.Position
		}
	}
	return nil
}

// Client is a Forgejo REST API v1 HTTP client.
type Client struct {
	baseURL    string
	baseParsed *url.URL
	token      string
	httpClient *http.Client
}

// NewClient constructs a Forgejo REST API v1 client.
func NewClient(baseURL, token string) *Client {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	parsed, _ := url.Parse(trimmed)
	return &Client{
		baseURL:    trimmed,
		baseParsed: parsed,
		token:      token,
		httpClient: &http.Client{
			Timeout: defaultHTTPTimeout,
		},
	}
}

// Ping verifies connectivity and authentication via GET /api/v1/user, returning the username.
func (c *Client) Ping(ctx context.Context) (string, error) {
	var u User
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/user", nil, &u); err != nil {
		return "", fmt.Errorf("ping forgejo: %w", err)
	}
	if u.Username == "" {
		return "", errors.New("ping forgejo: empty username in response")
	}
	return u.Username, nil
}

// ListOpenIssuesByLabel lists open issues (excluding PRs) matching the given label.
func (c *Client) ListOpenIssuesByLabel(ctx context.Context, owner, repo, label string) ([]Issue, error) {
	q := url.Values{}
	q.Set("state", "open")
	q.Set("type", "issues")
	if label != "" {
		q.Set("labels", label)
	}
	q.Set("limit", "50")

	path := repoBasePath(owner, repo) + "/issues?" + q.Encode()
	var issues []Issue
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &issues); err != nil {
		return nil, fmt.Errorf("list open issues for %s/%s: %w", owner, repo, err)
	}
	return issues, nil
}

// GetIssue fetches a single issue by number.
func (c *Client) GetIssue(ctx context.Context, owner, repo string, number int) (*Issue, error) {
	path := fmt.Sprintf("%s/issues/%d", repoBasePath(owner, repo), number)
	var issue Issue
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &issue); err != nil {
		return nil, fmt.Errorf("get issue %s/%s#%d: %w", owner, repo, number, err)
	}
	return &issue, nil
}

// CreateIssue creates a new issue, resolving any labelNames to label IDs first.
func (c *Client) CreateIssue(ctx context.Context, owner, repo, title, body string, labelNames []string) (*Issue, error) {
	var labelIDs []int64
	if len(labelNames) > 0 {
		repoLabels, err := c.listRepoLabels(ctx, owner, repo)
		if err != nil {
			return nil, fmt.Errorf("create issue in %s/%s: %w", owner, repo, err)
		}
		for _, name := range labelNames {
			id, ok := findLabelID(repoLabels, name)
			if !ok {
				return nil, fmt.Errorf("create issue in %s/%s: label %q not found", owner, repo, name)
			}
			labelIDs = append(labelIDs, id)
		}
	}

	payload := struct {
		Title  string  `json:"title"`
		Body   string  `json:"body"`
		Labels []int64 `json:"labels,omitempty"`
	}{
		Title:  title,
		Body:   body,
		Labels: labelIDs,
	}

	path := repoBasePath(owner, repo) + "/issues"
	var created Issue
	if err := c.doJSON(ctx, http.MethodPost, path, payload, &created); err != nil {
		return nil, fmt.Errorf("create issue in %s/%s: %w", owner, repo, err)
	}
	return &created, nil
}

// RemoveIssueLabelByName removes a label from an issue by resolving its label ID.
func (c *Client) RemoveIssueLabelByName(ctx context.Context, owner, repo string, number int, labelName string) error {
	issue, err := c.GetIssue(ctx, owner, repo, number)
	if err != nil {
		return fmt.Errorf("remove label %q from %s/%s#%d: %w", labelName, owner, repo, number, err)
	}

	labelID, ok := findLabelID(issue.Labels, labelName)
	if !ok {
		repoLabels, err := c.listRepoLabels(ctx, owner, repo)
		if err != nil {
			return fmt.Errorf("remove label %q from %s/%s#%d: %w", labelName, owner, repo, number, err)
		}
		labelID, ok = findLabelID(repoLabels, labelName)
		if !ok {
			return fmt.Errorf("remove label %q from %s/%s#%d: label not found", labelName, owner, repo, number)
		}
	}

	path := fmt.Sprintf("%s/issues/%d/labels/%d", repoBasePath(owner, repo), number, labelID)
	if err := c.doJSON(ctx, http.MethodDelete, path, nil, nil); err != nil {
		return fmt.Errorf("remove label %q from %s/%s#%d: %w", labelName, owner, repo, number, err)
	}
	return nil
}

// ListIssueAttachments lists attachments on an issue.
func (c *Client) ListIssueAttachments(ctx context.Context, owner, repo string, number int) ([]Attachment, error) {
	path := fmt.Sprintf("%s/issues/%d/assets", repoBasePath(owner, repo), number)
	var assets []Attachment
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &assets); err != nil {
		return nil, fmt.Errorf("list attachments for %s/%s#%d: %w", owner, repo, number, err)
	}
	return assets, nil
}

// ListIssueComments lists comments on an issue.
func (c *Client) ListIssueComments(ctx context.Context, owner, repo string, number int) ([]Comment, error) {
	path := fmt.Sprintf("%s/issues/%d/comments", repoBasePath(owner, repo), number)
	var comments []Comment
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &comments); err != nil {
		return nil, fmt.Errorf("list comments for %s/%s#%d: %w", owner, repo, number, err)
	}
	return comments, nil
}

// GetIssueComment fetches a single issue comment by comment ID.
func (c *Client) GetIssueComment(ctx context.Context, owner, repo string, commentID int64) (*Comment, error) {
	path := fmt.Sprintf("%s/issues/comments/%d", repoBasePath(owner, repo), commentID)
	var comment Comment
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &comment); err != nil {
		return nil, fmt.Errorf("get comment %d in %s/%s: %w", commentID, owner, repo, err)
	}
	return &comment, nil
}

// ListCommentAttachments lists attachments on a specific comment.
func (c *Client) ListCommentAttachments(ctx context.Context, owner, repo string, commentID int64) ([]Attachment, error) {
	path := fmt.Sprintf("%s/issues/comments/%d/assets", repoBasePath(owner, repo), commentID)
	var assets []Attachment
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &assets); err != nil {
		return nil, fmt.Errorf("list attachments for comment %d in %s/%s: %w", commentID, owner, repo, err)
	}
	return assets, nil
}

// ListCommentReactions lists reactions on a specific comment.
func (c *Client) ListCommentReactions(ctx context.Context, owner, repo string, commentID int64) ([]Reaction, error) {
	path := fmt.Sprintf("%s/issues/comments/%d/reactions", repoBasePath(owner, repo), commentID)
	var reactions []Reaction
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &reactions); err != nil {
		return nil, fmt.Errorf("list reactions for comment %d in %s/%s: %w", commentID, owner, repo, err)
	}
	return reactions, nil
}

// DownloadAttachment downloads downloadURL to destPath, attaching the Forgejo token
// if the target host matches the configured Forgejo instance. Returns bytes written.
func (c *Client) DownloadAttachment(ctx context.Context, downloadURL, destPath string) (int64, error) {
	parsed, err := url.Parse(strings.TrimSpace(downloadURL))
	if err != nil {
		return 0, fmt.Errorf("parse attachment url %q: %w", downloadURL, err)
	}
	if parsed.Scheme == "" && parsed.Host == "" && c.baseParsed != nil {
		parsed = c.baseParsed.ResolveReference(parsed)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return 0, fmt.Errorf("download attachment %q: unsupported scheme %q", downloadURL, parsed.Scheme)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return 0, fmt.Errorf("create download request %q: %w", parsed.String(), err)
	}
	if c.token != "" && c.baseParsed != nil && strings.EqualFold(parsed.Host, c.baseParsed.Host) {
		req.Header.Set("Authorization", "token "+c.token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("download attachment %q: %w", parsed.String(), err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := readErrorSnippet(resp.Body)
		return 0, &APIError{
			StatusCode: resp.StatusCode,
			Method:     http.MethodGet,
			Path:       parsed.Path,
			Body:       msg,
		}
	}

	dir := filepath.Dir(destPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, fmt.Errorf("create destination directory %q: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".deardev-dl-*")
	if err != nil {
		return 0, fmt.Errorf("create temp file for %q: %w", destPath, err)
	}
	tmpPath := tmp.Name()
	defer func() {
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()

	written, copyErr := io.Copy(tmp, resp.Body)
	closeErr := tmp.Close()
	if copyErr != nil {
		return 0, fmt.Errorf("write attachment %q: %w", destPath, copyErr)
	}
	if closeErr != nil {
		return 0, fmt.Errorf("close attachment %q: %w", destPath, closeErr)
	}

	if err := os.Rename(tmpPath, destPath); err != nil {
		return 0, fmt.Errorf("rename attachment to %q: %w", destPath, err)
	}
	tmpPath = ""
	return written, nil
}

// FindPRByHeadBranch searches pull requests for one whose Head.Ref matches headBranch.
// Returns (nil, nil) if no matching pull request exists.
func (c *Client) FindPRByHeadBranch(ctx context.Context, owner, repo, headBranch string) (*PullRequest, error) {
	q := url.Values{}
	q.Set("state", "all")
	q.Set("limit", "50")

	path := repoBasePath(owner, repo) + "/pulls?" + q.Encode()
	var prs []PullRequest
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &prs); err != nil {
		return nil, fmt.Errorf("find pull request by head %q in %s/%s: %w", headBranch, owner, repo, err)
	}

	var fallback *PullRequest
	for i := range prs {
		if prs[i].Head.Ref != headBranch {
			continue
		}
		if prs[i].State == "open" {
			pr := prs[i]
			return &pr, nil
		}
		if fallback == nil {
			pr := prs[i]
			fallback = &pr
		}
	}
	return fallback, nil
}

// GetPR fetches a pull request by number.
func (c *Client) GetPR(ctx context.Context, owner, repo string, number int) (*PullRequest, error) {
	path := fmt.Sprintf("%s/pulls/%d", repoBasePath(owner, repo), number)
	var pr PullRequest
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &pr); err != nil {
		return nil, fmt.Errorf("get pull request %s/%s#%d: %w", owner, repo, number, err)
	}
	return &pr, nil
}

// CreatePR opens a new pull request from head into base.
func (c *Client) CreatePR(ctx context.Context, owner, repo, title, body, head, base string) (*PullRequest, error) {
	payload := struct {
		Title string `json:"title"`
		Body  string `json:"body"`
		Head  string `json:"head"`
		Base  string `json:"base"`
	}{
		Title: title,
		Body:  body,
		Head:  head,
		Base:  base,
	}

	path := repoBasePath(owner, repo) + "/pulls"
	var pr PullRequest
	if err := c.doJSON(ctx, http.MethodPost, path, payload, &pr); err != nil {
		return nil, fmt.Errorf("create pull request in %s/%s: %w", owner, repo, err)
	}
	return &pr, nil
}

// ListPRReviews lists reviews submitted on a pull request.
func (c *Client) ListPRReviews(ctx context.Context, owner, repo string, prNumber int) ([]PRReview, error) {
	path := fmt.Sprintf("%s/pulls/%d/reviews", repoBasePath(owner, repo), prNumber)
	var reviews []PRReview
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &reviews); err != nil {
		return nil, fmt.Errorf("list reviews for %s/%s#%d: %w", owner, repo, prNumber, err)
	}
	return reviews, nil
}

// ListPRReviewComments lists inline review comments for a specific PR review.
func (c *Client) ListPRReviewComments(ctx context.Context, owner, repo string, prNumber int, reviewID int64) ([]PRReviewComment, error) {
	path := fmt.Sprintf("%s/pulls/%d/reviews/%d/comments", repoBasePath(owner, repo), prNumber, reviewID)
	var comments []PRReviewComment
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &comments); err != nil {
		return nil, fmt.Errorf("list review comments for %s/%s#%d review %d: %w", owner, repo, prNumber, reviewID, err)
	}
	return comments, nil
}

// HasReactionByAllowedUser reports whether any reaction matches reactionName
// from an allowed user (case-insensitive). If allowedUsers is empty, any user matches.
func (c *Client) HasReactionByAllowedUser(reactions []Reaction, reactionName string, allowedUsers []string) bool {
	for _, r := range reactions {
		if !strings.EqualFold(r.Content, reactionName) {
			continue
		}
		if len(allowedUsers) == 0 {
			return true
		}
		for _, allowed := range allowedUsers {
			if allowed != "" && strings.EqualFold(r.User.Username, allowed) {
				return true
			}
		}
	}
	return false
}

func (c *Client) listRepoLabels(ctx context.Context, owner, repo string) ([]Label, error) {
	const pageLimit = 50
	var all []Label
	seen := make(map[int64]struct{})

	for page := 1; page <= 20; page++ {
		q := url.Values{}
		q.Set("page", strconv.Itoa(page))
		q.Set("limit", strconv.Itoa(pageLimit))
		path := repoBasePath(owner, repo) + "/labels?" + q.Encode()

		var batch []Label
		if err := c.doJSON(ctx, http.MethodGet, path, nil, &batch); err != nil {
			return nil, fmt.Errorf("list labels for %s/%s: %w", owner, repo, err)
		}

		added := 0
		for _, lbl := range batch {
			if _, exists := seen[lbl.ID]; !exists {
				seen[lbl.ID] = struct{}{}
				all = append(all, lbl)
				added++
			}
		}
		if len(batch) < pageLimit || added == 0 {
			break
		}
	}
	return all, nil
}

func findLabelID(labels []Label, target string) (int64, bool) {
	for _, l := range labels {
		if l.Name == target {
			return l.ID, true
		}
	}
	for _, l := range labels {
		if strings.EqualFold(l.Name, target) {
			return l.ID, true
		}
	}
	return 0, false
}

func repoBasePath(owner, repo string) string {
	return "/api/v1/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo)
}

func (c *Client) doJSON(ctx context.Context, method, path string, reqBody any, dst any) error {
	if c.baseURL == "" {
		return errors.New("forgejo base URL is empty")
	}

	var bodyReader io.Reader
	if reqBody != nil {
		encoded, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("marshal request body: %w", err)
		}
		bodyReader = bytes.NewReader(encoded)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return fmt.Errorf("create request %s %s: %w", method, path, err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "token "+c.token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("execute %s %s: %w", method, path, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &APIError{
			StatusCode: resp.StatusCode,
			Method:     method,
			Path:       path,
			Body:       readErrorSnippet(resp.Body),
		}
	}

	if dst != nil && resp.StatusCode != http.StatusNoContent {
		if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
			return fmt.Errorf("decode response for %s %s: %w", method, path, err)
		}
	}
	return nil
}

func readErrorSnippet(r io.Reader) string {
	const maxBytes = 2048
	b, err := io.ReadAll(io.LimitReader(r, maxBytes))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
