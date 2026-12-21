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
	"unicode"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxAttachmentBytes = 256 << 20 // 256 MiB safety limit
	defaultPageSize    = 50
	maxPaginationPages = 20
)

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
	Ref  string `json:"ref"`
	SHA  string `json:"sha"`
	Repo *struct {
		FullName string `json:"full_name"`
	} `json:"repo"`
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
	baseURL        string
	baseParsed     *url.URL
	token          string
	httpClient     *http.Client
	downloadClient *http.Client
}

// NewClient constructs a Forgejo REST API v1 client.
func NewClient(baseURL, token string) *Client {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	parsed, _ := url.Parse(trimmed)
	dlTransport := http.DefaultTransport.(*http.Transport).Clone()
	dlTransport.ResponseHeaderTimeout = defaultHTTPTimeout
	return &Client{
		baseURL:    trimmed,
		baseParsed: parsed,
		token:      token,
		httpClient: &http.Client{
			Timeout: defaultHTTPTimeout,
		},
		downloadClient: &http.Client{
			Transport: dlTransport,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 10 {
					return errors.New("stopped after 10 redirects")
				}
				previous := via[len(via)-1]
				if previous.URL.Scheme == "https" && req.URL.Scheme == "http" {
					return errors.New("refusing HTTPS attachment redirect to HTTP")
				}
				if !sameOrigin(parsed, req.URL) || previous.Header.Get("Authorization") == "" {
					req.Header.Del("Authorization")
				}
				return nil
			},
		},
	}
}

func sameOrigin(a, b *url.URL) bool {
	if a == nil || b == nil || a.Hostname() == "" || !strings.EqualFold(a.Hostname(), b.Hostname()) || a.Scheme != b.Scheme {
		return false
	}
	port := func(u *url.URL) string {
		if p := u.Port(); p != "" {
			if n, err := strconv.ParseUint(p, 10, 16); err == nil {
				return strconv.FormatUint(n, 10)
			}
			return p
		}
		if u.Scheme == "https" {
			return "443"
		}
		return "80"
	}
	return (a.Scheme == "http" || a.Scheme == "https") && port(a) == port(b)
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

// ListOpenIssuesByLabel lists all open issues (excluding PRs) matching the given label across pages.
func (c *Client) ListOpenIssuesByLabel(ctx context.Context, owner, repo, label string) ([]Issue, error) {
	var all []Issue
	seen := make(map[int]struct{})
	for page := 1; page <= maxPaginationPages; page++ {
		q := url.Values{}
		q.Set("state", "open")
		q.Set("type", "issues")
		if label != "" {
			q.Set("labels", label)
		}
		q.Set("page", strconv.Itoa(page))
		q.Set("limit", strconv.Itoa(defaultPageSize))

		path := repoBasePath(owner, repo) + "/issues?" + q.Encode()
		var batch []Issue
		if err := c.doJSON(ctx, http.MethodGet, path, nil, &batch); err != nil {
			return nil, fmt.Errorf("list open issues for %s/%s: %w", owner, repo, err)
		}
		added := 0
		for _, iss := range batch {
			if _, dup := seen[iss.Number]; !dup {
				seen[iss.Number] = struct{}{}
				all = append(all, iss)
				added++
			}
		}
		if len(batch) < defaultPageSize || added == 0 {
			break
		}
	}
	return all, nil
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
		var orgLabels []Label
		var orgLoaded bool
		for _, name := range labelNames {
			id, ok := findLabelID(repoLabels, name)
			if !ok {
				if !orgLoaded {
					orgLoaded = true
					orgLabels, _ = c.listOrgLabels(ctx, owner)
				}
				id, ok = findLabelID(orgLabels, name)
			}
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

// ListIssueComments lists all comments on an issue across pages.
func (c *Client) ListIssueComments(ctx context.Context, owner, repo string, number int) ([]Comment, error) {
	var all []Comment
	seen := make(map[int64]struct{})
	for page := 1; page <= maxPaginationPages; page++ {
		q := url.Values{}
		q.Set("page", strconv.Itoa(page))
		q.Set("limit", strconv.Itoa(defaultPageSize))
		path := fmt.Sprintf("%s/issues/%d/comments?%s", repoBasePath(owner, repo), number, q.Encode())
		var batch []Comment
		if err := c.doJSON(ctx, http.MethodGet, path, nil, &batch); err != nil {
			return nil, fmt.Errorf("list comments for %s/%s#%d: %w", owner, repo, number, err)
		}
		added := 0
		for _, cm := range batch {
			if _, dup := seen[cm.ID]; !dup {
				seen[cm.ID] = struct{}{}
				all = append(all, cm)
				added++
			}
		}
		if len(batch) < defaultPageSize || added == 0 {
			break
		}
	}
	return all, nil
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

// ListCommentReactions lists all reactions on a specific comment across pages.
func (c *Client) ListCommentReactions(ctx context.Context, owner, repo string, commentID int64) ([]Reaction, error) {
	var all []Reaction
	for page := 1; page <= maxPaginationPages; page++ {
		q := url.Values{}
		q.Set("page", strconv.Itoa(page))
		q.Set("limit", strconv.Itoa(defaultPageSize))
		path := fmt.Sprintf("%s/issues/comments/%d/reactions?%s", repoBasePath(owner, repo), commentID, q.Encode())
		var batch []Reaction
		if err := c.doJSON(ctx, http.MethodGet, path, nil, &batch); err != nil {
			return nil, fmt.Errorf("list reactions for comment %d in %s/%s: %w", commentID, owner, repo, err)
		}
		all = append(all, batch...)
		if len(batch) < defaultPageSize {
			break
		}
	}
	return all, nil
}

// DownloadAttachment downloads downloadURL to destPath, attaching the Forgejo token
// if the target host matches the configured Forgejo instance. Returns bytes written.
func (c *Client) DownloadAttachment(ctx context.Context, downloadURL, destPath string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	parsed, err := url.Parse(strings.TrimSpace(downloadURL))
	if err != nil {
		return 0, fmt.Errorf("parse attachment url %q: %w", downloadURL, err)
	}
	if parsed.Scheme == "" && parsed.Host == "" && c.baseParsed != nil {
		basePath := strings.TrimRight(c.baseParsed.Path, "/")
		if basePath != "" && strings.HasPrefix(parsed.Path, "/") && !strings.HasPrefix(parsed.Path, basePath+"/") {
			joined, jerr := url.Parse(c.baseURL + parsed.RequestURI())
			if jerr == nil {
				parsed = joined
			} else {
				parsed = c.baseParsed.ResolveReference(parsed)
			}
		} else {
			parsed = c.baseParsed.ResolveReference(parsed)
		}
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return 0, fmt.Errorf("download attachment %q: unsupported scheme %q", downloadURL, parsed.Scheme)
	}

	if c.baseParsed != nil && c.baseParsed.Scheme == "https" && parsed.Scheme == "http" {
		return 0, errors.New("refusing HTTP attachment for HTTPS Forgejo origin")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return 0, fmt.Errorf("create download request %q: %w", parsed.String(), err)
	}
	if c.token != "" && sameOrigin(parsed, c.baseParsed) {
		req.Header.Set("Authorization", "token "+c.token)
	}

	dlClient := c.downloadClient
	if dlClient == nil {
		dlClient = c.httpClient
	}
	resp, err := dlClient.Do(req)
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
	if err := os.MkdirAll(dir, 0o700); err != nil {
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

	written, copyErr := io.Copy(tmp, io.LimitReader(resp.Body, maxAttachmentBytes+1))
	closeErr := tmp.Close()
	if copyErr != nil {
		return 0, fmt.Errorf("write attachment %q: %w", destPath, copyErr)
	}
	if written > maxAttachmentBytes {
		return 0, fmt.Errorf("attachment %q exceeds maximum size limit (%d bytes)", destPath, maxAttachmentBytes)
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

// FindOpenPRByHeadBranch searches open pull requests across pages for one matching headBranch
// (and optional baseBranch when non-empty). Returns (nil, nil) if none exists.
func (c *Client) FindOpenPRByHeadBranch(ctx context.Context, owner, repo, headBranch, baseBranch string) (*PullRequest, error) {
	for page := 1; page <= maxPaginationPages; page++ {
		q := url.Values{}
		q.Set("state", "open")
		q.Set("page", strconv.Itoa(page))
		q.Set("limit", strconv.Itoa(defaultPageSize))

		path := repoBasePath(owner, repo) + "/pulls?" + q.Encode()
		var prs []PullRequest
		if err := c.doJSON(ctx, http.MethodGet, path, nil, &prs); err != nil {
			return nil, fmt.Errorf("find open pull request by head %q in %s/%s: %w", headBranch, owner, repo, err)
		}
		for i := range prs {
			if prs[i].Head.Ref != headBranch {
				continue
			}
			if headRepo := prs[i].Head.Repo; headRepo != nil && headRepo.FullName != "" && !strings.EqualFold(headRepo.FullName, owner+"/"+repo) {
				continue
			}
			if baseBranch != "" && prs[i].Base.Ref != "" && prs[i].Base.Ref != baseBranch {
				continue
			}
			pr := prs[i]
			return &pr, nil
		}
		if len(prs) < defaultPageSize {
			break
		}
	}
	return nil, nil
}

// FindPRByHeadBranch searches pull requests across pages for one whose Head.Ref matches headBranch,
// preferring open PRs. Returns (nil, nil) if no matching pull request exists.
func (c *Client) FindPRByHeadBranch(ctx context.Context, owner, repo, headBranch string) (*PullRequest, error) {
	var fallback *PullRequest
	for page := 1; page <= maxPaginationPages; page++ {
		q := url.Values{}
		q.Set("state", "all")
		q.Set("page", strconv.Itoa(page))
		q.Set("limit", strconv.Itoa(defaultPageSize))

		path := repoBasePath(owner, repo) + "/pulls?" + q.Encode()
		var prs []PullRequest
		if err := c.doJSON(ctx, http.MethodGet, path, nil, &prs); err != nil {
			return nil, fmt.Errorf("find pull request by head %q in %s/%s: %w", headBranch, owner, repo, err)
		}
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
		if len(prs) < defaultPageSize {
			break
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

// ListPRReviews lists all reviews submitted on a pull request across pages.
func (c *Client) ListPRReviews(ctx context.Context, owner, repo string, prNumber int) ([]PRReview, error) {
	var all []PRReview
	seen := make(map[int64]struct{})
	for page := 1; page <= maxPaginationPages; page++ {
		q := url.Values{}
		q.Set("page", strconv.Itoa(page))
		q.Set("limit", strconv.Itoa(defaultPageSize))
		path := fmt.Sprintf("%s/pulls/%d/reviews?%s", repoBasePath(owner, repo), prNumber, q.Encode())
		var batch []PRReview
		if err := c.doJSON(ctx, http.MethodGet, path, nil, &batch); err != nil {
			return nil, fmt.Errorf("list reviews for %s/%s#%d: %w", owner, repo, prNumber, err)
		}
		added := 0
		for _, rev := range batch {
			if _, dup := seen[rev.ID]; !dup {
				seen[rev.ID] = struct{}{}
				all = append(all, rev)
				added++
			}
		}
		if len(batch) < defaultPageSize || added == 0 {
			break
		}
	}
	return all, nil
}

// ListPRReviewComments lists all inline review comments for a specific PR review across pages.
func (c *Client) ListPRReviewComments(ctx context.Context, owner, repo string, prNumber int, reviewID int64) ([]PRReviewComment, error) {
	var all []PRReviewComment
	seen := make(map[int64]struct{})
	for page := 1; page <= maxPaginationPages; page++ {
		q := url.Values{}
		q.Set("page", strconv.Itoa(page))
		q.Set("limit", strconv.Itoa(defaultPageSize))
		path := fmt.Sprintf("%s/pulls/%d/reviews/%d/comments?%s", repoBasePath(owner, repo), prNumber, reviewID, q.Encode())
		var batch []PRReviewComment
		if err := c.doJSON(ctx, http.MethodGet, path, nil, &batch); err != nil {
			return nil, fmt.Errorf("list review comments for %s/%s#%d review %d: %w", owner, repo, prNumber, reviewID, err)
		}
		added := 0
		for _, cm := range batch {
			if _, dup := seen[cm.ID]; !dup {
				seen[cm.ID] = struct{}{}
				all = append(all, cm)
				added++
			}
		}
		if len(batch) < defaultPageSize || added == 0 {
			break
		}
	}
	return all, nil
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

func (c *Client) listOrgLabels(ctx context.Context, org string) ([]Label, error) {
	var all []Label
	seen := make(map[int64]struct{})
	for page := 1; page <= maxPaginationPages; page++ {
		q := url.Values{}
		q.Set("page", strconv.Itoa(page))
		q.Set("limit", strconv.Itoa(defaultPageSize))
		path := "/api/v1/orgs/" + url.PathEscape(org) + "/labels?" + q.Encode()

		var batch []Label
		if err := c.doJSON(ctx, http.MethodGet, path, nil, &batch); err != nil {
			return nil, err
		}
		added := 0
		for _, lbl := range batch {
			if _, exists := seen[lbl.ID]; !exists {
				seen[lbl.ID] = struct{}{}
				all = append(all, lbl)
				added++
			}
		}
		if len(batch) < defaultPageSize || added == 0 {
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
	return c.doJSONWithHeaders(ctx, method, path, reqBody, dst, nil)
}

func (c *Client) doJSONWithHeaders(ctx context.Context, method, path string, reqBody any, dst any, headers *http.Header) error {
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
	c.setAPIHeaders(req, reqBody != nil)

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

	if headers != nil {
		*headers = resp.Header
	}
	if dst != nil && resp.StatusCode != http.StatusNoContent {
		if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
			return fmt.Errorf("decode response for %s %s: %w", method, path, err)
		}
	}
	return nil
}

func (c *Client) setAPIHeaders(req *http.Request, hasBody bool) {
	req.Header.Set("Accept", "application/json")
	if hasBody {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "token "+c.token)
	}
}

func readErrorSnippet(r io.Reader) string {
	const maxBytes = 2048
	b, err := io.ReadAll(io.LimitReader(r, maxBytes))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

type RepoPermissions struct {
	Admin bool `json:"admin"`
	Push  bool `json:"push"`
	Pull  bool `json:"pull"`
}

type Repository struct {
	CloneURL        string          `json:"clone_url"`
	SSHURL          string          `json:"ssh_url"`
	FullName        string          `json:"full_name"`
	DefaultBranch   string          `json:"default_branch"`
	Archived        bool            `json:"archived"`
	HasPullRequests bool            `json:"has_pull_requests"`
	Permissions     RepoPermissions `json:"permissions"`
	OAuthScopes     string          `json:"-"`
}

func (c *Client) GetRepo(ctx context.Context, owner, repo string) (*Repository, error) {
	var result Repository
	var headers http.Header
	if err := c.doJSONWithHeaders(ctx, http.MethodGet, repoBasePath(owner, repo), nil, &result, &headers); err != nil {
		return nil, err
	}
	result.OAuthScopes = strings.Join(headers.Values("X-OAuth-Scopes"), ",")
	return &result, nil
}

// RepoDefaultBranch returns the default branch advertised by Forgejo.
func (c *Client) RepoDefaultBranch(ctx context.Context, owner, repo string) (string, error) {
	r, err := c.GetRepo(ctx, owner, repo)
	if err != nil {
		return "", err
	}
	return r.DefaultBranch, nil
}

func (c *Client) CheckPRCapability(ctx context.Context, owner, repo string) error {
	r, err := c.GetRepo(ctx, owner, repo)
	if err != nil {
		return err
	}
	switch {
	case r.Archived:
		return fmt.Errorf("repository %s/%s is archived and cannot accept PRs", owner, repo)
	case !r.HasPullRequests:
		return fmt.Errorf("repository %s/%s has pull requests disabled", owner, repo)
	case !r.Permissions.Push:
		return fmt.Errorf("Forgejo token/account lacks push permission on %s/%s to create pull requests", owner, repo)
	}
	if r.OAuthScopes != "" {
		for _, scope := range strings.FieldsFunc(r.OAuthScopes, func(r rune) bool { return r == ',' || unicode.IsSpace(r) }) {
			switch scope {
			case "all", "write:repository", "repo":
				return nil
			}
		}
		return fmt.Errorf("Forgejo token scopes (%s) lack write:repository permission for %s/%s", r.OAuthScopes, owner, repo)
	}
	return nil
}
