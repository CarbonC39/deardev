package forgejo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"unicode"
)

const maxRawResponseBytes = 8 << 20

var ErrRawBlocked = errors.New("Forgejo API request blocked")

// RawPolicy restricts mutations to the task repository and gates PR merges.
type RawPolicy struct {
	TaskRepo   string
	AllowMerge bool
}

// DoRaw sends a validated Forgejo API request and returns the upstream status
// and body, including non-2xx responses. Redirects are returned to the caller.
func (c *Client) DoRaw(ctx context.Context, method, apiPath string, body []byte) (int, []byte, error) {
	return c.doRaw(ctx, method, apiPath, body, nil)
}

func (c *Client) DoRawWithPolicy(ctx context.Context, method, apiPath string, body []byte, policy RawPolicy) (int, []byte, error) {
	return c.doRaw(ctx, method, apiPath, body, &policy)
}

func (c *Client) doRaw(ctx context.Context, method, apiPath string, body []byte, policy *RawPolicy) (int, []byte, error) {
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
	default:
		return 0, nil, fmt.Errorf("unsupported Forgejo API method %q", method)
	}

	api, err := parseRawAPIPath(apiPath)
	if err != nil {
		return 0, nil, err
	}
	endpoint := strings.TrimPrefix(api.Path, "/api/v1/")
	parts := strings.Split(strings.TrimSuffix(endpoint, "/"), "/")
	inRepo := strings.EqualFold(parts[0], "repos") && len(parts) >= 3
	if method == http.MethodDelete && (strings.EqualFold(parts[0], "user") || inRepo && len(parts) == 3) {
		return 0, nil, fmt.Errorf("%w: deletion is blocked for %q", ErrRawBlocked, api.Path)
	}
	if policy != nil && method != http.MethodGet {
		if !inRepo || len(parts) < 4 || !strings.EqualFold(parts[1]+"/"+parts[2], policy.TaskRepo) {
			return 0, nil, fmt.Errorf("%w: mutations must target task repository %q", ErrRawBlocked, policy.TaskRepo)
		}
		if !policy.AllowMerge && len(parts) >= 6 && strings.EqualFold(parts[3], "pulls") && strings.EqualFold(parts[5], "merge") {
			return 0, nil, fmt.Errorf("%w: PR merge is disabled", ErrRawBlocked)
		}
	}
	if c.baseParsed == nil || c.baseParsed.Host == "" ||
		(c.baseParsed.Scheme != "http" && c.baseParsed.Scheme != "https") {
		return 0, nil, fmt.Errorf("invalid Forgejo base URL")
	}

	target := *c.baseParsed
	target.Path = strings.TrimRight(target.Path, "/") + api.Path
	target.RawPath = strings.TrimRight(c.baseParsed.EscapedPath(), "/") + api.EscapedPath()
	target.RawQuery, target.ForceQuery = api.RawQuery, api.ForceQuery
	target.Fragment, target.RawFragment = "", ""
	req, err := http.NewRequestWithContext(ctx, method, target.String(), bytes.NewReader(body))
	if err != nil {
		return 0, nil, fmt.Errorf("build Forgejo API request: %w", err)
	}
	c.setAPIHeaders(req, len(body) > 0)

	client := *c.httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("send Forgejo API request: %w", err)
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxRawResponseBytes+1))
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("read Forgejo API response: %w", err)
	}
	if len(data) > maxRawResponseBytes {
		return resp.StatusCode, nil, fmt.Errorf("Forgejo API response exceeds %d bytes", maxRawResponseBytes)
	}
	return resp.StatusCode, data, nil
}

func parseRawAPIPath(apiPath string) (*url.URL, error) {
	if !strings.HasPrefix(apiPath, "/api/v1/") || strings.ContainsRune(apiPath, '#') {
		return nil, fmt.Errorf("Forgejo API path must start with /api/v1/ and have no fragment")
	}
	u, err := url.ParseRequestURI(apiPath)
	if err != nil {
		return nil, fmt.Errorf("parse Forgejo API path: %w", err)
	}
	if strings.Count(u.EscapedPath(), "/") != strings.Count(u.Path, "/") ||
		strings.Contains(u.Path, "//") || strings.ContainsAny(u.Path, "\\%") ||
		strings.IndexFunc(u.Path, unicode.IsControl) >= 0 {
		return nil, fmt.Errorf("invalid Forgejo API path %q", apiPath)
	}
	for _, part := range strings.Split(u.Path, "/") {
		if part == "." || part == ".." {
			return nil, fmt.Errorf("invalid Forgejo API path segment %q", part)
		}
	}
	return u, nil
}
