package ipc

import (
	"context"
	"net/http"
)

const (
	taskIDHeader    = "X-Deardev-Task-Id"
	taskTokenHeader = "X-Deardev-Task-Token"
)

// ToolAuth carries the per-task credentials that the daemon validates for each tool call.
type ToolAuth struct {
	TaskID    string
	TaskToken string
}

// ToolMXMessageRequest carries Markdown in the field appropriate to send, ask, or done.
type ToolMXMessageRequest struct {
	Message  string   `json:"message,omitempty"`
	Question string   `json:"question,omitempty"`
	Summary  string   `json:"summary,omitempty"`
	Options  []string `json:"options,omitempty"`
}

// ToolFJExecRequest supplies arguments to the configured fj binary.
type ToolFJExecRequest struct {
	Args []string `json:"args"`
}

// ToolFJExecResponse captures fj's bounded output and exit status.
type ToolFJExecResponse struct {
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
	ExitCode int    `json:"exit_code"`
}

// ToolFJAPIRequest describes a raw API call. Body is the verbatim JSON request text.
type ToolFJAPIRequest struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Body   string `json:"body,omitempty"`
}

// ToolFJAPIResponse carries the upstream HTTP status and response text.
type ToolFJAPIResponse struct {
	StatusCode int    `json:"status_code"`
	Body       string `json:"body"`
}

// ToolFJDownloadRequest identifies a Forgejo attachment and optional destination.
type ToolFJDownloadRequest struct {
	URL        string `json:"url"`
	OutputPath string `json:"output_path,omitempty"`
}

type ToolFJDownloadResponse struct {
	Path      string `json:"path"`
	SizeBytes int64  `json:"size_bytes"`
}

// ToolDocPullRequest identifies a document by URL or rclone reference.
type ToolDocPullRequest struct {
	Ref        string `json:"ref"`
	OutputPath string `json:"output_path,omitempty"`
}

type ToolDocPullResponse struct {
	Path string `json:"path"`
}

func (s *Server) toolRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /tool/mx/send", handleTool(s.handler.ToolMXSend))
	mux.HandleFunc("POST /tool/mx/ask", handleTool(s.handler.ToolMXAsk))
	mux.HandleFunc("POST /tool/mx/done", handleTool(s.handler.ToolMXDone))
	mux.HandleFunc("POST /tool/fj/exec", handleTool(s.handler.ToolFJExec))
	mux.HandleFunc("POST /tool/fj/api", handleTool(s.handler.ToolFJAPI))
	mux.HandleFunc("POST /tool/fj/download", handleTool(s.handler.ToolFJDownload))
	mux.HandleFunc("POST /tool/doc/pull", handleTool(s.handler.ToolDocPull))
}

func handleTool[Request, Response any](fn func(context.Context, ToolAuth, Request) (*Response, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		auth := ToolAuth{TaskID: r.Header.Get(taskIDHeader), TaskToken: r.Header.Get(taskTokenHeader)}
		var req Request
		if err := decodeJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		resp, err := fn(r.Context(), auth, req)
		if err != nil {
			writeHandlerError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, resp)
	}
}

func (c *Client) ToolMXSend(ctx context.Context, auth ToolAuth, req ToolMXMessageRequest) (*ActionResponse, error) {
	return callTool[ActionResponse](ctx, c, "/tool/mx/send", auth, req)
}

func (c *Client) ToolMXAsk(ctx context.Context, auth ToolAuth, req ToolMXMessageRequest) (*ActionResponse, error) {
	return callTool[ActionResponse](ctx, c, "/tool/mx/ask", auth, req)
}

func (c *Client) ToolMXDone(ctx context.Context, auth ToolAuth, req ToolMXMessageRequest) (*ActionResponse, error) {
	return callTool[ActionResponse](ctx, c, "/tool/mx/done", auth, req)
}

func (c *Client) ToolFJExec(ctx context.Context, auth ToolAuth, req ToolFJExecRequest) (*ToolFJExecResponse, error) {
	return callTool[ToolFJExecResponse](ctx, c, "/tool/fj/exec", auth, req)
}

func (c *Client) ToolFJAPI(ctx context.Context, auth ToolAuth, req ToolFJAPIRequest) (*ToolFJAPIResponse, error) {
	return callTool[ToolFJAPIResponse](ctx, c, "/tool/fj/api", auth, req)
}

func (c *Client) ToolFJDownload(ctx context.Context, auth ToolAuth, req ToolFJDownloadRequest) (*ToolFJDownloadResponse, error) {
	return callTool[ToolFJDownloadResponse](ctx, c, "/tool/fj/download", auth, req)
}

func (c *Client) ToolDocPull(ctx context.Context, auth ToolAuth, req ToolDocPullRequest) (*ToolDocPullResponse, error) {
	return callTool[ToolDocPullResponse](ctx, c, "/tool/doc/pull", auth, req)
}

func callTool[Response any](ctx context.Context, c *Client, path string, auth ToolAuth, req any) (*Response, error) {
	var out Response
	if err := c.doJSONWithAuth(ctx, http.MethodPost, path, req, &out, &auth); err != nil {
		return nil, err
	}
	return &out, nil
}
