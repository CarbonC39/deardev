package ipc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

// MXRequest controls independent Matrix communication on the host socket.
type MXRequest struct {
	Action       string        `json:"action"`
	ConnectionID string        `json:"connection_id,omitempty"`
	Agent        string        `json:"agent,omitempty"`
	SessionID    string        `json:"session_id,omitempty"`
	Directory    string        `json:"directory,omitempty"`
	Message      string        `json:"message,omitempty"`
	Timeout      time.Duration `json:"timeout,omitempty"`
}

type MXResponse struct {
	ConnectionID string   `json:"connection_id,omitempty"`
	Mode         string   `json:"mode,omitempty"`
	Messages     []string `json:"messages,omitempty"`
	Answer       string   `json:"answer,omitempty"`
}

type mxHandler interface {
	MX(context.Context, MXRequest) (*MXResponse, error)
}

func (s *Server) handleMX(w http.ResponseWriter, r *http.Request) {
	for name := range r.Header {
		if strings.EqualFold(name, taskIDHeader) || strings.EqualFold(name, taskTokenHeader) || strings.EqualFold(name, "Authorization") {
			writeHandlerError(w, ErrUnauthorized)
			return
		}
	}
	h, ok := s.handler.(mxHandler)
	if !ok {
		writeHandlerError(w, ErrNotFound)
		return
	}
	var req MXRequest
	if err := decodeJSON(r, &req); err != nil {
		writeHandlerError(w, fmt.Errorf("%w: %v", ErrBadRequest, err))
		return
	}
	resp, err := h.MX(r.Context(), req)
	if errors.Is(err, context.DeadlineExceeded) {
		writeJSON(w, http.StatusGatewayTimeout, errorResponse{Error: err.Error()})
		return
	}
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (c *Client) MX(ctx context.Context, req MXRequest) (*MXResponse, error) {
	if os.Getenv("DEARDEV_TASK_ID") != "" || os.Getenv("DEARDEV_TASK_TOKEN") != "" {
		return nil, ErrUnauthorized
	}
	var out MXResponse
	client := c
	if req.Action == "ask" {
		// The daemon owns the answer timeout. Keep the caller's context and
		// the transport's dial timeout, but skip the ordinary request timeout.
		longClient := *c.httpClient
		longClient.Timeout = 0
		client = &Client{socketPath: c.socketPath, httpClient: &longClient}
	}
	if err := client.doJSON(ctx, http.MethodPost, "/mx", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
