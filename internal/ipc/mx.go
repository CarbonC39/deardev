package ipc

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// MXConnectionIDBytes is the number of random bytes in a connection credential.
const MXConnectionIDBytes = 24

// ValidMXConnectionID reports whether id has the form of a connection credential.
func ValidMXConnectionID(id string) bool {
	if len(id) != 2*MXConnectionIDBytes {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

// MXMessage represents a single inbound message stored in a standalone inbox.
type MXMessage struct {
	ConnectionID string    `json:"connection_id,omitempty"`
	Seq          int64     `json:"seq"`
	EventID      string    `json:"event_id,omitempty"`
	Sender       string    `json:"sender,omitempty"`
	Body         string    `json:"body"`
	ReceivedAt   time.Time `json:"received_at,omitempty"`
}

// MXRequest controls independent Matrix communication on the host socket.
type MXRequest struct {
	Action         string        `json:"action"`
	ConnectionID   string        `json:"connection_id,omitempty"`
	SessionKey     string        `json:"session_key,omitempty"`
	AutoSessionKey bool          `json:"auto_session_key,omitempty"`
	AutoShutdown   bool          `json:"auto_shutdown,omitempty"`
	Agent          string        `json:"agent,omitempty"`
	State          string        `json:"state,omitempty"`
	Detail         string        `json:"detail,omitempty"`
	DetailSet      bool          `json:"detail_set,omitempty"`
	PID            int           `json:"pid,omitempty"`
	UpToSeq        int64         `json:"up_to_seq,omitempty"`
	SessionID      string        `json:"session_id,omitempty"`
	Directory      string        `json:"directory,omitempty"`
	Resume         bool          `json:"resume,omitempty"`
	Message        string        `json:"message,omitempty"`
	Options        []string      `json:"options,omitempty"`
	Timeout        time.Duration `json:"timeout,omitempty"`
	Peek           bool          `json:"peek,omitempty"`
	Wait           bool          `json:"wait,omitempty"`
	Ack            bool          `json:"ack,omitempty"`
	AckSeq         int64         `json:"ack_seq,omitempty"`
	Exact          bool          `json:"exact,omitempty"`
	AfterSeq       int64         `json:"after_seq,omitempty"`
	AutoAck        bool          `json:"auto_ack,omitempty"`
}

// NormalizeMXAskOptions validates a single-select poll's labels.
func NormalizeMXAskOptions(options []string) ([]string, error) {
	if len(options) == 0 {
		return nil, nil
	}
	if len(options) < 2 || len(options) > 20 {
		return nil, fmt.Errorf("%w: a Matrix poll requires 2 to 20 options", ErrBadRequest)
	}
	normalized := make([]string, len(options))
	for i, label := range options {
		normalized[i] = strings.TrimSpace(label)
		if normalized[i] == "" {
			return nil, fmt.Errorf("%w: poll option %d cannot be blank", ErrBadRequest, i+1)
		}
	}
	return normalized, nil
}

// MXAgentForSessionKey identifies the driver for a conventional session key.
func MXAgentForSessionKey(key string) string {
	prefix, _, _ := strings.Cut(key, ":")
	if prefix != key && ValidMXAgent(prefix) {
		return prefix
	}
	return "standalone"
}

func ValidMXAgent(agent string) bool {
	switch agent {
	case "codex", "pi", "opencode", "agy", "standalone":
		return true
	default:
		return false
	}
}

func ValidMXState(state string) bool {
	switch state {
	case "unknown", "running", "waiting", "idle":
		return true
	default:
		return false
	}
}

// MXConnectionSummary is safe to display without standalone connection credentials.
type MXConnectionSummary struct {
	ShortID         int64     `json:"short_id"`
	Tag             string    `json:"tag"`
	Agent           string    `json:"agent"`
	Mode            string    `json:"mode"`
	Title           string    `json:"title"`
	State           string    `json:"state"`
	StateDetail     string    `json:"state_detail"`
	StateUpdatedAt  string    `json:"state_updated_at"`
	WatcherAttached bool      `json:"watcher_attached"`
	UnreadCount     int64     `json:"unread_count"`
	WaitingAsk      bool      `json:"waiting_ask"`
	AutoShutdown    bool      `json:"auto_shutdown"`
	StaleProcess    bool      `json:"stale_process"`
	ExpiresAt       time.Time `json:"expires_at"`
}

type MXResponse struct {
	Connection        *MXConnectionSummary `json:"connection,omitempty"`
	ConnectionID      string               `json:"connection_id,omitempty"`
	ShutdownToken     string               `json:"shutdown_token,omitempty"`
	UndeliveredCount  int64                `json:"undelivered_count,omitempty"`
	SessionKey        string               `json:"session_key,omitempty"`
	Mode              string               `json:"mode,omitempty"`
	Messages          []string             `json:"messages,omitempty"`
	Items             []MXMessage          `json:"items,omitempty"`
	ProcessingThrough int64                `json:"processing_through,omitempty"`
	Acked             int64                `json:"acked,omitempty"`
	Answer            string               `json:"answer,omitempty"`
	Warning           string               `json:"warning,omitempty"`
}

type mxHandler interface {
	MX(context.Context, MXRequest) (*MXResponse, error)
}

type mxWatchHandler interface {
	MXWatch(ctx context.Context, req MXRequest, onReady func(), emit func(MXMessage) error) error
}

func hasForbiddenMXHeaders(r *http.Request) bool {
	for name := range r.Header {
		if strings.EqualFold(name, taskIDHeader) || strings.EqualFold(name, taskTokenHeader) || strings.EqualFold(name, "Authorization") {
			return true
		}
	}
	return false
}

func (s *Server) handleMX(w http.ResponseWriter, r *http.Request) {
	if hasForbiddenMXHeaders(r) {
		writeHandlerError(w, ErrUnauthorized)
		return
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

func (s *Server) handleMXWatch(w http.ResponseWriter, r *http.Request) {
	if hasForbiddenMXHeaders(r) {
		writeHandlerError(w, ErrUnauthorized)
		return
	}
	h, ok := s.handler.(mxWatchHandler)
	if !ok {
		writeHandlerError(w, ErrNotFound)
		return
	}
	var req MXRequest
	if err := decodeJSON(r, &req); err != nil {
		writeHandlerError(w, fmt.Errorf("%w: %v", ErrBadRequest, err))
		return
	}
	flusher, _ := w.(http.Flusher)
	started := false
	onReady := func() {
		if started {
			return
		}
		started = true
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		if flusher != nil {
			flusher.Flush()
		}
	}
	emit := func(msg MXMessage) error {
		onReady()
		data, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		data = append(data, '\n')
		if _, err := w.Write(data); err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		return nil
	}
	if err := h.MXWatch(r.Context(), req, onReady, emit); err != nil {
		if !started {
			if errors.Is(err, context.DeadlineExceeded) {
				writeJSON(w, http.StatusGatewayTimeout, errorResponse{Error: err.Error()})
				return
			}
			writeHandlerError(w, err)
			return
		}
		if r.Context().Err() == nil {
			if data, merr := json.Marshal(errorResponse{Error: err.Error()}); merr == nil {
				_, _ = w.Write(append(data, '\n'))
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	}
}

func (c *Client) MX(ctx context.Context, req MXRequest) (*MXResponse, error) {
	if os.Getenv("DEARDEV_TASK_ID") != "" || os.Getenv("DEARDEV_TASK_TOKEN") != "" {
		return nil, ErrUnauthorized
	}
	var out MXResponse
	client := c
	if req.Action == "ask" || (req.Action == "inbox" && req.Wait) {
		// The daemon owns the wait timeout. Keep the caller's context and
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

// MXWatch streams unread standalone Matrix messages as NDJSON until the
// connection closes, timeout expires, or ctx is cancelled.
func (c *Client) MXWatch(ctx context.Context, req MXRequest, onMessage func(MXMessage) error) error {
	if os.Getenv("DEARDEV_TASK_ID") != "" || os.Getenv("DEARDEV_TASK_TOKEN") != "" {
		return ErrUnauthorized
	}
	data, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://deardev/mx/watch", bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("build request POST /mx/watch: %w", err)
	}
	httpReq.Header.Set("Accept", "application/x-ndjson")
	httpReq.Header.Set("Content-Type", "application/json")

	longClient := *c.httpClient
	longClient.Timeout = 0
	resp, err := longClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("ipc POST /mx/watch: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		var errResp errorResponse
		msg := strings.TrimSpace(string(raw))
		if json.Unmarshal(raw, &errResp) == nil && errResp.Error != "" {
			msg = errResp.Error
		}
		if msg == "" {
			msg = resp.Status
		}
		switch resp.StatusCode {
		case http.StatusNotFound:
			return fmt.Errorf("%w: %s", ErrNotFound, msg)
		case http.StatusBadRequest:
			return fmt.Errorf("%w: %s", ErrBadRequest, msg)
		case http.StatusUnauthorized:
			return fmt.Errorf("%w: %s", ErrUnauthorized, msg)
		case http.StatusGatewayTimeout:
			return fmt.Errorf("%w: %s", context.DeadlineExceeded, msg)
		default:
			return fmt.Errorf("ipc POST /mx/watch failed (%d): %s", resp.StatusCode, msg)
		}
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var frame struct {
			MXMessage
			Error string `json:"error,omitempty"`
		}
		if err := json.Unmarshal(line, &frame); err != nil {
			return fmt.Errorf("decode watch event: %w", err)
		}
		if frame.Error != "" {
			return fmt.Errorf("watch stream error: %s", frame.Error)
		}
		if onMessage != nil {
			if err := onMessage(frame.MXMessage); err != nil {
				return err
			}
		}
	}
	if err := scanner.Err(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("read watch stream: %w", err)
	}
	return nil
}
