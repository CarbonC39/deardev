// Package matrix wraps maunium.net/go/mautrix for unencrypted ops rooms
// and parses strict command-only messages.
package matrix

import (
	"context"
	"errors"
	"fmt"
	"html"
	"log"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	// Keep event bodies comfortably below Matrix's 64 KiB event PDU limit.
	maxPlainBodyBytes = 24 * 1024
	maxHTMLBodyBytes  = 24 * 1024

	// Reject stale commands replayed after prolonged daemon downtime.
	defaultStaleCommandAge = 2 * time.Minute
	maxSeenEventIDs        = 512
)

// IncomingMessage represents a filtered command message from the configured ops room.
type IncomingMessage struct {
	ReplyToEventID string
	EventID        string
	Sender         string
	Body           string
	Timestamp      time.Time
}

// Client wraps a mautrix.Client scoped to a single unencrypted ops room.
type Client struct {
	homeserverURL string
	accessToken   string
	roomID        id.RoomID
	allowedUsers  map[id.UserID]struct{}
	staleAge      time.Duration
	now           func() time.Time
	logger        *log.Logger

	mu         sync.RWMutex
	cli        *mautrix.Client
	selfUserID id.UserID

	seenMu    sync.Mutex
	seenSet   map[id.EventID]struct{}
	seenQueue []id.EventID
}

// NewClient constructs a Matrix client bound to roomID and an optional user allowlist.
func NewClient(homeserverURL, accessToken, roomID string, allowedUsers []string) *Client {
	allowed := make(map[id.UserID]struct{}, len(allowedUsers))
	for _, u := range allowedUsers {
		if trimmed := strings.TrimSpace(u); trimmed != "" {
			allowed[id.UserID(trimmed)] = struct{}{}
		}
	}
	return &Client{
		homeserverURL: strings.TrimRight(strings.TrimSpace(homeserverURL), "/"),
		accessToken:   accessToken,
		roomID:        id.RoomID(strings.TrimSpace(roomID)),
		allowedUsers:  allowed,
		staleAge:      defaultStaleCommandAge,
		now:           time.Now,
		seenSet:       make(map[id.EventID]struct{}),
	}
}

// SetLogger attaches an optional logger for operational warnings (e.g. encrypted events).
func (c *Client) SetLogger(l *log.Logger) {
	c.mu.Lock()
	c.logger = l
	c.mu.Unlock()
}

func (c *Client) sdkClient() (*mautrix.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cli != nil {
		return c.cli, nil
	}
	if c.homeserverURL == "" {
		return nil, errors.New("matrix: homeserver URL is empty")
	}
	cli, err := mautrix.NewClient(c.homeserverURL, c.selfUserID, c.accessToken)
	if err != nil {
		return nil, fmt.Errorf("init mautrix client: %w", err)
	}
	cli.DefaultHTTPRetries = 3
	c.cli = cli
	return cli, nil
}

// WhoAmI verifies credentials via /account/whoami and caches the bot user ID.
func (c *Client) WhoAmI(ctx context.Context) (string, error) {
	cli, err := c.sdkClient()
	if err != nil {
		return "", err
	}
	resp, err := cli.Whoami(ctx)
	if err != nil {
		return "", fmt.Errorf("matrix whoami: %w", err)
	}
	if resp.UserID == "" {
		return "", errors.New("matrix whoami: empty user_id")
	}
	c.mu.Lock()
	c.selfUserID = resp.UserID
	c.mu.Unlock()
	return string(resp.UserID), nil
}

// SendText sends a plain m.text message to the configured ops room, safely bounded in size.
func (c *Client) SendText(ctx context.Context, plainText string) (string, error) {
	return c.send(ctx, &event.MessageEventContent{
		MsgType: event.MsgText,
		Body:    truncateUTF8(plainText, maxPlainBodyBytes, "\n... (truncated)"),
	})
}

// SendHTML sends an m.text message with plain-text fallback and org.matrix.custom.html body.
func (c *Client) SendHTML(ctx context.Context, plainText, htmlBody string) (string, error) {
	plain := truncateUTF8(plainText, maxPlainBodyBytes, "\n... (truncated)")
	if len(htmlBody) > maxHTMLBodyBytes {
		// Fall back to safe escaped plain text rather than truncating mid-HTML tag.
		return c.SendText(ctx, plain)
	}
	return c.send(ctx, &event.MessageEventContent{
		MsgType:       event.MsgText,
		Body:          plain,
		Format:        event.FormatHTML,
		FormattedBody: htmlBody,
	})
}

func (c *Client) RoomID() string { return string(c.roomID) }

func (c *Client) send(ctx context.Context, content *event.MessageEventContent) (string, error) {
	if c.roomID == "" {
		return "", errors.New("matrix send: room ID is empty")
	}
	cli, err := c.sdkClient()
	if err != nil {
		return "", err
	}
	resp, err := cli.SendMessageEvent(ctx, c.roomID, event.EventMessage, content)
	if err != nil {
		return "", fmt.Errorf("matrix send message: %w", err)
	}
	return string(resp.EventID), nil
}

func (c *Client) roomSyncFilter() *mautrix.Filter {
	return &mautrix.Filter{
		Presence: &mautrix.FilterPart{NotTypes: []event.Type{event.NewEventType("*")}},
		Room: &mautrix.RoomFilter{
			Rooms: []id.RoomID{c.roomID},
			Timeline: &mautrix.FilterPart{
				Types: []event.Type{event.EventMessage, event.EventEncrypted},
			},
			State: &mautrix.FilterPart{
				NotTypes: []event.Type{event.NewEventType("*")},
			},
			Ephemeral: &mautrix.FilterPart{
				NotTypes: []event.Type{event.NewEventType("*")},
			},
		},
	}
}

// RunSyncLoop runs mautrix's sync loop until ctx is cancelled or a fatal error occurs.
// When sinceToken is empty, a single timeout=0 sync captures next_batch so old
// room history is never replayed as commands. Commands older than staleAge are
// ignored to prevent replaying stale !shutdown / !run commands after downtime.
func (c *Client) RunSyncLoop(
	ctx context.Context,
	sinceToken string,
	onToken func(nextBatch string),
	onMessage func(ctx context.Context, msg IncomingMessage),
) error {
	if c.roomID == "" {
		return errors.New("matrix sync: room ID is empty")
	}
	if c.getSelfUserID() == "" {
		if _, err := c.WhoAmI(ctx); err != nil {
			return err
		}
	}

	// The sync client owns its Store and Syncer and starts with the user ID
	// required by CreateFilter. The shared send client stays immutable.
	cli, err := mautrix.NewClient(c.homeserverURL, c.getSelfUserID(), c.accessToken)
	if err != nil {
		return fmt.Errorf("init mautrix sync client: %w", err)
	}
	cli.DefaultHTTPRetries = 3

	roomFilter := c.roomSyncFilter()
	var filterID string
	if resp, err := cli.CreateFilter(ctx, roomFilter); err == nil && resp != nil {
		filterID = resp.FilterID
	}

	// Cold start: advance past existing room history without dispatching old commands.
	if sinceToken == "" {
		resp, err := cli.SyncRequest(ctx, 0, "", filterID, false, event.PresenceOffline)
		if err != nil {
			return fmt.Errorf("matrix initial sync: %w", err)
		}
		sinceToken = resp.NextBatch
		if sinceToken != "" && onToken != nil {
			onToken(sinceToken)
		}
	}

	syncStore := &callbackSyncStore{
		filterID:  filterID,
		nextBatch: sinceToken,
		onToken:   onToken,
	}
	cli.Store = syncStore

	syncer := mautrix.NewDefaultSyncer()
	syncer.FilterJSON = roomFilter
	syncer.OnEventType(event.EventEncrypted, func(_ context.Context, evt *event.Event) {
		if evt != nil && evt.RoomID == c.roomID {
			c.logf("warning: received encrypted Matrix event %s in %s; deardev requires an unencrypted ops room", evt.ID, evt.RoomID)
		}
	})
	syncer.OnEventType(event.EventMessage, func(evCtx context.Context, evt *event.Event) {
		if onMessage == nil || evt == nil {
			return
		}
		if evt.RoomID != c.roomID {
			return
		}
		if self := c.getSelfUserID(); self != "" && evt.Sender == self {
			return
		}
		if !c.isAllowedSender(evt.Sender) {
			return
		}
		if evt.ID != "" && !c.markEventSeen(evt.ID) {
			return
		}
		msg := evt.Content.AsMessage()
		if msg == nil || msg.MsgType != event.MsgText {
			return
		}
		body, replyTo, ok := commandMessage(msg)
		if !ok {
			return
		}

		var ts time.Time
		if evt.Timestamp > 0 {
			ts = time.UnixMilli(evt.Timestamp).UTC()
			if c.staleAge > 0 && c.now().Sub(ts) > c.staleAge {
				c.logf("ignoring stale Matrix command %s from %s (%s old)", evt.ID, evt.Sender, c.now().Sub(ts).Round(time.Second))
				return
			}
		}

		onMessage(evCtx, IncomingMessage{
			EventID:        string(evt.ID),
			Sender:         string(evt.Sender),
			Body:           body,
			ReplyToEventID: replyTo,
			Timestamp:      ts,
		})
	})
	cli.Syncer = syncer

	err = cli.SyncWithContext(ctx)
	if errors.Is(err, context.Canceled) || ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func (c *Client) isAllowedSender(sender id.UserID) bool {
	_, ok := c.allowedUsers[sender]
	return ok
}

func (c *Client) markEventSeen(eventID id.EventID) bool {
	c.seenMu.Lock()
	defer c.seenMu.Unlock()
	if _, exists := c.seenSet[eventID]; exists {
		return false
	}
	if len(c.seenQueue) >= maxSeenEventIDs {
		oldest := c.seenQueue[0]
		c.seenQueue = c.seenQueue[1:]
		delete(c.seenSet, oldest)
	}
	c.seenSet[eventID] = struct{}{}
	c.seenQueue = append(c.seenQueue, eventID)
	return true
}

func (c *Client) getSelfUserID() id.UserID {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.selfUserID
}

func (c *Client) logf(format string, args ...any) {
	c.mu.RLock()
	l := c.logger
	c.mu.RUnlock()
	if l != nil {
		l.Printf(format, args...)
	}
}

func truncateUTF8(s string, maxBytes int, suffix string) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes - len(suffix)
	if cut <= 0 {
		return suffix
	}
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + suffix
}

type callbackSyncStore struct {
	mu        sync.Mutex
	filterID  string
	nextBatch string
	onToken   func(string)
}

func (s *callbackSyncStore) SaveFilterID(_ context.Context, _ id.UserID, filterID string) error {
	s.mu.Lock()
	s.filterID = filterID
	s.mu.Unlock()
	return nil
}

func (s *callbackSyncStore) LoadFilterID(_ context.Context, _ id.UserID) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.filterID, nil
}

func (s *callbackSyncStore) SaveNextBatch(_ context.Context, _ id.UserID, nextBatch string) error {
	s.mu.Lock()
	changed := nextBatch != "" && nextBatch != s.nextBatch
	s.nextBatch = nextBatch
	cb := s.onToken
	s.mu.Unlock()
	if changed && cb != nil {
		cb(nextBatch)
	}
	return nil
}

func (s *callbackSyncStore) LoadNextBatch(_ context.Context, _ id.UserID) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nextBatch, nil
}

// EscapeHTML escapes text for org.matrix.custom.html messages.
func EscapeHTML(s string) string {
	return html.EscapeString(s)
}

// FormatBold wraps escaped text in <strong>.
func FormatBold(s string) string {
	return "<strong>" + html.EscapeString(s) + "</strong>"
}

// FormatCode wraps escaped text in <code>.
func FormatCode(s string) string {
	return "<code>" + html.EscapeString(s) + "</code>"
}

// FormatPre wraps escaped text in <pre><code>.
func FormatPre(s string) string {
	return "<pre><code>" + html.EscapeString(s) + "</code></pre>"
}

// FormatDetails renders a collapsible <details> block for org.matrix.custom.html messages.
func FormatDetails(summary, body string) string {
	if strings.TrimSpace(body) == "" {
		return ""
	}
	if strings.TrimSpace(summary) == "" {
		summary = "Details"
	}
	return "<details><summary>" + EscapeHTML(summary) + "</summary>" + FormatPre(body) + "</details>"
}

// FormatLink builds a safe HTML anchor for http/https URLs.
func FormatLink(href, label string) string {
	trimmed := strings.TrimSpace(href)
	lower := strings.ToLower(trimmed)
	if !strings.HasPrefix(lower, "https://") && !strings.HasPrefix(lower, "http://") {
		return html.EscapeString(label)
	}
	return `<a href="` + html.EscapeString(trimmed) + `">` + html.EscapeString(label) + `</a>`
}

func commandMessage(msg *event.MessageEventContent) (body, replyTo string, ok bool) {
	body = msg.Body
	if rel := msg.RelatesTo; rel != nil {
		if rel.Type == event.RelReplace {
			return "", "", false
		}
		replyTo = string(rel.GetReplyTo())
		if replyTo != "" && strings.HasPrefix(body, ">") {
			for strings.HasPrefix(body, ">") {
				_, body, _ = strings.Cut(body, "\n")
			}
			if line, rest, found := strings.Cut(body, "\n"); found && strings.TrimSpace(line) == "" {
				body = rest
			}
		}
	}
	header, _, _ := strings.Cut(body, "\n")
	return body, replyTo, strings.HasPrefix(strings.TrimLeftFunc(header, unicode.IsSpace), "!")
}
