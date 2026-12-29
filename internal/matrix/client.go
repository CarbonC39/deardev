// Package matrix wraps maunium.net/go/mautrix for unencrypted ops rooms
// with bidirectional Thread/reply messaging, reactions, and command parsing.
package matrix

import (
	"context"
	"errors"
	"fmt"
	"html"
	"log"
	"slices"
	"sort"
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

	// Reject stale messages replayed after prolonged daemon downtime.
	defaultStaleCommandAge = 2 * time.Minute
	maxSeenEventIDs        = 512
)

// IncomingMessage represents a filtered inbound message from the configured ops room
// (either a !-prefixed command or a conversational reply inside a thread/reply chain).
type IncomingMessage struct {
	EventID           string
	Sender            string
	Body              string // stripped of Matrix reply fallback `> ...` lines
	ReplyIsFallback   bool
	ReplyToEventID    string
	ThreadRootID      string // m.thread root event ID if inside a thread
	IsCommand         bool
	StructuredCommand *Command
	PollVote          *PollVote
	Stale             bool   // eligible only for conversation routing
	UnsupportedReason string // non-empty for unsupported threaded media/attachments
	Timestamp         time.Time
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

	commandsForbidden sync.Once

	seenMu    sync.Mutex
	seenSet   map[id.EventID]struct{}
	seenQueue []id.EventID
}

// NewClient constructs a Matrix client bound to roomID and a user allowlist.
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

// RoomID returns the configured ops room ID.
func (c *Client) RoomID() string { return string(c.roomID) }

// AllowedUsers returns a sorted deterministic slice of configured allowed Matrix user IDs.
func (c *Client) AllowedUsers() []string {
	users := make([]string, 0, len(c.allowedUsers))
	for u := range c.allowedUsers {
		users = append(users, string(u))
	}
	sort.Strings(users)
	return users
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
	if htmlBody == "" || len(htmlBody) > maxHTMLBodyBytes {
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

// SendInThread sends an m.text message inside a Matrix thread (m.thread) with
// an m.in_reply_to fallback for non-thread clients. If threadRootID is empty,
// it falls back to SendHTML/SendText in the main room.
func (c *Client) SendInThread(ctx context.Context, threadRootID, replyToEventID, plainText, htmlBody string) (string, error) {
	return c.SendInThreadMention(ctx, threadRootID, replyToEventID, plainText, htmlBody, nil)
}

// SendInThreadMention sends an m.text message inside a Matrix thread (m.thread)
// with Matrix spec m.mentions intentional notifications for mentionUserIDs.
// When replyToEventID is empty, m.in_reply_to is set as a synthetic fallback
// pointing at threadRootID with is_falling_back=true; when replyToEventID is
// non-empty, it is treated as an explicit reply with is_falling_back=false.
// If threadRootID is empty, it falls back to sending in the main room while
// still preserving m.mentions. Oversized HTML falls back to plain text without
// dropping thread relations or m.mentions.
func (c *Client) SendInThreadMention(ctx context.Context, threadRootID, replyToEventID, plainText, htmlBody string, mentionUserIDs []string) (string, error) {
	plain := truncateUTF8(plainText, maxPlainBodyBytes, "\n... (truncated)")
	mentions := buildMentions(mentionUserIDs)
	content := &event.MessageEventContent{
		MsgType:  event.MsgText,
		Body:     plain,
		Mentions: mentions,
	}
	if htmlBody != "" && len(htmlBody) <= maxHTMLBodyBytes {
		content.Format = event.FormatHTML
		content.FormattedBody = htmlBody
	}

	rootID := strings.TrimSpace(threadRootID)
	if rootID != "" {
		explicitReply := strings.TrimSpace(replyToEventID)
		fallbackTarget := explicitReply
		isFallingBack := false
		if fallbackTarget == "" {
			fallbackTarget = rootID
			isFallingBack = true
		}
		content.RelatesTo = &event.RelatesTo{
			Type:          event.RelThread,
			EventID:       id.EventID(rootID),
			IsFallingBack: isFallingBack,
			InReplyTo: &event.InReplyTo{
				EventID: id.EventID(fallbackTarget),
			},
		}
	}
	return c.send(ctx, content)
}

func buildMentions(userIDs []string) *event.Mentions {
	if len(userIDs) == 0 {
		return nil
	}
	seen := make(map[id.UserID]struct{}, len(userIDs))
	ids := make([]id.UserID, 0, len(userIDs))
	for _, raw := range userIDs {
		uid := strings.TrimSpace(raw)
		if uid == "" {
			continue
		}
		if !strings.HasPrefix(uid, "@") {
			uid = "@" + uid
		}
		mid := id.UserID(uid)
		if _, exists := seen[mid]; exists {
			continue
		}
		seen[mid] = struct{}{}
		ids = append(ids, mid)
	}
	if len(ids) == 0 {
		return nil
	}
	return &event.Mentions{UserIDs: ids}
}

// SendReaction sends an m.reaction annotation targeting targetEventID.
func (c *Client) SendReaction(ctx context.Context, targetEventID, emoji string) (string, error) {
	return c.SendReactionWithTransaction(ctx, targetEventID, emoji, "")
}

// SendReactionWithTransaction lets a caller recover the event ID after an uncertain send.
func (c *Client) SendReactionWithTransaction(ctx context.Context, targetEventID, emoji, transactionID string) (string, error) {
	if c.roomID == "" {
		return "", errors.New("matrix react: room ID is empty")
	}
	target := strings.TrimSpace(targetEventID)
	key := strings.TrimSpace(emoji)
	if target == "" {
		return "", errors.New("matrix react: target event ID is empty")
	}
	if key == "" {
		return "", errors.New("matrix react: emoji key is empty")
	}
	cli, err := c.sdkClient()
	if err != nil {
		return "", err
	}
	content := &event.ReactionEventContent{
		RelatesTo: event.RelatesTo{
			Type:    event.RelAnnotation,
			EventID: id.EventID(target),
			Key:     key,
		},
	}
	resp, err := cli.SendMessageEvent(ctx, c.roomID, event.EventReaction, content, mautrix.ReqSendEvent{TransactionID: transactionID})
	if err != nil {
		return "", fmt.Errorf("matrix send reaction: %w", err)
	}
	return string(resp.EventID), nil
}

// RedactEvent removes an event from the configured room.
func (c *Client) RedactEvent(ctx context.Context, eventID, reason string) error {
	if c.roomID == "" || strings.TrimSpace(eventID) == "" {
		return errors.New("matrix redact: room and event IDs are required")
	}
	cli, err := c.sdkClient()
	if err != nil {
		return err
	}
	_, err = cli.RedactEvent(ctx, c.roomID, id.EventID(eventID), mautrix.ReqRedact{
		Reason: reason, TxnID: "deardev-redact-" + eventID,
	})
	if err != nil && !errors.Is(err, mautrix.MNotFound) {
		return fmt.Errorf("matrix redact event: %w", err)
	}
	return nil
}

type sendTransactionKey struct{}

// WithSendTransaction allows a reply to be retried after an uncertain send.
func WithSendTransaction(ctx context.Context, transactionID string) context.Context {
	return context.WithValue(ctx, sendTransactionKey{}, transactionID)
}

func (c *Client) send(ctx context.Context, content *event.MessageEventContent) (string, error) {
	if c.roomID == "" {
		return "", errors.New("matrix send: room ID is empty")
	}
	cli, err := c.sdkClient()
	if err != nil {
		return "", err
	}
	txn, _ := ctx.Value(sendTransactionKey{}).(string)
	resp, err := cli.SendMessageEvent(ctx, c.roomID, event.EventMessage, content, mautrix.ReqSendEvent{TransactionID: txn})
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
				Types: []event.Type{event.EventMessage, event.EventEncrypted, event.EventUnstablePollResponse},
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
// room history is never replayed. Both !-prefixed commands and non-command messages
// inside a thread or reply chain are dispatched; edits, self messages, unauthorized
// senders, unthreaded root chatter, and stale events are ignored.
func (c *Client) RunSyncLoop(
	ctx context.Context,
	sinceToken string,
	onToken func(nextBatch string),
	onMessage func(ctx context.Context, msg IncomingMessage),
) error {
	return c.runSyncLoopWithCallbacks(ctx, sinceToken, onToken, onMessage, false)
}

// RunSyncLoopWithStaleReplies marks old threaded messages as stale so the
// caller can handle them according to the conversation's delivery rules.
func (c *Client) RunSyncLoopWithStaleReplies(
	ctx context.Context,
	sinceToken string,
	onToken func(nextBatch string),
	onMessage func(ctx context.Context, msg IncomingMessage),
) error {
	return c.runSyncLoopWithCallbacks(ctx, sinceToken, onToken, onMessage, true)
}

// RunSyncLoopWithHandoff dispatches stale replies and advances the cursor only
// once the caller has successfully handled the response's events.
func (c *Client) RunSyncLoopWithHandoff(
	ctx context.Context,
	sinceToken string,
	onToken func(nextBatch string) error,
	onMessage func(ctx context.Context, msg IncomingMessage) error,
) error {
	return c.runSyncLoop(ctx, sinceToken, onToken, onMessage, true)
}

func (c *Client) runSyncLoopWithCallbacks(
	ctx context.Context,
	sinceToken string,
	onToken func(string),
	onMessage func(context.Context, IncomingMessage),
	allowStaleReplies bool,
) error {
	return c.runSyncLoop(ctx, sinceToken, func(nextBatch string) error {
		if onToken != nil {
			onToken(nextBatch)
		}
		return nil
	}, func(ctx context.Context, msg IncomingMessage) error {
		if onMessage != nil {
			onMessage(ctx, msg)
		}
		return nil
	}, allowStaleReplies)
}

func (c *Client) runSyncLoop(
	ctx context.Context,
	sinceToken string,
	onToken func(nextBatch string) error,
	onMessage func(ctx context.Context, msg IncomingMessage) error,
	allowStaleReplies bool,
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

	syncer := mautrix.NewDefaultSyncer()
	syncer.FilterJSON = roomFilter
	const structuredKey = "org.matrix.msc4391.command"
	defaultParseErrorHandler := syncer.ParseErrorHandler
	syncer.ParseErrorHandler = func(evt *event.Event, err error) bool {
		if evt.Type == event.EventMessage {
			if _, structured := evt.Content.Raw[structuredKey]; structured {
				// Keep any parsed relation and mentions for routing a malformed
				// invocation, but prevent partial input from executing a command.
				evt.Content.AsMessage().MSC4391BotCommand = &event.MSC4391BotCommandInput{}
				return true
			}
		}
		return defaultParseErrorHandler(evt, err)
	}

	var handoffErr error
	dispatch := func(evCtx context.Context, evt *event.Event) {
		if handoffErr != nil || onMessage == nil || evt == nil {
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
		if evt.ID != "" && c.eventSeen(evt.ID) {
			return
		}
		var parsed IncomingMessage
		if evt.Type == event.EventUnstablePollResponse {
			response, ok := evt.Content.Parsed.(*event.PollResponseEventContent)
			if !ok || response.RelatesTo.Type != event.RelReference || response.RelatesTo.EventID == "" || evt.ID == "" {
				return
			}
			parsed.PollVote = &PollVote{PollEventID: string(response.RelatesTo.EventID), Answers: response.Response.Answers}
		} else {
			var ok bool
			content := evt.Content.AsMessage()
			if _, structured := evt.Content.Raw[structuredKey]; structured && content.MSC4391BotCommand == nil {
				content.MSC4391BotCommand = &event.MSC4391BotCommandInput{}
			}
			parsed, ok = parseIncomingEvent(content, c.getSelfUserID())
			if !ok {
				return
			}
		}

		var ts time.Time
		if evt.Timestamp > 0 {
			ts = time.UnixMilli(evt.Timestamp).UTC()
			if c.staleAge > 0 && c.now().Sub(ts) > c.staleAge {
				if !allowStaleReplies || (!parsed.IsCommand && parsed.PollVote == nil && parsed.ThreadRootID == "" && parsed.ReplyToEventID == "") {
					c.logf("ignoring stale Matrix message %s from %s (%s old)", evt.ID, evt.Sender, c.now().Sub(ts).Round(time.Second))
					return
				}
				parsed.Stale = true
			}
		}

		parsed.EventID = string(evt.ID)
		parsed.Sender = string(evt.Sender)
		parsed.Timestamp = ts
		handoffErr = onMessage(evCtx, parsed)
		if handoffErr == nil && evt.ID != "" {
			c.markEventSeen(evt.ID)
		}
	}
	syncer.OnEventType(event.EventUnstablePollResponse, dispatch)
	cli.Syncer = &cursorSyncer{
		DefaultSyncer: syncer,
		backfill: func(ctx context.Context, resp *mautrix.RespSync, since string) error {
			return c.backfillTimeline(ctx, cli, resp, since, roomFilter.Room.Timeline)
		},
		commit: func(nextBatch, since string) error {
			if handoffErr != nil {
				return handoffErr
			}
			if onToken != nil && nextBatch != "" && nextBatch != since {
				return onToken(nextBatch)
			}
			return nil
		},
	}

	// Cold start skips historical room messages. Poll votes use a durable
	// prompt ID, so hand them off even in the initial batch for newly posted polls.
	if sinceToken == "" {
		resp, err := cli.SyncRequest(ctx, 0, "", filterID, false, event.PresenceOffline)
		if err != nil {
			return fmt.Errorf("matrix initial sync: %w", err)
		}
		if err := cli.Syncer.ProcessResponse(ctx, resp, ""); err != nil {
			return err
		}
		sinceToken = resp.NextBatch
	}

	syncer.OnEventType(event.EventMessage, dispatch)
	syncer.OnEventType(event.EventEncrypted, func(_ context.Context, evt *event.Event) {
		if evt != nil && evt.RoomID == c.roomID {
			c.logf("warning: received encrypted Matrix event %s in %s; deardev requires an unencrypted ops room", evt.ID, evt.RoomID)
		}
	})
	syncStore := mautrix.NewMemorySyncStore()
	syncStore.Filters[cli.UserID] = filterID
	syncStore.NextBatch[cli.UserID] = sinceToken
	cli.Store = syncStore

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

func (c *Client) eventSeen(eventID id.EventID) bool {
	c.seenMu.Lock()
	defer c.seenMu.Unlock()
	_, seen := c.seenSet[eventID]
	return seen
}

func (c *Client) markEventSeen(eventID id.EventID) {
	c.seenMu.Lock()
	defer c.seenMu.Unlock()
	if _, exists := c.seenSet[eventID]; exists {
		return
	}
	if len(c.seenQueue) >= maxSeenEventIDs {
		oldest := c.seenQueue[0]
		c.seenQueue = c.seenQueue[1:]
		delete(c.seenSet, oldest)
	}
	c.seenSet[eventID] = struct{}{}
	c.seenQueue = append(c.seenQueue, eventID)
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

// The SDK saves its in-memory cursor before ProcessResponse. Persist only
// after the default syncer has finished calling the event handlers.
type cursorSyncer struct {
	*mautrix.DefaultSyncer
	commit   func(nextBatch, since string) error
	backfill func(context.Context, *mautrix.RespSync, string) error
}

func (s *cursorSyncer) ProcessResponse(ctx context.Context, resp *mautrix.RespSync, since string) error {
	if s.backfill != nil {
		if err := s.backfill(ctx, resp, since); err != nil {
			return err
		}
	}
	if err := s.DefaultSyncer.ProcessResponse(ctx, resp, since); err != nil {
		return err
	}
	return s.commit(resp.NextBatch, since)
}

// Backward pagination starts just before the limited timeline and stops at the
// previous sync token. Empty pages can still have a continuation token.
func (c *Client) backfillTimeline(ctx context.Context, cli *mautrix.Client, resp *mautrix.RespSync, since string, filter *mautrix.FilterPart) error {
	room := resp.Rooms.Join[c.roomID]
	if since == "" || room == nil || !room.Timeline.Limited {
		return nil
	}
	from := room.Timeline.PrevBatch
	if from == "" {
		return errors.New("limited Matrix timeline has no pagination token")
	}
	var history []*event.Event
	visited := make(map[string]bool)
	for from != since {
		if visited[from] {
			return errors.New("Matrix timeline pagination repeated a token")
		}
		visited[from] = true
		page, err := cli.Messages(ctx, c.roomID, from, since, mautrix.DirectionBackward, filter, 100)
		if err != nil {
			return fmt.Errorf("backfill limited Matrix timeline: %w", err)
		}
		history = append(history, page.Chunk...)
		if page.End == "" {
			break
		}
		from = page.End
	}
	// Pagination is newest first. Prefer the /sync copy for overlapping events.
	seen := make(map[id.EventID]bool)
	for _, ev := range room.Timeline.Events {
		if ev != nil && ev.ID != "" {
			seen[ev.ID] = true
		}
	}
	events := make([]*event.Event, 0, len(history)+len(room.Timeline.Events))
	slices.Reverse(history)
	for _, ev := range history {
		if ev != nil && ev.ID != "" && !seen[ev.ID] {
			events = append(events, ev)
			seen[ev.ID] = true
		}
	}
	room.Timeline.Events = append(events, room.Timeline.Events...)
	return nil
}

// FormatMention returns plain-text and Matrix pill HTML representations of a user mention.
func FormatMention(userID string) (plain string, htmlBody string) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return "", ""
	}
	if !strings.HasPrefix(uid, "@") {
		uid = "@" + uid
	}
	escaped := html.EscapeString(uid)
	return uid, `<a href="https://matrix.to/#/` + escaped + `">` + escaped + `</a>`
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

func parseIncomingEvent(msg *event.MessageEventContent, self id.UserID) (IncomingMessage, bool) {
	if msg == nil {
		return IncomingMessage{}, false
	}
	var structured *Command
	if input := msg.MSC4391BotCommand; input != nil {
		if self == "" || (msg.Mentions != nil && len(msg.Mentions.UserIDs) > 0 && !msg.Mentions.Has(self)) {
			return IncomingMessage{}, false
		}
		cmd := parseStructuredCommand(input)
		if commandRequiresMention(cmd.Kind) && (msg.Mentions == nil || !msg.Mentions.Has(self)) {
			cmd = unknownCmd(cmd.Raw, "Mention this bot to use "+cmd.Raw+".")
		}
		structured = &cmd
	}

	body := msg.Body
	var replyTo, threadRoot string

	if rel := msg.RelatesTo; rel != nil {
		if rel.Type == event.RelReplace {
			return IncomingMessage{
				ReplyToEventID:    string(rel.EventID),
				UnsupportedReason: "Message edits are unsupported here. Please send a new message.",
			}, rel.EventID != ""
		}
		threadRoot = string(rel.GetThreadParent())
		replyTo = string(rel.GetReplyTo())
		if replyTo != "" {
			body = stripReplyFallback(body)
		}
	}

	if structured == nil && msg.MsgType != "" && msg.MsgType != event.MsgText {
		if threadRoot == "" && replyTo == "" {
			return IncomingMessage{}, false
		}
		return IncomingMessage{
			ReplyToEventID:    replyTo,
			ReplyIsFallback:   replyTo != "" && threadRoot != "" && msg.RelatesTo.IsFallingBack,
			ThreadRootID:      threadRoot,
			UnsupportedReason: "Only text messages are supported here; please send plain text or a link.",
		}, true
	}

	isCmd := structured != nil || startsWithCommand(body)
	if !isCmd && threadRoot == "" && replyTo == "" {
		return IncomingMessage{}, false
	}

	return IncomingMessage{
		Body:              body,
		ReplyToEventID:    replyTo,
		ReplyIsFallback:   replyTo != "" && threadRoot != "" && msg.RelatesTo.IsFallingBack,
		ThreadRootID:      threadRoot,
		IsCommand:         isCmd,
		StructuredCommand: structured,
	}, true
}

func stripReplyFallback(body string) string {
	if !strings.HasPrefix(body, ">") {
		return body
	}
	for strings.HasPrefix(body, ">") {
		_, body, _ = strings.Cut(body, "\n")
	}
	if line, rest, found := strings.Cut(body, "\n"); found && strings.TrimSpace(line) == "" {
		body = rest
	}
	return body
}

func startsWithCommand(body string) bool {
	for _, line := range strings.Split(body, "\n") {
		trimmed := strings.TrimLeftFunc(line, unicode.IsSpace)
		if trimmed == "" {
			continue
		}
		return strings.HasPrefix(trimmed, "!")
	}
	return false
}
