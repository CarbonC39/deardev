package matrix

import (
	"context"
	"fmt"
	"strings"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const PollReplyHint = "Your first vote submits immediately. You can also reply with text in the thread."

// Leave room for twenty labels in both the poll and the fallback, including
// worst-case JSON escaping, within the Matrix event size limit.
const maxPollOptionBytes = 220

type PollStartContent struct {
	RelatesTo            *event.RelatesTo `json:"m.relates_to,omitempty"`
	Mentions             *event.Mentions  `json:"m.mentions,omitempty"`
	OrgMatrixMSC1767Text string           `json:"org.matrix.msc1767.text"`
	PollStart            event.PollStart  `json:"org.matrix.msc3381.poll.start"`
}

type PollEndContent struct {
	RelatesTo               event.RelatesTo `json:"m.relates_to"`
	OrgMatrixMSC3381PollEnd struct{}        `json:"org.matrix.msc3381.poll.end"`
	OrgMatrixMSC1767Text    string          `json:"org.matrix.msc1767.text"`
}

type PollVote struct {
	PollEventID string
	Answers     []string
}

func PollOptionID(index int) string {
	return fmt.Sprintf("opt-%d", index+1)
}

func (c *Client) SendPollStart(ctx context.Context, threadID, question string, options, mentionUsers []string) (string, error) {
	question = truncateUTF8(question, 640, "…")
	var fallback strings.Builder
	fallback.WriteString(question)
	poll := PollStartContent{
		Mentions: buildMentions(mentionUsers),
		PollStart: event.PollStart{
			Kind:          "org.matrix.msc3381.poll.disclosed",
			MaxSelections: 1,
			Question:      event.MSC1767Message{Text: question},
		},
	}
	if threadID != "" {
		poll.RelatesTo = &event.RelatesTo{
			Type: event.RelThread, EventID: id.EventID(threadID), IsFallingBack: true,
			InReplyTo: &event.InReplyTo{EventID: id.EventID(threadID)},
		}
	}
	for i, option := range options {
		label := truncateUTF8(option, maxPollOptionBytes, "…")
		poll.PollStart.Answers = append(poll.PollStart.Answers, event.PollOption{
			ID: PollOptionID(i), MSC1767Message: event.MSC1767Message{Text: label},
		})
		fmt.Fprintf(&fallback, "\n%d. %s", i+1, label)
	}
	fallback.WriteString("\n\n" + PollReplyHint)
	poll.OrgMatrixMSC1767Text = fallback.String()

	cli, err := c.sdkClient()
	if err != nil {
		return "", err
	}
	resp, err := cli.SendMessageEvent(ctx, c.roomID, event.EventUnstablePollStart, &poll)
	if err != nil {
		return "", err
	}
	return string(resp.EventID), nil
}

func (c *Client) SendPollEnd(ctx context.Context, pollEventID, summary string) error {
	cli, err := c.sdkClient()
	if err != nil {
		return err
	}
	_, err = cli.SendMessageEvent(ctx, c.roomID, event.EventUnstablePollEnd, PollEndContent{
		RelatesTo:            event.RelatesTo{Type: event.RelReference, EventID: id.EventID(pollEventID)},
		OrgMatrixMSC1767Text: truncateUTF8(summary, maxPlainBodyBytes, "…"),
	}, mautrix.ReqSendEvent{TransactionID: "deardev-poll-end-" + pollEventID})
	return err
}
