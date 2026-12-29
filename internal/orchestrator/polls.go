package orchestrator

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

const maxPollQuestionRunes = 160

// postPoll runs under mxGate so sync cannot route an answer before the prompt
// and its reply reference are saved and the agent is ready for the answer.
func (o *Orchestrator) postPoll(ctx context.Context, p store.MXPrompt, refKind string, mentions []string) (string, error) {
	o.power.NotifyActivity()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	question := strings.TrimSpace(p.Question)
	html := matrix.RenderMarkdownHTML(question)
	if utf8.RuneCountInString(question) > maxPollQuestionRunes ||
		strings.ContainsAny(question, "\n\r") || html != "<p>"+matrix.EscapeHTML(question)+"</p>" {
		plain := question + "\n\n" + matrix.PollReplyHint
		html += "<p><em>" + matrix.EscapeHTML(matrix.PollReplyHint) + "</em></p>"
		var err error
		p.CardID, err = o.matrix.SendInThread(ctx, p.ThreadID, "", plain, html)
		if err != nil {
			return "", err
		}
		question = "Which option do you choose?"
	}
	eventID, err := o.matrix.SendPollStart(ctx, p.ThreadID, question, p.Options, mentions)
	if err != nil {
		return "", err
	}
	if eventID == "" {
		return "", errors.New("Matrix returned no poll event ID")
	}

	saveCtx, cancelSave := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancelSave()
	p.EventID, p.RoomID = eventID, o.matrix.RoomID()
	if err := o.store.CreateMXPrompt(saveCtx, p, refKind); err != nil {
		o.wg.Go(func() {
			endCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if err := o.matrix.SendPollEnd(endCtx, eventID, "Poll closed. The question could not be saved."); err != nil {
				o.logger.Printf("close unsaved Matrix poll %s: %v", eventID, err)
			}
		})
		return "", err
	}
	o.power.NotifyActivity()
	if p.ScopeID != "" {
		o.schedulePollEnds()
	}
	return eventID, nil
}

func pollSelection(options, answers []string) string {
	if len(answers) > 0 {
		for i, option := range options {
			if answers[0] == matrix.PollOptionID(i) {
				return option
			}
		}
	}
	return ""
}

func (o *Orchestrator) handlePollVote(ctx context.Context, msg matrix.IncomingMessage) error {
	if o.matrix == nil || msg.EventID == "" || len(msg.PollVote.Answers) == 0 {
		return nil
	}
	if err := o.lockMX(ctx); err != nil {
		return err
	}
	defer o.unlockMX()

	p, err := o.store.GetMXPrompt(ctx, msg.PollVote.PollEventID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if p.RoomID != o.matrix.RoomID() {
		return nil
	}
	if p.AnswerEventID == msg.EventID {
		return o.replayPollAnswer(ctx, p, msg.EventID)
	}
	if msg.Stale || p.Status != "open" {
		return o.sendCommandReaction(ctx, msg.EventID, "❌")
	}
	answer := pollSelection(p.Options, msg.PollVote.Answers)
	if answer == "" {
		return nil
	}

	var waiter *mxWaiter
	if p.ScopeKind == "mx" {
		waiter = o.activeMXWaiter(p.EventID)
	}
	if p.ScopeKind == "mx" && waiter == nil {
		if err := o.closePoll(ctx, p.EventID, "the question expired"); err != nil {
			return err
		}
		return o.sendCommandReaction(ctx, msg.EventID, "❌")
	}

	_, err = o.acceptPollAnswer(ctx, p, answer, msg.EventID, waiter)
	return err
}

func (o *Orchestrator) handleTaskPollText(ctx context.Context, task *store.Task, msg matrix.IncomingMessage) (bool, error) {
	if o.matrix == nil || msg.EventID == "" || strings.TrimSpace(msg.Body) == "" {
		return false, nil
	}
	if err := o.lockMX(ctx); err != nil {
		return false, err
	}
	defer o.unlockMX()

	roomID := o.matrix.RoomID()
	p, err := o.store.FindMXPromptByAnswerEvent(ctx, roomID, msg.EventID)
	if err == nil {
		return true, o.replayPollAnswer(ctx, p, msg.EventID)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}

	// Explicit replies to a different message are regular task guidance.
	if msg.ReplyToEventID != "" && !msg.ReplyIsFallback && msg.ReplyToEventID != task.MatrixThreadID {
		p, err = o.store.GetMXPrompt(ctx, msg.ReplyToEventID)
	} else {
		p, err = o.store.FindOpenMXPromptByScope(ctx, roomID, "task", task.ID)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if p.RoomID != roomID || p.ScopeKind != "task" || p.ScopeID != task.ID ||
		(msg.ThreadRootID != "" && msg.ThreadRootID != p.ThreadID) {
		return false, nil
	}
	if p.Status != "open" {
		o.react(ctx, msg.EventID, "❌")
		return true, nil
	}
	_, err = o.acceptPollAnswer(ctx, p, msg.Body, msg.EventID, nil)
	return true, err
}

// acceptPollAnswer is shared by text replies and votes. The store arbitrates
// competing answers and records the winner before any delivery occurs.
func (o *Orchestrator) acceptPollAnswer(ctx context.Context, p *store.MXPrompt, answer, eventID string, waiter *mxWaiter) (bool, error) {
	claimed, err := o.store.ClaimMXPromptAnswer(ctx, p.EventID, answer, eventID)
	if err != nil || !claimed {
		return false, err
	}
	p.Status, p.Answer, p.AnswerEventID = "answered", answer, eventID
	return true, o.deliverPollAnswer(ctx, p, waiter)
}

func (o *Orchestrator) replayPollAnswer(ctx context.Context, p *store.MXPrompt, eventID string) error {
	if p.Status == "answered" && p.AnswerEventID == eventID && p.DeliveryStatus == "" {
		return o.deliverPollAnswer(ctx, p, o.activeMXWaiter(p.EventID))
	}
	return nil
}

func (o *Orchestrator) deliverPollAnswer(ctx context.Context, p *store.MXPrompt, waiter *mxWaiter) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()

	var deliveryErr error
	if p.ScopeKind == "task" {
		// A retry can observe a previously committed live injection. Queued
		// supplements are also deduplicated by their source Matrix event ID.
		reaction, err := o.store.GetMatrixReaction(ctx, p.RoomID, p.AnswerEventID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		generation, err := o.store.TaskPromptGeneration(ctx, p.ScopeID)
		if err != nil {
			return err
		}
		if generation != p.Generation {
			deliveryErr = errors.New("the task has started a fresh session")
		} else if reaction.ScopeID != p.ScopeID || (reaction.DesiredEmoji != "👀" && reaction.Emoji != "👀") {
			queued, err := o.store.HasMatrixSupplement(ctx, p.ScopeID, p.AnswerEventID)
			if err != nil {
				return err
			}
			_, deliveryErr = o.AppendTask(withMatrixSource(ctx, p.AnswerEventID), p.ScopeID,
				ipc.SupplementRequest{Content: p.Answer, AfterTurn: queued})
		}
	} else if waiter != nil {
		o.power.NotifyActivity()
		if p.ScopeID != "" {
			if err := o.store.UpdateMXConnectionStatus(ctx, p.ScopeID, store.MXStatusUpdate{State: "running"}); err != nil {
				o.logger.Printf("update Matrix connection after poll answer: %v", err)
			}
		}
		waiter.answer <- p.Answer
		o.mxWaiters.Delete(p.EventID)
	} else {
		deliveryErr = errors.New("the Matrix question no longer has an active waiter")
	}

	status := "delivered"
	if deliveryErr != nil {
		status = "failed"
		o.logger.Printf("deliver Matrix poll answer %s: %v", p.AnswerEventID, deliveryErr)
	}
	if err := o.store.MarkMXPromptDelivery(ctx, p.EventID, status); err != nil {
		return err
	}
	o.schedulePollEnds()
	if deliveryErr != nil {
		o.react(ctx, p.AnswerEventID, "❌")
	} else if p.ScopeKind == "mx" {
		o.react(ctx, p.AnswerEventID, "✅")
	}
	return nil
}

func (o *Orchestrator) closePoll(ctx context.Context, eventID, reason string) error {
	closed, err := o.store.CloseMXPrompt(ctx, eventID, reason)
	if closed {
		o.schedulePollEnds()
	}
	return err
}

func (o *Orchestrator) closeScopePoll(ctx context.Context, kind, scopeID, reason string) error {
	if o.matrix == nil {
		return nil
	}
	closed, err := o.store.CloseMXPromptByScope(ctx, o.matrix.RoomID(), kind, scopeID, reason)
	if closed {
		o.schedulePollEnds()
	}
	return err
}

func (o *Orchestrator) schedulePollEnds() {
	o.wg.Go(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := o.sendPendingPollEnds(ctx); err != nil {
			o.logger.Printf("send Matrix poll closure: %v", err)
		}
	})
}

func (o *Orchestrator) sendPendingPollEnds(ctx context.Context) error {
	if o.matrix == nil {
		return nil
	}
	o.pollEndMu.Lock()
	defer o.pollEndMu.Unlock()
	prompts, err := o.store.ListPendingPollEnds(ctx, o.matrix.RoomID())
	if err != nil {
		return err
	}
	var failures []error
	for _, p := range prompts {
		summary := "Poll closed."
		switch {
		case p.DeliveryStatus == "delivered":
			summary = "Poll answered: " + p.Answer
		case p.DeliveryStatus == "failed":
			summary = "Poll closed. The answer could not be delivered."
		case p.CloseReason != "":
			summary = fmt.Sprintf("Poll closed because %s.", p.CloseReason)
		}
		sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := o.matrix.SendPollEnd(sendCtx, p.EventID, summary)
		cancel()
		if err == nil {
			err = o.store.MarkMXPromptEndSent(ctx, p.EventID)
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", p.EventID, err))
		}
	}
	return errors.Join(failures...)
}

func (o *Orchestrator) recoverPendingPolls(ctx context.Context) error {
	if o.matrix == nil {
		return nil
	}
	roomID := o.matrix.RoomID()
	if err := o.store.ResetMXWaitingStates(ctx, roomID); err != nil {
		return err
	}
	orphaned, err := o.store.ListOpenStandalonePrompts(ctx, roomID)
	if err != nil {
		return err
	}
	for _, p := range orphaned {
		if _, err := o.store.CloseMXPrompt(ctx, p.EventID, "the daemon restarted"); err != nil {
			return err
		}
	}

	answers, err := o.store.ListUndeliveredMXPromptAnswers(ctx, roomID)
	if err != nil {
		return err
	}
	for _, p := range answers {
		if err := o.deliverPollAnswer(ctx, p, nil); err != nil {
			return err
		}
	}
	o.schedulePollEnds()
	return nil
}
