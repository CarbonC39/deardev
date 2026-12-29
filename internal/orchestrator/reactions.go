package orchestrator

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/store"
	"maunium.net/go/mautrix"
)

const reactionTimeout = 10 * time.Second

type reactionCoordinator struct {
	mu              sync.Mutex
	dirty           map[string]bool // Present while a worker owns the target.
	lastRedactError time.Time
}

func (o *Orchestrator) setReaction(ctx context.Context, target, scope, id, emoji string, gen uint64) {
	if o.matrix == nil || target == "" {
		return
	}
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reactionTimeout)
	defer cancel()
	err := o.store.SetMatrixReactionDesired(saveCtx, store.MatrixReaction{
		RoomID: o.matrix.RoomID(), TargetEventID: target, ScopeKind: scope, ScopeID: id,
		DesiredEmoji: emoji, TurnGen: gen,
	})
	if err != nil {
		o.logger.Printf("record Matrix reaction for %s: %v", target, err)
		return
	}
	o.reconcileReaction(ctx, target)
}

// Persisting intent never waits for Matrix I/O. A completion can clear the
// desired emoji while the send is in flight, and the worker will see the change.
func (o *Orchestrator) reconcileReaction(ctx context.Context, target string) {
	c := &o.reactions
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dirty == nil {
		c.dirty = make(map[string]bool)
	}
	if _, running := c.dirty[target]; running {
		c.dirty[target] = true
		return
	}
	c.dirty[target] = false
	o.wg.Go(func() {
		for {
			o.applyReaction(context.WithoutCancel(ctx), target)
			c.mu.Lock()
			if !c.dirty[target] {
				delete(c.dirty, target)
				c.mu.Unlock()
				return
			}
			c.dirty[target] = false
			c.mu.Unlock()
		}
	})
}

func (o *Orchestrator) applyReaction(ctx context.Context, target string) {
	roomID := o.matrix.RoomID()
	for {
		dbCtx, cancel := context.WithTimeout(ctx, reactionTimeout)
		r, err := o.store.GetMatrixReaction(dbCtx, roomID, target)
		cancel()
		if err != nil {
			o.logger.Printf("read Matrix reaction for %s: %v", target, err)
			return
		}

		switch {
		case r.SendTxnID != "":
			if !o.sendPendingReaction(ctx, r) {
				return
			}
		case r.ReactionEventID != "":
			if r.Emoji == r.DesiredEmoji && r.DesiredEmoji != "" {
				return
			}
			if !o.redactReaction(ctx, r) {
				return
			}
		case r.DesiredEmoji != "":
			dbCtx, cancel := context.WithTimeout(ctx, reactionTimeout)
			err := o.store.BeginMatrixReactionSend(dbCtx, r, "deardev-reaction-"+rand.Text())
			cancel()
			if err != nil {
				o.logger.Printf("record Matrix reaction send for %s: %v", target, err)
				return
			}
		default:
			return
		}
	}
}

func (o *Orchestrator) sendPendingReaction(ctx context.Context, r store.MatrixReaction) bool {
	sendCtx, cancel := context.WithTimeout(ctx, reactionTimeout)
	id, err := o.matrix.SendReactionWithTransaction(sendCtx, r.TargetEventID, r.SendingEmoji, r.SendTxnID)
	cancel()
	if err != nil {
		o.logger.Printf("send Matrix reaction for %s: %v", r.TargetEventID, err)
		// A definitive rejection leaves no bot event to recover.
		if errors.Is(err, mautrix.MForbidden) || errors.Is(err, mautrix.MNotFound) {
			o.recordActualReaction(ctx, r, "", "")
		}
		return false
	}
	if id == "" || id == r.TargetEventID {
		o.logger.Printf("Matrix returned an invalid reaction event ID for %s", r.TargetEventID)
		return false
	}
	// Reload desired state after recording the actual event. If completion
	// arrived during the send, the next iteration redacts this bot event.
	return o.recordActualReaction(ctx, r, id, r.SendingEmoji)
}

func (o *Orchestrator) redactReaction(ctx context.Context, r store.MatrixReaction) bool {
	if r.ReactionEventID == "" || r.ReactionEventID == r.TargetEventID {
		o.logger.Printf("invalid bot reaction event ID for %s", r.TargetEventID)
		return false
	}
	redactCtx, cancel := context.WithTimeout(ctx, reactionTimeout)
	err := o.matrix.RedactEvent(redactCtx, r.ReactionEventID, "Reaction status changed")
	cancel()
	if err == nil {
		return o.recordActualReaction(ctx, r, "", "")
	}
	if errors.Is(err, mautrix.MForbidden) {
		c := &o.reactions
		c.mu.Lock()
		defer c.mu.Unlock()
		if time.Since(c.lastRedactError) < time.Minute {
			return false
		}
		c.lastRedactError = time.Now()
	}
	o.logger.Printf("redact Matrix reaction %s: %v", r.ReactionEventID, err)
	return false
}

func (o *Orchestrator) recordActualReaction(ctx context.Context, r store.MatrixReaction, eventID, emoji string) bool {
	saveCtx, cancel := context.WithTimeout(ctx, reactionTimeout)
	defer cancel()
	if err := o.store.SetMatrixReactionActual(saveCtx, r, eventID, emoji); err != nil {
		o.logger.Printf("record Matrix reaction result for %s: %v", r.TargetEventID, err)
		return false
	}
	return true
}

func (o *Orchestrator) recoverPendingReactions(ctx context.Context) error {
	if o.matrix == nil {
		return nil
	}
	pending, err := o.store.ListPendingMatrixReactions(ctx, o.matrix.RoomID())
	if err != nil {
		return fmt.Errorf("read pending Matrix reactions: %w", err)
	}
	for _, r := range pending {
		o.reconcileReaction(ctx, r.TargetEventID)
	}
	return nil
}

type matrixSourceKey struct{}

func withMatrixSource(ctx context.Context, eventID string) context.Context {
	return context.WithValue(ctx, matrixSourceKey{}, eventID)
}

func matrixSource(ctx context.Context) string {
	eventID, _ := ctx.Value(matrixSourceKey{}).(string)
	return eventID
}

// persistTerminalTaskLocked commits the task and its final reaction intents
// before a new execution can reserve the task. The caller holds taskMu.
func (o *Orchestrator) persistTerminalTaskLocked(ctx context.Context, task *store.Task, updateAutoShutdown bool, gen uint64, emoji, rootEmoji string) error {
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reactionTimeout)
	defer cancel()
	if err := o.mergeTaskLocked(saveCtx, task, updateAutoShutdown); err != nil {
		return err
	}
	if o.matrix == nil {
		return o.store.UpsertTask(saveCtx, task)
	}
	targets, err := o.store.UpsertTaskWithMatrixReactions(saveCtx, task, o.matrix.RoomID(), gen, emoji, rootEmoji)
	if err != nil {
		o.logger.Printf("record terminal task and Matrix reactions for %s: %v", task.ID, err)
		return o.store.UpsertTask(saveCtx, task)
	}
	for _, target := range targets {
		o.reconcileReaction(ctx, target)
	}
	return nil
}
