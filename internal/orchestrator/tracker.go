package orchestrator

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"sync"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/runner"
)

type taskTracker struct {
	mu sync.Mutex
	// claimMu serializes committed claims with tracker announcements.
	claimMu sync.Mutex
	nextGen uint64
	entries map[string]*activeExecution
	writers map[string]supplementWriters
}

type supplementWriters struct {
	count    int
	handoffs int
	done     chan struct{}
}

type taskPhase uint8

const (
	phaseReserving taskPhase = iota
	phaseQueued
	phaseRunning
	phaseFinishing
	phaseCleaning
)

type activeExecution struct {
	gen             uint64
	claimedSupIDs   map[int64]struct{}
	phase           taskPhase
	ready           chan struct{}
	queuedCancel    context.CancelFunc
	proc            *runner.RunningProcess
	runner          runner.Runner
	stopRequested   bool
	steerPending    map[int64]struct{}
	agentShutdown   *uint64
	autoShutdownGen *uint64
	supplementSeq   uint64
	taskToken       string
	turnOpen        bool
	turnCtx         context.Context
	turnCancel      context.CancelFunc
	terminalMu      sync.Mutex
	tools           sync.WaitGroup
	asked           bool
	question        string
	doneSent        bool
	sentUpdate      bool
}

func (tr *taskTracker) reserve(id string, phase taskPhase) *activeExecution {
	if tr.entries == nil {
		tr.entries = make(map[string]*activeExecution)
	}
	tr.nextGen++
	ex := &activeExecution{phase: phase, gen: tr.nextGen}
	if phase == phaseReserving {
		ex.ready = make(chan struct{})
	}
	tr.entries[id] = ex
	return ex
}

func (tr *taskTracker) ReserveRun(id string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.entries[id] != nil {
		return false
	}
	tr.reserve(id, phaseReserving)
	return true
}

func (tr *taskTracker) ReserveClean(id string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.entries[id] != nil || tr.writers[id].count != 0 {
		return false
	}
	tr.reserve(id, phaseCleaning)
	return true
}

func (tr *taskTracker) release(id string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex := tr.entries[id]; ex != nil && ex.phase == phaseReserving {
		close(ex.ready)
	}
	delete(tr.entries, id)
}

func (tr *taskTracker) busy(id string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.entries[id] != nil
}

func (tr *taskTracker) beginSupplement(id string, live bool) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex := tr.entries[id]; ex != nil && ex.phase == phaseCleaning {
		return false
	}
	if tr.writers == nil {
		tr.writers = make(map[string]supplementWriters)
	}
	writers := tr.writers[id]
	writers.count++
	if !live {
		if writers.handoffs == 0 {
			writers.done = make(chan struct{})
		}
		writers.handoffs++
	}
	tr.writers[id] = writers
	return true
}

func (tr *taskTracker) endSupplement(id string, live bool) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	writers := tr.writers[id]
	writers.count--
	if !live {
		writers.handoffs--
		if writers.handoffs == 0 {
			close(writers.done)
		}
	}
	if writers.count == 0 {
		delete(tr.writers, id)
	} else {
		tr.writers[id] = writers
	}
}

// Announce a committed supplement. Wait for an unsettled reservation to
// launch or release before assigning responsibility for the persisted row.
func (tr *taskTracker) announceSupplement(id string, supID int64, interrupt bool) (launch bool, ready <-chan struct{}, proc *runner.RunningProcess) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex := tr.entries[id]
	if ex == nil {
		tr.reserve(id, phaseReserving)
		return true, nil, nil
	}
	if ex.phase == phaseReserving {
		return false, ex.ready, nil
	}
	if _, claimed := ex.claimedSupIDs[supID]; claimed {
		return false, nil, nil
	}
	ex.supplementSeq++
	if interrupt && ex.phase == phaseRunning {
		if ex.steerPending == nil {
			ex.steerPending = make(map[int64]struct{})
		}
		ex.steerPending[supID] = struct{}{}
		tr.cancelTurn(ex)
		proc = ex.proc
	}
	return false, nil, proc
}

func (tr *taskTracker) queue(id string, cancel context.CancelFunc) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex := tr.entries[id]
	ex.phase, ex.queuedCancel = phaseQueued, cancel
	close(ex.ready)
	return ex.stopRequested
}

func (tr *taskTracker) start(id string) *activeExecution {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex := tr.entries[id]
	ex.phase, ex.queuedCancel = phaseRunning, nil
	return ex
}

func (tr *taskTracker) liveSnapshot(id string) (uint64, runner.Runner, *runner.RunningProcess) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex := tr.entries[id]; ex != nil && ex.phase == phaseRunning {
		return ex.gen, ex.runner, ex.proc
	}
	return 0, nil, nil
}
func (tr *taskTracker) admitLive(id string, gen uint64, expected *runner.RunningProcess, admit func()) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex := tr.entries[id]
	if ex == nil || ex.gen != gen || ex.phase != phaseRunning || ex.proc != expected || ex.stopRequested {
		return false
	}
	admit()
	return true
}

func (tr *taskTracker) executionGen(id string) uint64 {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex := tr.entries[id]; ex != nil {
		return ex.gen
	}
	return 0
}

func (tr *taskTracker) endExecution(id string, finish func(uint64)) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var gen uint64
	if ex := tr.entries[id]; ex != nil {
		ex.phase = phaseFinishing
		gen = ex.gen
	}
	finish(gen)
}

func (tr *taskTracker) hasActiveExecution(id string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex := tr.entries[id]
	if ex == nil {
		return false
	}
	switch ex.phase {
	case phaseQueued, phaseRunning, phaseFinishing:
		return true
	default:
		return false
	}
}
func (tr *taskTracker) recordClaimedSupplements(ex *activeExecution, ids []int64) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex.claimedSupIDs == nil {
		ex.claimedSupIDs = make(map[int64]struct{})
	}
	for _, id := range ids {
		ex.claimedSupIDs[id] = struct{}{}
		delete(ex.steerPending, id)
	}
}

type stopSignal struct {
	cancel context.CancelFunc
	proc   *runner.RunningProcess
}

func (tr *taskTracker) requestStop(id string) (stopSignal, bool, bool) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex := tr.entries[id]; ex != nil {
		if ex.phase == phaseCleaning {
			return stopSignal{}, false, false
		}
		ex.stopRequested = true
		tr.cancelTurn(ex)
		return stopSignal{ex.queuedCancel, ex.proc}, true, false
	}
	if tr.writers[id].count != 0 {
		return stopSignal{}, false, false
	}
	// Serialize an orphaned queued row's repair with new dispatches.
	tr.reserve(id, phaseCleaning)
	return stopSignal{}, false, true
}

func (tr *taskTracker) stopAll() []stopSignal {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var signals []stopSignal
	for _, ex := range tr.entries {
		if ex.phase != phaseCleaning {
			ex.stopRequested = true
			tr.cancelTurn(ex)
			signals = append(signals, stopSignal{ex.queuedCancel, ex.proc})
		}
	}
	return signals
}

func (tr *taskTracker) armShutdown(id, token string, gen uint64) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex, ok := tr.toolExecution(id, token)
	if !ok {
		return false
	}
	ex.agentShutdown = &gen
	return true
}

func (tr *taskTracker) clearShutdownIntents() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	for _, ex := range tr.entries {
		ex.agentShutdown = nil
		ex.autoShutdownGen = nil
	}
}

func (tr *taskTracker) beginCheckSupplements(ex *activeExecution) uint64 {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return ex.supplementSeq
}

// The same sequence must survive the empty claim and final task write.
// A writer that announces after deletion owns the next reservation instead.
func (tr *taskTracker) checkCompletion(id string, ex *activeExecution, seq uint64, finish func() error) (stopping, retry bool, pending <-chan struct{}, err error) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex.stopRequested {
		return true, false, nil, nil
	}
	if ex.supplementSeq != seq {
		ex.phase = phaseRunning
		return false, true, nil, nil
	}
	if finish != nil {
		// A row can already have been claimed before its writer announces it.
		// Keep ownership until that handoff finishes to avoid an empty restart.
		if writers := tr.writers[id]; writers.handoffs != 0 {
			return false, false, writers.done, nil
		}
		if err := finish(); err != nil {
			return false, false, nil, err
		}
		delete(tr.entries, id)
	} else {
		ex.phase = phaseFinishing
	}
	return false, false, nil, nil
}

func (tr *taskTracker) setAutoShutdown(id string, gen uint64) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.entries[id].autoShutdownGen = &gen
}

func (tr *taskTracker) stopping(ex *activeExecution) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return ex.stopRequested
}

func (tr *taskTracker) publishProcess(ex *activeExecution, proc *runner.RunningProcess, r runner.Runner) (stop, steer bool) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex.proc, ex.runner = proc, r
	return ex.stopRequested, len(ex.steerPending) != 0
}

func (tr *taskTracker) clearProcess(ex *activeExecution) (stop, steer bool) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex.proc = nil
	steer = len(ex.steerPending) != 0
	ex.steerPending = nil
	return ex.stopRequested, steer
}

func (tr *taskTracker) shutdownIntents(ex *activeExecution) (agent, auto *uint64) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return ex.agentShutdown, ex.autoShutdownGen
}

func (tr *taskTracker) validateToolAuth(id, token string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	_, ok := tr.toolExecution(id, token)
	return ok
}

// toolExecution is called with tr.mu held.
func (tr *taskTracker) toolExecution(id, token string) (*activeExecution, bool) {
	ex := tr.entries[id]
	if ex == nil || token == "" || !ex.turnOpen || ex.turnCtx.Err() != nil ||
		subtle.ConstantTimeCompare([]byte(token), []byte(ex.taskToken)) != 1 {
		return nil, false
	}
	return ex, true
}

func (tr *taskTracker) beginTool(id, token string) (*activeExecution, context.Context, bool) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex, ok := tr.toolExecution(id, token)
	if !ok {
		return nil, nil, false
	}
	ex.tools.Add(1)
	return ex, ex.turnCtx, true
}

func (tr *taskTracker) resetTurn(ctx context.Context, ex *activeExecution) string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var token [32]byte
	rand.Read(token[:])
	ex.taskToken = hex.EncodeToString(token[:])
	ex.turnCtx, ex.turnCancel = context.WithCancel(ctx)
	ex.turnOpen = true
	ex.asked, ex.doneSent, ex.sentUpdate, ex.question = false, false, false, ""
	if ex.stopRequested || len(ex.steerPending) > 0 {
		tr.cancelTurn(ex)
	}
	return ex.taskToken
}

// cancelTurn is called with tr.mu held.
func (tr *taskTracker) cancelTurn(ex *activeExecution) {
	ex.turnOpen = false
	if ex.turnCancel != nil {
		ex.turnCancel()
	}
}

func (tr *taskTracker) endTurn(ex *activeExecution) {
	tr.mu.Lock()
	ex.turnOpen = false
	cancel := ex.turnCancel
	tr.mu.Unlock()
	// Give admitted tools time to finish after a normal runner exit.
	timer := time.AfterFunc(15*time.Second, cancel)
	defer timer.Stop()
	ex.tools.Wait()
	cancel()
}

func (tr *taskTracker) markAsked(ex *activeExecution, question string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex.asked, ex.question = true, question
}

func (tr *taskTracker) clearAsked(id string, gen uint64) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex := tr.entries[id]; ex != nil && ex.gen == gen {
		ex.asked, ex.question = false, ""
	}
}

func (tr *taskTracker) markDoneSent(ex *activeExecution) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex.doneSent = true
}

func (tr *taskTracker) markSentUpdate(ex *activeExecution) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex.sentUpdate = true
}

func (tr *taskTracker) turnFlags(ex *activeExecution) (bool, bool, bool) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return ex.asked, ex.doneSent, ex.sentUpdate
}
