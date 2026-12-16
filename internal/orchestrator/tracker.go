package orchestrator

import (
	"context"
	"strings"
	"sync"

	"craft.lomia.uk/CarbonC/deardev/internal/runner"
)

// When both locks are needed, acquire configMu before tracker.mu.
// Neither lock may be held across database, filesystem, network or process I/O.
type taskTracker struct {
	mu sync.Mutex
	// claimMu serializes committed claims with tracker announcements.
	claimMu      sync.Mutex
	nextGen      uint64
	entries      map[string]*activeExecution
	writers      map[string]supplementWriters
	removingRepo string
}

type supplementWriters struct {
	repo     string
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
	repo            string
	state           *runtimeState
	ready           chan struct{}
	queuedCancel    context.CancelFunc
	proc            *runner.RunningProcess
	runner          runner.Runner
	stopRequested   bool
	steerPending    map[int64]struct{}
	agentShutdown   *uint64
	autoShutdownGen *uint64
	afterShutdown   bool
	supplementSeq   uint64
}

func (tr *taskTracker) reserve(id, repo string, phase taskPhase) *activeExecution {
	if tr.entries == nil {
		tr.entries = make(map[string]*activeExecution)
	}
	tr.nextGen++
	ex := &activeExecution{phase: phase, repo: repo, gen: tr.nextGen}
	if phase == phaseReserving {
		ex.ready = make(chan struct{})
	}
	tr.entries[id] = ex
	return ex
}

func (tr *taskTracker) ReserveRun(id, repo string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.entries[id] != nil || tr.repoRemoving(repo) {
		return false
	}
	tr.reserve(id, repo, phaseReserving)
	return true
}

func (tr *taskTracker) ReserveClean(id string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.entries[id] != nil || tr.writers[id].count != 0 {
		return false
	}
	tr.reserve(id, "", phaseCleaning)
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

func (tr *taskTracker) hasRepoTasks(repo string) bool {
	for _, ex := range tr.entries {
		if strings.EqualFold(ex.repo, repo) {
			return true
		}
	}
	for _, writers := range tr.writers {
		if strings.EqualFold(writers.repo, repo) {
			return true
		}
	}
	return false
}

func (tr *taskTracker) HasRepoTasks(repo string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.hasRepoTasks(repo)
}

func (tr *taskTracker) repoRemoving(repo string) bool {
	return tr.removingRepo != "" && strings.EqualFold(tr.removingRepo, repo)
}

func (tr *taskTracker) beginRepoRemoval(repo string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.hasRepoTasks(repo) {
		return false
	}
	tr.removingRepo = repo
	return true
}

func (tr *taskTracker) endRepoRemoval() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.removingRepo = ""
}

func (tr *taskTracker) beginSupplement(id, repo string, live bool) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex := tr.entries[id]; (ex != nil && ex.phase == phaseCleaning) || tr.repoRemoving(repo) {
		return false
	}
	if tr.writers == nil {
		tr.writers = make(map[string]supplementWriters)
	}
	writers := tr.writers[id]
	if writers.count == 0 {
		writers = supplementWriters{repo: repo}
	}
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
func (tr *taskTracker) announceSupplement(id, repo string, supID int64, interrupt bool) (launch bool, ready <-chan struct{}, proc *runner.RunningProcess) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex := tr.entries[id]
	if ex == nil {
		tr.reserve(id, repo, phaseReserving)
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
		proc = ex.proc
	}
	return false, nil, proc
}

func (tr *taskTracker) queue(id string, state *runtimeState, cancel context.CancelFunc) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex := tr.entries[id]
	ex.phase, ex.state, ex.queuedCancel = phaseQueued, state, cancel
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

func (tr *taskTracker) liveSnapshot(id string) (uint64, *runtimeState, runner.Runner, *runner.RunningProcess) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex := tr.entries[id]; ex != nil && ex.phase == phaseRunning {
		return ex.gen, ex.state, ex.runner, ex.proc
	}
	return 0, nil, nil, nil
}
func (tr *taskTracker) isLiveGen(id string, gen uint64, expected *runner.RunningProcess) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex := tr.entries[id]
	return ex != nil && ex.gen == gen && ex.phase == phaseRunning && ex.proc == expected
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
		return stopSignal{ex.queuedCancel, ex.proc}, true, false
	}
	if tr.writers[id].count != 0 {
		return stopSignal{}, false, false
	}
	// Serialize an orphaned queued row's repair with new dispatches.
	tr.reserve(id, "", phaseCleaning)
	return stopSignal{}, false, true
}

func (tr *taskTracker) stopAll() []stopSignal {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var signals []stopSignal
	for _, ex := range tr.entries {
		if ex.phase != phaseCleaning {
			ex.stopRequested = true
			signals = append(signals, stopSignal{ex.queuedCancel, ex.proc})
		}
	}
	return signals
}

func (tr *taskTracker) armShutdown(id string, gen *uint64, after bool) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex := tr.entries[id]; ex != nil && ex.phase != phaseCleaning {
		if after {
			ex.afterShutdown = true
		} else {
			ex.agentShutdown = gen
		}
		return true
	}
	return false
}

func (tr *taskTracker) beginCheckSupplements(ex *activeExecution) uint64 {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return ex.supplementSeq
}

// The same sequence must survive the empty claim, preparation and review write.
// A writer that announces after deletion owns the next reservation instead.
func (tr *taskTracker) checkCompletion(id string, ex *activeExecution, seq uint64, complete bool) (stopping, retry, afterShutdown bool, pending <-chan struct{}) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if ex.stopRequested {
		return true, false, false, nil
	}
	if ex.supplementSeq != seq {
		ex.phase = phaseRunning
		return false, true, false, nil
	}
	if complete {
		// A row can already have been claimed before its writer announces it.
		// Keep ownership until that handoff finishes to avoid an empty restart.
		if writers := tr.writers[id]; writers.handoffs != 0 {
			return false, false, false, writers.done
		}
		delete(tr.entries, id)
	} else {
		ex.phase = phaseFinishing
	}
	return false, false, ex.afterShutdown, nil
}

func (tr *taskTracker) setAutoShutdown(ex *activeExecution, gen uint64) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ex.autoShutdownGen = &gen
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
