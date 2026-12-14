package orchestrator

import (
	"context"
	"sync"
)

type dynamicSemaphore struct {
	mu      sync.Mutex
	limit   int
	active  int
	changed chan struct{}
}

func (s *dynamicSemaphore) Acquire(ctx context.Context) error {
	for {
		s.mu.Lock()
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return err
		}
		if s.active < s.limit {
			s.active++
			s.mu.Unlock()
			return nil
		}
		if s.changed == nil {
			s.changed = make(chan struct{})
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

func (s *dynamicSemaphore) Release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active--
	s.wake()
}

func (s *dynamicSemaphore) SetLimit(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.limit = n
	s.wake()
}

func (s *dynamicSemaphore) wake() {
	if s.changed != nil && s.active < s.limit {
		close(s.changed)
		s.changed = nil
	}
}
