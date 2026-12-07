package main

import (
	"io"
	"log/slog"
	"sync"
)

type closerSet struct {
	logger *slog.Logger
	mu     sync.Mutex
	closed bool
	items  []io.Closer
}

func (s *closerSet) Add(c io.Closer) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		if err := c.Close(); err != nil {
			s.logger.Warn("late reader close failed", "error", err.Error())
		}

		return false
	}

	s.items = append(s.items, c)

	return true
}

func (s *closerSet) CloseAll() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.closed = true
	for _, c := range s.items {
		if err := c.Close(); err != nil {
			s.logger.Warn("reader close failed", "error", err.Error())
		}
	}

	s.items = nil
}
