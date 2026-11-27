package main

import (
	"io"
	"log"
	"sync"
)

type closerSet struct {
	mu     sync.Mutex
	closed bool
	items  []io.Closer
}

func (s *closerSet) Add(c io.Closer) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		if err := c.Close(); err != nil {
			log.Printf("late reader close failed: %v", err)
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
			log.Printf("reader close failed: %v", err)
		}
	}
	s.items = nil
}
