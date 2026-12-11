package candles

import (
	"context"
	"sync"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
)

type instrumentKey struct {
	runID  string
	ticker string
}

type instrumentState struct {
	lastSequenceNumber int64
	lastCandleTime     time.Time
}

type Stats struct {
	mu        sync.Mutex
	states    map[instrumentKey]*instrumentState
	processed int64
	lastSeq   *int64
}

func NewStats() *Stats {
	return &Stats{states: make(map[instrumentKey]*instrumentState)}
}

func (s *Stats) HandleCandle(_ context.Context, cc market.CandleClosed) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	candle := cc.Candle()
	key := instrumentKey{runID: candle.RunID(), ticker: candle.Instrument().Ticker}

	state, ok := s.states[key]
	if !ok {
		state = &instrumentState{}
		s.states[key] = state
	}

	state.lastSequenceNumber = candle.SequenceNumber()
	state.lastCandleTime = candle.CandleTime()

	s.processed++
	seq := candle.SequenceNumber()
	s.lastSeq = &seq

	return nil
}

func (s *Stats) RestoreLastProcessedSequenceNumber(seq int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.lastSeq != nil {
		return
	}

	s.lastSeq = &seq
}

func (s *Stats) ProcessedCandles() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return int(s.processed)
}

func (s *Stats) LastProcessedSequenceNumber() *int {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.lastSeq == nil {
		return nil
	}

	v := int(*s.lastSeq)

	return &v
}

func (s *Stats) TrackedInstruments() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.states)
}
