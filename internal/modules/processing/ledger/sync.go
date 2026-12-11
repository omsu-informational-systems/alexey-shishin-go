package ledger

import (
	"context"
	"log/slog"
	"sync"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
)

type snapshotter interface {
	Snapshot(key market.SeriesKey) (strategy.StateSnapshot, error)
}

type seriesHolder interface {
	stateRestorer
	Forget(key market.SeriesKey)
}

type stateLoader interface {
	LoadState(ctx context.Context, key market.SeriesKey) (StateRecord, bool, error)
}

type SeriesSync struct {
	holder seriesHolder
	loader stateLoader
	logger *slog.Logger

	mu    sync.Mutex
	dirty map[market.SeriesKey]struct{}
}

func NewSeriesSync(holder seriesHolder, loader stateLoader, logger *slog.Logger) *SeriesSync {
	return &SeriesSync{
		holder: holder,
		loader: loader,
		logger: logger,
		dirty:  make(map[market.SeriesKey]struct{}),
	}
}

func (s *SeriesSync) log() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}

	return slog.Default()
}

func (s *SeriesSync) markDirty(key market.SeriesKey) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.dirty[key] = struct{}{}
	s.holder.Forget(key)
}

func (s *SeriesSync) isDirty(key market.SeriesKey) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, dirty := s.dirty[key]

	return dirty
}

func (s *SeriesSync) clean(key market.SeriesKey) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.dirty, key)
}

func (s *SeriesSync) ensure(ctx context.Context, key market.SeriesKey) error {
	if !s.isDirty(key) {
		return nil
	}

	record, found, err := s.loader.LoadState(ctx, key)
	if err != nil {
		return err
	}

	if found {
		snapshot := strategy.StateSnapshot{Key: record.Key, Strategy: record.Strategy, State: record.State}
		if err := s.holder.Restore(snapshot); err != nil {
			s.log().Warn("strategy state record skipped during resync",
				"runId", key.RunID,
				"ticker", key.Ticker,
				"error", err.Error(),
			)
		}
	}

	s.clean(key)

	return nil
}
