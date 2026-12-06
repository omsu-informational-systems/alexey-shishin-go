package ledger

import (
	"context"
	"log/slog"
	"sync"

	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

type snapshotter interface {
	Snapshot(key strategy.SeriesKey) (strategy.StateSnapshot, error)
}

type seriesHolder interface {
	stateRestorer
	Forget(key strategy.SeriesKey)
}

type stateLoader interface {
	LoadState(ctx context.Context, key strategy.SeriesKey) (StateRecord, bool, error)
}

type SeriesSync struct {
	holder seriesHolder
	loader stateLoader
	logger *slog.Logger

	mu    sync.Mutex
	dirty map[strategy.SeriesKey]struct{}
}

func NewSeriesSync(holder seriesHolder, loader stateLoader, logger *slog.Logger) *SeriesSync {
	return &SeriesSync{
		holder: holder,
		loader: loader,
		logger: logger,
		dirty:  make(map[strategy.SeriesKey]struct{}),
	}
}

func (s *SeriesSync) log() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.Default()
}

func (s *SeriesSync) markDirty(key strategy.SeriesKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dirty[key] = struct{}{}
	s.holder.Forget(key)
}

func (s *SeriesSync) isDirty(key strategy.SeriesKey) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, dirty := s.dirty[key]
	return dirty
}

func (s *SeriesSync) clean(key strategy.SeriesKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.dirty, key)
}

func (s *SeriesSync) ensure(ctx context.Context, key strategy.SeriesKey) error {
	if !s.isDirty(key) {
		return nil
	}

	record, found, err := s.loader.LoadState(ctx, key)
	if err != nil {
		return err
	}
	if found {
		snapshot := strategy.StateSnapshot{Key: record.Key, Strategy: record.Strategy, Data: record.State}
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
