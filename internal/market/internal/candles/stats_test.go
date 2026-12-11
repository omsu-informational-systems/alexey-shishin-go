package candles_test

import (
	"context"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/candles"
)

func TestStatsSeparatesStateByRunIDAndTicker(t *testing.T) {
	t.Parallel()

	stats := candles.NewStats()

	for _, msg := range []struct {
		run, ticker string
	}{{"run-1", "SBER"}, {"run-1", "GAZP"}, {"run-2", "SBER"}} {
		cc := decodeCandleClosed(t, candleMessage(t, msg.run, msg.ticker, 1))
		if err := stats.HandleCandle(context.Background(), cc); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if got := stats.TrackedInstruments(); got != 3 {
		t.Fatalf("expected 3 distinct (runId, ticker) states, got %d", got)
	}

	if stats.ProcessedCandles() != 3 {
		t.Fatalf("expected 3 processed candles, got %d", stats.ProcessedCandles())
	}
}

func TestStatsLastProcessedSequenceNumberTracksMostRecentCandle(t *testing.T) {
	t.Parallel()

	stats := candles.NewStats()

	if seq := stats.LastProcessedSequenceNumber(); seq != nil {
		t.Fatalf("expected nil before any candle processed, got %v", *seq)
	}

	cc := decodeCandleClosed(t, candleMessage(t, "run-1", "SBER", 7))
	if err := stats.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	seq := stats.LastProcessedSequenceNumber()
	if seq == nil || *seq != 7 {
		t.Fatalf("expected last sequence number 7, got %v", seq)
	}
}

func TestStatsRestoredSequenceNumberIsVisibleBeforeFirstCandle(t *testing.T) {
	t.Parallel()

	stats := candles.NewStats()

	stats.RestoreLastProcessedSequenceNumber(42)

	seq := stats.LastProcessedSequenceNumber()
	if seq == nil || *seq != 42 {
		t.Fatalf("expected restored sequence number 42, got %v", seq)
	}

	if stats.ProcessedCandles() != 0 {
		t.Fatalf("expected processed counter to stay at 0 after restore, got %d", stats.ProcessedCandles())
	}
}

func TestStatsRestoreDoesNotOverwriteAlreadyObservedSequenceNumber(t *testing.T) {
	t.Parallel()

	stats := candles.NewStats()

	cc := decodeCandleClosed(t, candleMessage(t, "run-1", "SBER", 7))
	if err := stats.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	stats.RestoreLastProcessedSequenceNumber(3)

	seq := stats.LastProcessedSequenceNumber()
	if seq == nil || *seq != 7 {
		t.Fatalf("expected sequence number 7 to be kept, got %v", seq)
	}
}

func TestStatsCandleAfterRestoreReplacesRestoredSequenceNumber(t *testing.T) {
	t.Parallel()

	stats := candles.NewStats()
	stats.RestoreLastProcessedSequenceNumber(42)

	cc := decodeCandleClosed(t, candleMessage(t, "run-1", "SBER", 43))
	if err := stats.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	seq := stats.LastProcessedSequenceNumber()
	if seq == nil || *seq != 43 {
		t.Fatalf("expected sequence number 43, got %v", seq)
	}
}
