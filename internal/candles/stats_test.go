package candles

import (
	"context"
	"testing"
)

func TestStatsSeparatesStateByRunIDAndTicker(t *testing.T) {
	stats := NewStats()
	for _, msg := range []struct {
		run, ticker string
	}{{"run-1", "SBER"}, {"run-1", "GAZP"}, {"run-2", "SBER"}} {
		payload := decodePayload(t, candleMessage(t, msg.run, msg.ticker, 1))
		if err := stats.HandleCandle(context.Background(), payloadEnvelope(t), payload); err != nil {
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
	stats := NewStats()

	if seq := stats.LastProcessedSequenceNumber(); seq != nil {
		t.Fatalf("expected nil before any candle processed, got %v", *seq)
	}

	payload := decodePayload(t, candleMessage(t, "run-1", "SBER", 7))
	if err := stats.HandleCandle(context.Background(), payloadEnvelope(t), payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	seq := stats.LastProcessedSequenceNumber()
	if seq == nil || *seq != 7 {
		t.Fatalf("expected last sequence number 7, got %v", seq)
	}
}

func TestStatsRestoredSequenceNumberIsVisibleBeforeFirstCandle(t *testing.T) {
	stats := NewStats()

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
	stats := NewStats()
	payload := decodePayload(t, candleMessage(t, "run-1", "SBER", 7))
	if err := stats.HandleCandle(context.Background(), payloadEnvelope(t), payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	stats.RestoreLastProcessedSequenceNumber(3)

	seq := stats.LastProcessedSequenceNumber()
	if seq == nil || *seq != 7 {
		t.Fatalf("expected sequence number 7 to be kept, got %v", seq)
	}
}

func TestStatsCandleAfterRestoreReplacesRestoredSequenceNumber(t *testing.T) {
	stats := NewStats()
	stats.RestoreLastProcessedSequenceNumber(42)

	payload := decodePayload(t, candleMessage(t, "run-1", "SBER", 43))
	if err := stats.HandleCandle(context.Background(), payloadEnvelope(t), payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	seq := stats.LastProcessedSequenceNumber()
	if seq == nil || *seq != 43 {
		t.Fatalf("expected sequence number 43, got %v", seq)
	}
}
