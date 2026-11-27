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
