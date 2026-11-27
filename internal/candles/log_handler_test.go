package candles

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
)

func TestLogHandlerLogsOnlyTechnicalFieldsNeverFullPayload(t *testing.T) {
	var logBuf bytes.Buffer
	handler := LogHandler{Logger: slog.New(slog.NewJSONHandler(&logBuf, nil))}

	payload := decodePayload(t, candleMessage(t, "run-1", "SBER", 42))
	if err := handler.HandleCandle(context.Background(), payloadEnvelope(t), payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	logged := logBuf.String()
	if !strings.Contains(logged, "run-1") || !strings.Contains(logged, "SBER") || !strings.Contains(logged, "42") {
		t.Fatalf("expected structured fields (runId, ticker, sequenceNumber) in log, got: %s", logged)
	}
	if strings.Contains(logged, "100.50") {
		t.Fatalf("expected full candle payload (e.g. open price) to never be logged, got: %s", logged)
	}
}
