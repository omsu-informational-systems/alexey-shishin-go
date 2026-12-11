package candles_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/candles"
)

func TestLogHandlerLogsOnlyTechnicalFieldsNeverFullPayload(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer

	handler := candles.LogHandler{Logger: slog.New(slog.NewJSONHandler(&logBuf, nil))}

	cc := decodeCandleClosed(t, candleMessage(t, "run-1", "SBER", 42))
	if err := handler.HandleCandle(context.Background(), cc); err != nil {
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
