package candles

import (
	"context"
	"log/slog"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type LogHandler struct {
	Logger *slog.Logger
}

func (h LogHandler) HandleCandle(_ context.Context, env events.Envelope, payload events.CandleClosedPayload) error {
	logger := h.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Info("candle closed",
		"eventId", env.EventID,
		"correlationId", env.CorrelationID,
		"runId", payload.RunID,
		"ticker", payload.Instrument.Ticker,
		"sequenceNumber", payload.SequenceNumber,
	)
	return nil
}
