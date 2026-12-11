package candles

import (
	"context"
	"log/slog"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
)

type LogHandler struct {
	Logger *slog.Logger
}

func (h LogHandler) HandleCandle(_ context.Context, cc market.CandleClosed) error {
	logger := h.Logger
	if logger == nil {
		logger = slog.Default()
	}

	candle := cc.Candle()
	logger.Info("candle closed",
		"eventId", cc.EventID(),
		"correlationId", cc.CorrelationID(),
		"runId", candle.RunID(),
		"ticker", candle.Instrument().Ticker,
		"sequenceNumber", candle.SequenceNumber(),
	)

	return nil
}
