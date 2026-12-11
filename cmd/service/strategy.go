package main

import (
	"log/slog"

	"github.com/omsu-informational-systems/alexey-shishin/internal/config"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap"
)

func newVWAPReversion(cfg config.VWAP, logger *slog.Logger) *vwap.Reversion {
	params := vwap.Params{
		Window:         cfg.Window,
		MinCandles:     cfg.MinCandles,
		EntryDeviation: cfg.EntryDeviation,
		ExitDeviation:  cfg.ExitDeviation,
		EntryLots:      cfg.EntryLots,
		AllowShort:     cfg.AllowShort,
	}

	reversion, err := vwap.NewWithLogger(params, logger)
	if err != nil {
		fatal(logger, "vwap strategy params invalid", err)
	}

	logger.Info("vwap strategy configured",
		"window", params.Window,
		"minCandles", params.MinCandles,
		"entryDeviation", params.EntryDeviation,
		"exitDeviation", params.ExitDeviation,
		"entryLots", params.EntryLots,
		"allowShort", params.AllowShort,
	)

	return reversion
}
