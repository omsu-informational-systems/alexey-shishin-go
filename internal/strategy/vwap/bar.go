package vwap

import (
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type bar struct {
	candleTime   time.Time
	typicalPrice float64
	close        float64
	volume       float64
}

func parseBar(payload events.CandleClosedPayload) (bar, error) {
	high, err := parsePositiveFloat(payload.High)
	if err != nil {
		return bar{}, fmt.Errorf("vwap: parse high: %w", err)
	}
	low, err := parsePositiveFloat(payload.Low)
	if err != nil {
		return bar{}, fmt.Errorf("vwap: parse low: %w", err)
	}
	closePrice, err := parsePositiveFloat(payload.Close)
	if err != nil {
		return bar{}, fmt.Errorf("vwap: parse close: %w", err)
	}
	if high < low {
		return bar{}, fmt.Errorf("vwap: high (%v) is less than low (%v)", high, low)
	}
	if payload.Volume < 0 {
		return bar{}, fmt.Errorf("vwap: volume must not be negative, got %d", payload.Volume)
	}

	typicalPrice := float64(high+low+closePrice) / 3.0

	return bar{
		candleTime:   payload.CandleTime,
		typicalPrice: typicalPrice,
		close:        closePrice,
		volume:       float64(payload.Volume),
	}, nil
}

func parsePositiveFloat(raw string) (float64, error) {
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, fmt.Errorf("not a number: %q", raw)
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("not finite: %q", raw)
	}
	if v <= 0 {
		return 0, fmt.Errorf("not positive: %q", raw)
	}
	return v, nil
}
