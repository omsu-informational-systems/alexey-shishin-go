package markettest

import (
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
)

const defaultVolume = 1000

type CandleBuilder struct {
	params market.CandleParams
}

func Candle() *CandleBuilder {
	return &CandleBuilder{params: market.CandleParams{
		RunID:          "run-1",
		Instrument:     market.Instrument{Ticker: "SBER"},
		SequenceNumber: 1,
		CandleTime:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		SessionPhase:   market.SessionPhaseMainSession,
		Open:           "100.50",
		High:           "101.00",
		Low:            "99.90",
		Close:          "100.80",
		Volume:         defaultVolume,
	}}
}

func (b *CandleBuilder) WithRunID(v string) *CandleBuilder {
	b.params.RunID = v

	return b
}

func (b *CandleBuilder) WithGroupID(v string) *CandleBuilder {
	b.params.GroupID = v

	return b
}

func (b *CandleBuilder) WithTicker(v string) *CandleBuilder {
	b.params.Instrument.Ticker = v

	return b
}

func (b *CandleBuilder) WithInstrument(v market.Instrument) *CandleBuilder {
	b.params.Instrument = v

	return b
}

func (b *CandleBuilder) WithTimeframe(v string) *CandleBuilder {
	b.params.Timeframe = v

	return b
}

func (b *CandleBuilder) WithSequenceNumber(v int64) *CandleBuilder {
	b.params.SequenceNumber = v

	return b
}

func (b *CandleBuilder) WithCandleTime(v time.Time) *CandleBuilder {
	b.params.CandleTime = v

	return b
}

func (b *CandleBuilder) WithReportedTradingDate(v string) *CandleBuilder {
	b.params.ReportedTradingDate = v

	return b
}

func (b *CandleBuilder) WithSessionPhase(v market.SessionPhase) *CandleBuilder {
	b.params.SessionPhase = v

	return b
}

func (b *CandleBuilder) WithOpen(v string) *CandleBuilder {
	b.params.Open = v

	return b
}

func (b *CandleBuilder) WithHigh(v string) *CandleBuilder {
	b.params.High = v

	return b
}

func (b *CandleBuilder) WithLow(v string) *CandleBuilder {
	b.params.Low = v

	return b
}

func (b *CandleBuilder) WithClose(v string) *CandleBuilder {
	b.params.Close = v

	return b
}

func (b *CandleBuilder) WithVolume(v int64) *CandleBuilder {
	b.params.Volume = v

	return b
}

func (b *CandleBuilder) WithIsWarmup(v bool) *CandleBuilder {
	b.params.IsWarmup = v

	return b
}

func (b *CandleBuilder) Params() market.CandleParams {
	return b.params
}

func (b *CandleBuilder) Build() market.Candle {
	c, err := market.NewCandle(b.params)
	if err != nil {
		panic(err)
	}

	return c
}
