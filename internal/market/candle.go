package market

import "time"

type CandleParams struct {
	RunID               string
	GroupID             string
	Instrument          Instrument
	Timeframe           string
	SequenceNumber      int64
	CandleTime          time.Time
	ReportedTradingDate string
	SessionPhase        SessionPhase
	Open                string
	High                string
	Low                 string
	Close               string
	Volume              int64
	IsWarmup            bool
}

type Candle struct {
	runID               string
	groupID             string
	instrument          Instrument
	timeframe           string
	sequenceNumber      int64
	candleTime          time.Time
	reportedTradingDate string
	sessionPhase        SessionPhase
	open                Price
	high                Price
	low                 Price
	close               Price
	volume              int64
	isWarmup            bool
}

func validateCandleParams(p CandleParams) []string {
	var problems []string

	if p.RunID == "" {
		problems = append(problems, "missing runId")
	}

	if p.Instrument.Ticker == "" {
		problems = append(problems, "missing instrument.ticker")
	}

	if p.SequenceNumber < 0 {
		problems = append(problems, "negative sequenceNumber")
	}

	if p.CandleTime.IsZero() {
		problems = append(problems, "missing candleTime")
	}

	problems = append(problems, validateCandlePrices(p)...)

	if p.Volume < 0 {
		problems = append(problems, "negative volume")
	}

	return problems
}

func validateCandlePrices(p CandleParams) []string {
	var problems []string

	if p.Open == "" {
		problems = append(problems, "missing open")
	}

	if p.High == "" {
		problems = append(problems, "missing high")
	}

	if p.Low == "" {
		problems = append(problems, "missing low")
	}

	if p.Close == "" {
		problems = append(problems, "missing close")
	}

	return problems
}

func NewCandle(p CandleParams) (Candle, error) {
	if problems := validateCandleParams(p); len(problems) > 0 {
		return Candle{}, &InvalidCandleError{Problems: problems}
	}

	return Candle{
		runID:               p.RunID,
		groupID:             p.GroupID,
		instrument:          p.Instrument,
		timeframe:           p.Timeframe,
		sequenceNumber:      p.SequenceNumber,
		candleTime:          p.CandleTime,
		reportedTradingDate: p.ReportedTradingDate,
		sessionPhase:        p.SessionPhase,
		open:                NewPrice(p.Open),
		high:                NewPrice(p.High),
		low:                 NewPrice(p.Low),
		close:               NewPrice(p.Close),
		volume:              p.Volume,
		isWarmup:            p.IsWarmup,
	}, nil
}

func (c Candle) RunID() string {
	return c.runID
}

func (c Candle) GroupID() string {
	return c.groupID
}

func (c Candle) Instrument() Instrument {
	return c.instrument
}

func (c Candle) Timeframe() string {
	return c.timeframe
}

func (c Candle) SequenceNumber() int64 {
	return c.sequenceNumber
}

func (c Candle) CandleTime() time.Time {
	return c.candleTime
}

func (c Candle) ReportedTradingDate() string {
	return c.reportedTradingDate
}

func (c Candle) TradingDate() string {
	return TradingDate(c.reportedTradingDate, c.candleTime)
}

func (c Candle) SessionPhase() SessionPhase {
	return c.sessionPhase
}

func (c Candle) Open() Price {
	return c.open
}

func (c Candle) High() Price {
	return c.high
}

func (c Candle) Low() Price {
	return c.low
}

func (c Candle) Close() Price {
	return c.close
}

func (c Candle) Volume() int64 {
	return c.volume
}

func (c Candle) IsWarmup() bool {
	return c.isWarmup
}
