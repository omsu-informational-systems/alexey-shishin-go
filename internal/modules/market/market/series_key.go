package market

type SeriesKey struct {
	RunID  string
	Ticker string
}

func SeriesKeyOf(candle Candle) SeriesKey {
	return SeriesKey{RunID: candle.RunID(), Ticker: candle.Instrument().Ticker}
}
