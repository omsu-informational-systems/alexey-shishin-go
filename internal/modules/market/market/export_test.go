package market

func NewUnvalidatedCandleForTest(open, high, low, closePrice string, volume int64) Candle {
	return Candle{
		open:   NewPrice(open),
		high:   NewPrice(high),
		low:    NewPrice(low),
		close:  NewPrice(closePrice),
		volume: volume,
	}
}
