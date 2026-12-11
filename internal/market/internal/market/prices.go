package market

import "fmt"

type OHLC struct {
	High   float64
	Low    float64
	Close  float64
	Volume float64
}

func (c Candle) Prices() (OHLC, error) {
	high, err := c.high.parsePositive()
	if err != nil {
		return OHLC{}, fmt.Errorf("vwap: parse high: %w", err)
	}

	low, err := c.low.parsePositive()
	if err != nil {
		return OHLC{}, fmt.Errorf("vwap: parse low: %w", err)
	}

	closePrice, err := c.close.parsePositive()
	if err != nil {
		return OHLC{}, fmt.Errorf("vwap: parse close: %w", err)
	}

	if high < low {
		return OHLC{}, fmt.Errorf("vwap: high (%v) is less than low (%v)", high, low)
	}

	if c.volume < 0 {
		return OHLC{}, fmt.Errorf("vwap: volume must not be negative, got %d", c.volume)
	}

	return OHLC{
		High:   high,
		Low:    low,
		Close:  closePrice,
		Volume: float64(c.volume),
	}, nil
}
