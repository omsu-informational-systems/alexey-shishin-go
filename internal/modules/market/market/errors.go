package market

import "strings"

type InvalidCandleError struct {
	Problems []string
}

func (e *InvalidCandleError) Error() string {
	return "market: invalid candle: " + strings.Join(e.Problems, "; ")
}
