package market

import (
	"fmt"
	"math"
	"strconv"
)

type Price struct {
	raw string
}

func NewPrice(raw string) Price {
	return Price{raw: raw}
}

func (p Price) Raw() string {
	return p.raw
}

func (p Price) parsePositive() (float64, error) {
	v, err := strconv.ParseFloat(p.raw, 64)
	if err != nil {
		return 0, fmt.Errorf("not a number: %q", p.raw)
	}

	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("not finite: %q", p.raw)
	}

	if v <= 0 {
		return 0, fmt.Errorf("not positive: %q", p.raw)
	}

	return v, nil
}
