package candles

import (
	"context"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
)

type deliveryOutcome int

const (
	deliveryDecoded deliveryOutcome = iota
	deliverySkipped
	deliveryFailed
)

type Delivery struct {
	outcome deliveryOutcome
	candle  market.CandleClosed
	err     error
	commit  func(ctx context.Context) error
}

func NewDecodedDelivery(cc market.CandleClosed, commit func(ctx context.Context) error) Delivery {
	return Delivery{outcome: deliveryDecoded, candle: cc, commit: commit}
}

func NewSkippedDelivery(commit func(ctx context.Context) error) Delivery {
	return Delivery{outcome: deliverySkipped, commit: commit}
}

func NewFailedDelivery(err error) Delivery {
	return Delivery{outcome: deliveryFailed, err: err}
}

func (d *Delivery) Candle() market.CandleClosed {
	return d.candle
}

func (d *Delivery) Commit(ctx context.Context) error {
	if d.commit == nil {
		return nil
	}

	return d.commit(ctx)
}

type Source interface {
	Fetch(ctx context.Context) (Delivery, error)
}
