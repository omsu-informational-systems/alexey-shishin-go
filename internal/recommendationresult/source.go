package recommendationresult

import "context"

type Delivery struct {
	result    Result
	hasResult bool
	commit    func(ctx context.Context) error
}

func NewReceivedDelivery(result Result, commit func(ctx context.Context) error) Delivery {
	return Delivery{result: result, hasResult: true, commit: commit}
}

func NewSkippedDelivery(commit func(ctx context.Context) error) Delivery {
	return Delivery{commit: commit}
}

func (d *Delivery) Result() (Result, bool) {
	return d.result, d.hasResult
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
