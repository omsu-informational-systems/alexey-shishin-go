package candles

import "context"

func (c *Consumer) TestHandle(ctx context.Context, delivery *Delivery) error {
	return c.handle(ctx, delivery)
}
