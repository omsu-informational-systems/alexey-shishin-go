package market

import "time"

const tradingDateLayout = "2006-01-02"

const moscowOffsetSeconds = 3 * 60 * 60

func moscowZone() *time.Location {
	return time.FixedZone("MSK", moscowOffsetSeconds)
}

func TradingDate(reportedTradingDate string, candleTime time.Time) string {
	if reportedTradingDate != "" {
		if _, err := time.Parse(tradingDateLayout, reportedTradingDate); err == nil {
			return reportedTradingDate
		}
	}

	return candleTime.In(moscowZone()).Format(tradingDateLayout)
}
