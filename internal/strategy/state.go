package strategy

import "encoding/json"

type SeriesKey struct {
	RunID  string
	Ticker string
}

type StateSnapshot struct {
	Key      SeriesKey
	Strategy string
	Data     json.RawMessage
}
