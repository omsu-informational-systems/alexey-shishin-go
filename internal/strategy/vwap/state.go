package vwap

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

const stateVersion = 1

type paramsDocument struct {
	Window         int     `json:"window"`
	MinCandles     int     `json:"minCandles"`
	EntryDeviation float64 `json:"entryDeviation"`
	ExitDeviation  float64 `json:"exitDeviation"`
	EntryLots      int     `json:"entryLots"`
	AllowShort     bool    `json:"allowShort"`
}

type barDocument struct {
	CandleTime   time.Time `json:"candleTime"`
	TypicalPrice float64   `json:"typicalPrice"`
	Close        float64   `json:"close"`
	Volume       float64   `json:"volume"`
}

type dayDocument struct {
	Initialized    bool          `json:"initialized"`
	TradingDate    string        `json:"tradingDate"`
	LastCandleTime time.Time     `json:"lastCandleTime"`
	HasLastCandle  bool          `json:"hasLastCandle"`
	Bars           []barDocument `json:"bars"`
}

type decisionDocument struct {
	Signal            string         `json:"signal"`
	Confidence        float64        `json:"confidence"`
	SuggestedQuantity int            `json:"suggestedQuantity"`
	DataQuality       string         `json:"dataQuality"`
	Reason            string         `json:"reason"`
	Metadata          map[string]any `json:"metadata"`
}

type memoDocument struct {
	CandleTime time.Time        `json:"candleTime"`
	Decision   decisionDocument `json:"decision"`
}

type seriesDocument struct {
	Version        int            `json:"version"`
	WindowCapacity int            `json:"windowCapacity"`
	Params         paramsDocument `json:"params"`
	Day            dayDocument    `json:"day"`
	Position       int            `json:"position"`
	PositionDate   string         `json:"positionDate"`
	Memo           *memoDocument  `json:"memo,omitempty"`
}

func (p Params) document() paramsDocument {
	return paramsDocument{
		Window:         p.Window,
		MinCandles:     p.MinCandles,
		EntryDeviation: p.EntryDeviation,
		ExitDeviation:  p.ExitDeviation,
		EntryLots:      p.EntryLots,
		AllowShort:     p.AllowShort,
	}
}

func (r *Reversion) documentOf(s *series) seriesDocument {
	doc := seriesDocument{
		Version:        stateVersion,
		WindowCapacity: r.params.Window,
		Params:         r.params.document(),
		Day: dayDocument{
			Initialized:    s.day.initialized,
			TradingDate:    s.day.tradingDate,
			LastCandleTime: s.day.lastCandleTime,
			HasLastCandle:  s.day.hasLastCandle,
			Bars:           barDocuments(s.day.win),
		},
		Position:     s.position,
		PositionDate: s.positionDate,
	}
	if s.memo.has {
		doc.Memo = &memoDocument{
			CandleTime: s.memo.candleTime,
			Decision: decisionDocument{
				Signal:            s.memo.decision.Signal,
				Confidence:        s.memo.decision.Confidence,
				SuggestedQuantity: s.memo.decision.SuggestedQuantity,
				DataQuality:       s.memo.decision.DataQuality,
				Reason:            s.memo.decision.Reason,
				Metadata:          s.memo.decision.Metadata,
			},
		}
	}
	return doc
}

func barDocuments(w *window) []barDocument {
	if w == nil {
		return []barDocument{}
	}
	bars := make([]barDocument, 0, len(w.entries))
	for _, b := range w.entries {
		bars = append(bars, barDocument{CandleTime: b.candleTime, TypicalPrice: b.typicalPrice, Close: b.close, Volume: b.volume})
	}
	return bars
}

func (r *Reversion) seriesOf(doc seriesDocument) *series {
	win := newWindow(r.params.Window)
	for _, b := range doc.Day.Bars {
		win.add(bar{candleTime: b.CandleTime, typicalPrice: b.TypicalPrice, close: b.Close, volume: b.Volume})
	}

	s := &series{
		day: dayState{
			initialized:    doc.Day.Initialized,
			tradingDate:    doc.Day.TradingDate,
			win:            win,
			lastCandleTime: doc.Day.LastCandleTime,
			hasLastCandle:  doc.Day.HasLastCandle,
		},
		position:     doc.Position,
		positionDate: doc.PositionDate,
	}
	if doc.Memo != nil {
		s.memo = memo{
			has:        true,
			candleTime: doc.Memo.CandleTime,
			decision: strategy.Decision{
				Signal:            doc.Memo.Decision.Signal,
				Confidence:        doc.Memo.Decision.Confidence,
				SuggestedQuantity: doc.Memo.Decision.SuggestedQuantity,
				DataQuality:       doc.Memo.Decision.DataQuality,
				Reason:            doc.Memo.Decision.Reason,
				Metadata:          doc.Memo.Decision.Metadata,
			},
		}
	}
	return s
}

func (r *Reversion) Snapshot(key strategy.SeriesKey) (strategy.StateSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s, ok := r.series[seriesKey{runID: key.RunID, ticker: key.Ticker}]
	if !ok {
		return strategy.StateSnapshot{}, fmt.Errorf("vwap: no state for series %s/%s", key.RunID, key.Ticker)
	}

	data, err := json.Marshal(r.documentOf(s))
	if err != nil {
		return strategy.StateSnapshot{}, fmt.Errorf("vwap: encode state of series %s/%s: %w", key.RunID, key.Ticker, err)
	}
	return strategy.StateSnapshot{Key: key, Strategy: strategyName, Data: data}, nil
}

func (r *Reversion) Restore(snapshot strategy.StateSnapshot) error {
	if snapshot.Strategy != strategyName {
		return fmt.Errorf("vwap: cannot restore state of strategy %q", snapshot.Strategy)
	}

	var doc seriesDocument
	if err := json.Unmarshal(snapshot.Data, &doc); err != nil {
		return fmt.Errorf("vwap: decode state of series %s/%s: %w", snapshot.Key.RunID, snapshot.Key.Ticker, err)
	}
	if doc.Version != stateVersion {
		return fmt.Errorf("vwap: unsupported state version %d of series %s/%s", doc.Version, snapshot.Key.RunID, snapshot.Key.Ticker)
	}

	if doc.Params != r.params.document() {
		r.log().Warn("vwap params differ from the saved state, window is cut to the current capacity",
			"runId", snapshot.Key.RunID,
			"ticker", snapshot.Key.Ticker,
			"saved", doc.Params,
			"current", r.params.document(),
		)
	}

	restored := r.seriesOf(doc)

	r.mu.Lock()
	defer r.mu.Unlock()
	r.series[seriesKey{runID: snapshot.Key.RunID, ticker: snapshot.Key.Ticker}] = restored
	return nil
}

func (r *Reversion) Forget(key strategy.SeriesKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.series, seriesKey{runID: key.RunID, ticker: key.Ticker})
}
