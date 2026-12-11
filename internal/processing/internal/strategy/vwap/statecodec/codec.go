package statecodec

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy/vwap"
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

func paramsDocumentOf(p vwap.Params) paramsDocument {
	return paramsDocument{
		Window:         p.Window,
		MinCandles:     p.MinCandles,
		EntryDeviation: p.EntryDeviation,
		ExitDeviation:  p.ExitDeviation,
		EntryLots:      p.EntryLots,
		AllowShort:     p.AllowShort,
	}
}

func paramsOf(doc paramsDocument) vwap.Params {
	return vwap.Params{
		Window:         doc.Window,
		MinCandles:     doc.MinCandles,
		EntryDeviation: doc.EntryDeviation,
		ExitDeviation:  doc.ExitDeviation,
		EntryLots:      doc.EntryLots,
		AllowShort:     doc.AllowShort,
	}
}

func decisionDocumentOf(d strategy.Decision) decisionDocument {
	return decisionDocument{
		Signal:            string(d.Signal()),
		Confidence:        d.Confidence(),
		SuggestedQuantity: d.SuggestedQuantity(),
		DataQuality:       string(d.DataQuality()),
		Reason:            d.Reason(),
		Metadata:          d.Metadata(),
	}
}

type decisionMetadata struct {
	rule              strategy.Rule
	positionEffect    strategy.PositionEffect
	targetPosition    int
	hasTargetPosition bool
	diagnosticsValues map[string]any
}

func decisionMetadataOf(metadata map[string]any) decisionMetadata {
	m := decisionMetadata{diagnosticsValues: make(map[string]any, len(metadata))}

	if v, ok := metadata["rule"].(string); ok {
		m.rule = strategy.Rule(v)
	}

	if v, ok := metadata[strategy.MetadataKeyPositionEffect].(string); ok {
		m.positionEffect = strategy.PositionEffect(v)
	}

	if v, ok := metadata[strategy.MetadataKeyTargetPosition]; ok {
		m.hasTargetPosition = true
		m.targetPosition = intFromAny(v)
	}

	for key, value := range metadata {
		if key == "rule" || key == strategy.MetadataKeyPositionEffect || key == strategy.MetadataKeyTargetPosition {
			continue
		}

		m.diagnosticsValues[key] = value
	}

	return m
}

func decisionFromDocument(doc decisionDocument) (strategy.Decision, error) {
	m := decisionMetadataOf(doc.Metadata)

	diagnostics, err := strategy.NewDiagnostics(m.diagnosticsValues)
	if err != nil {
		return strategy.Decision{}, err
	}

	return strategy.NewDecision(
		strategy.Signal(doc.Signal),
		doc.Confidence,
		doc.SuggestedQuantity,
		strategy.DataQuality(doc.DataQuality),
		doc.Reason,
		m.positionEffect,
		m.targetPosition,
		m.hasTargetPosition,
		m.rule,
		diagnostics,
	)
}

func intFromAny(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	default:
		return 0
	}
}

func barDocuments(bars []vwap.StateBar) []barDocument {
	docs := make([]barDocument, 0, len(bars))
	for _, b := range bars {
		docs = append(docs, barDocument{
			CandleTime:   b.CandleTime(),
			TypicalPrice: b.TypicalPrice(),
			Close:        b.Close(),
			Volume:       b.Volume(),
		})
	}

	return docs
}

func barsOf(docs []barDocument) []vwap.StateBar {
	bars := make([]vwap.StateBar, 0, len(docs))
	for _, d := range docs {
		bars = append(bars, vwap.NewStateBar(d.CandleTime, d.TypicalPrice, d.Close, d.Volume))
	}

	return bars
}

func documentOf(state vwap.State) seriesDocument {
	doc := seriesDocument{
		Version:        stateVersion,
		WindowCapacity: state.Params().Window,
		Params:         paramsDocumentOf(state.Params()),
		Day: dayDocument{
			Initialized:    state.Day().Initialized(),
			TradingDate:    state.Day().TradingDate(),
			LastCandleTime: state.Day().LastCandleTime(),
			HasLastCandle:  state.Day().HasLastCandle(),
			Bars:           barDocuments(state.Day().Bars()),
		},
		Position:     state.Position(),
		PositionDate: state.PositionDate(),
	}
	if state.Memo().Has() {
		doc.Memo = &memoDocument{
			CandleTime: state.Memo().CandleTime(),
			Decision:   decisionDocumentOf(state.Memo().Decision()),
		}
	}

	return doc
}

func stateOf(doc seriesDocument) (vwap.State, error) {
	day := vwap.NewStateDay(
		doc.Day.Initialized,
		doc.Day.TradingDate,
		doc.Day.LastCandleTime,
		doc.Day.HasLastCandle,
		barsOf(doc.Day.Bars),
	)
	memo := vwap.NoStateMemo()

	if doc.Memo != nil {
		decision, err := decisionFromDocument(doc.Memo.Decision)
		if err != nil {
			return vwap.State{}, fmt.Errorf("vwap: decode memo decision: %w", err)
		}

		memo = vwap.NewStateMemo(doc.Memo.CandleTime, decision)
	}

	return vwap.NewState(paramsOf(doc.Params), day, doc.Position, doc.PositionDate, memo), nil
}

type Codec struct{}

func New() Codec { return Codec{} }

func (Codec) Encode(strategyName string, state strategy.State) ([]byte, error) {
	vs, ok := state.(vwap.State)
	if !ok {
		return nil, fmt.Errorf("statecodec: cannot encode state of type %T for strategy %q", state, strategyName)
	}

	data, err := json.Marshal(documentOf(vs))
	if err != nil {
		return nil, fmt.Errorf("statecodec: encode state for strategy %q: %w", strategyName, err)
	}

	return data, nil
}

func (Codec) Decode(strategyName string, data []byte) (strategy.State, error) {
	var doc seriesDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("statecodec: decode state for strategy %q: %w", strategyName, err)
	}

	if doc.Version != stateVersion {
		return nil, fmt.Errorf("statecodec: unsupported state version %d for strategy %q", doc.Version, strategyName)
	}

	state, err := stateOf(doc)
	if err != nil {
		return nil, fmt.Errorf("statecodec: decode state for strategy %q: %w", strategyName, err)
	}

	return state, nil
}
