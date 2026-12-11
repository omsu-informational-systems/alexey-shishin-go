package vwap

import (
	"fmt"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
)

type StateBar struct {
	candleTime   time.Time
	typicalPrice float64
	close        float64
	volume       float64
}

func NewStateBar(candleTime time.Time, typicalPrice, closePrice, volume float64) StateBar {
	return StateBar{candleTime: candleTime, typicalPrice: typicalPrice, close: closePrice, volume: volume}
}

func (b StateBar) CandleTime() time.Time { return b.candleTime }
func (b StateBar) TypicalPrice() float64 { return b.typicalPrice }
func (b StateBar) Close() float64        { return b.close }
func (b StateBar) Volume() float64       { return b.volume }

type StateDay struct {
	initialized    bool
	tradingDate    string
	lastCandleTime time.Time
	hasLastCandle  bool
	bars           []StateBar
}

func NewStateDay(
	initialized bool,
	tradingDate string,
	lastCandleTime time.Time,
	hasLastCandle bool,
	bars []StateBar,
) StateDay {
	return StateDay{
		initialized:    initialized,
		tradingDate:    tradingDate,
		lastCandleTime: lastCandleTime,
		hasLastCandle:  hasLastCandle,
		bars:           bars,
	}
}

func (d StateDay) Initialized() bool         { return d.initialized }
func (d StateDay) TradingDate() string       { return d.tradingDate }
func (d StateDay) LastCandleTime() time.Time { return d.lastCandleTime }
func (d StateDay) HasLastCandle() bool       { return d.hasLastCandle }
func (d StateDay) Bars() []StateBar          { return d.bars }

type StateMemo struct {
	has        bool
	candleTime time.Time
	decision   strategy.Decision
}

func NewStateMemo(candleTime time.Time, decision strategy.Decision) StateMemo {
	return StateMemo{has: true, candleTime: candleTime, decision: decision}
}

func NoStateMemo() StateMemo { return StateMemo{} }

func (m StateMemo) Has() bool                   { return m.has }
func (m StateMemo) CandleTime() time.Time       { return m.candleTime }
func (m StateMemo) Decision() strategy.Decision { return m.decision }

type State struct {
	params       Params
	day          StateDay
	position     int
	positionDate string
	memo         StateMemo
}

func NewState(params Params, day StateDay, position int, positionDate string, memo StateMemo) State {
	return State{params: params, day: day, position: position, positionDate: positionDate, memo: memo}
}

func (State) StrategyName() string   { return strategyName }
func (s State) Params() Params       { return s.params }
func (s State) Day() StateDay        { return s.day }
func (s State) Position() int        { return s.position }
func (s State) PositionDate() string { return s.positionDate }
func (s State) Memo() StateMemo      { return s.memo }

func stateBarsOf(w *window) []StateBar {
	if w == nil {
		return []StateBar{}
	}

	bars := make([]StateBar, 0, len(w.entries))
	for _, b := range w.entries {
		bars = append(bars, NewStateBar(b.candleTime, b.typicalPrice, b.close, b.volume))
	}

	return bars
}

func (r *Reversion) stateOf(s *series) State {
	day := NewStateDay(
		s.day.initialized,
		s.day.tradingDate,
		s.day.lastCandleTime,
		s.day.hasLastCandle,
		stateBarsOf(s.day.win),
	)

	memo := NoStateMemo()
	if s.memo.has {
		memo = NewStateMemo(s.memo.candleTime, s.memo.decision)
	}

	return NewState(r.params, day, s.position, s.positionDate, memo)
}

func (r *Reversion) seriesOf(state State) *series {
	win := newWindow(r.params.Window)
	for _, b := range state.Day().Bars() {
		win.add(bar{candleTime: b.CandleTime(), typicalPrice: b.TypicalPrice(), close: b.Close(), volume: b.Volume()})
	}

	s := &series{
		day: dayState{
			initialized:    state.Day().Initialized(),
			tradingDate:    state.Day().TradingDate(),
			win:            win,
			lastCandleTime: state.Day().LastCandleTime(),
			hasLastCandle:  state.Day().HasLastCandle(),
		},
		position:     state.Position(),
		positionDate: state.PositionDate(),
	}
	if state.Memo().Has() {
		s.memo = memo{has: true, candleTime: state.Memo().CandleTime(), decision: state.Memo().Decision()}
	}

	return s
}

func (r *Reversion) Snapshot(key market.SeriesKey) (strategy.StateSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s, ok := r.series[key]
	if !ok {
		return strategy.StateSnapshot{}, fmt.Errorf("vwap: no state for series %s/%s", key.RunID, key.Ticker)
	}

	return strategy.StateSnapshot{Key: key, Strategy: strategyName, State: r.stateOf(s)}, nil
}

func (r *Reversion) Restore(snapshot strategy.StateSnapshot) error {
	if snapshot.Strategy != strategyName {
		return fmt.Errorf("vwap: cannot restore state of strategy %q", snapshot.Strategy)
	}

	state, ok := snapshot.State.(State)
	if !ok {
		return fmt.Errorf("vwap: cannot restore state of type %T", snapshot.State)
	}

	if state.Params() != r.params {
		r.log().Warn("vwap params differ from the saved state, window is cut to the current capacity",
			"runId", snapshot.Key.RunID,
			"ticker", snapshot.Key.Ticker,
			"saved", state.Params(),
			"current", r.params,
		)
	}

	restored := r.seriesOf(state)

	r.mu.Lock()
	defer r.mu.Unlock()

	r.series[snapshot.Key] = restored

	return nil
}

func (r *Reversion) Forget(key market.SeriesKey) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.series, key)
}
