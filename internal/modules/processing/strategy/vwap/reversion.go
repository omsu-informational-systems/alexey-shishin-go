package vwap

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
)

type Reversion struct {
	Logger *slog.Logger

	params Params

	mu     sync.Mutex
	series map[market.SeriesKey]*series
}

type outcome struct {
	decision     strategy.Decision
	position     int
	positionDate string
}

func New(params Params) (*Reversion, error) {
	return NewWithLogger(params, nil)
}

func NewWithLogger(params Params, logger *slog.Logger) (*Reversion, error) {
	if err := params.Validate(); err != nil {
		return nil, err
	}

	return &Reversion{
		Logger: logger,
		params: params,
		series: make(map[market.SeriesKey]*series),
	}, nil
}

func (r *Reversion) log() *slog.Logger {
	if r.Logger != nil {
		return r.Logger
	}

	return slog.Default()
}

func (r *Reversion) seriesFor(candle market.Candle) *series {
	key := market.SeriesKeyOf(candle)

	s, ok := r.series[key]
	if !ok {
		s = newSeries(r.params.Window)
		r.series[key] = s
	}

	return s
}

func (r *Reversion) Advance(candle market.Candle) strategy.Decision {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := r.seriesFor(candle)

	ohlc, err := candle.Prices()
	if err != nil {
		return degradedDecision(ruleDegradedInput, fmt.Sprintf("некорректные данные свечи: %v", err))
	}

	b := barFrom(candle.CandleTime(), ohlc)

	tradingDate := candle.TradingDate()

	if !s.day.initialized {
		s.day = dayState{tradingDate: tradingDate, win: newWindow(r.params.Window), initialized: true}

		return r.ingestEvaluateAndCommit(s, candle, tradingDate, b, true)
	}

	if tradingDate < s.day.tradingDate {
		reason := fmt.Sprintf("дата свечи %s старше текущей даты серии %s", tradingDate, s.day.tradingDate)

		return degradedDecision(ruleDegradedStaleDate, reason)
	}

	if tradingDate == s.day.tradingDate {
		return r.advanceSameTradingDate(s, candle, tradingDate, b)
	}

	s.day = dayState{tradingDate: tradingDate, win: newWindow(r.params.Window), initialized: true}

	return r.ingestEvaluateAndCommit(s, candle, tradingDate, b, true)
}

func (r *Reversion) advanceSameTradingDate(
	s *series,
	candle market.Candle,
	tradingDate string,
	b bar,
) strategy.Decision {
	if !s.day.hasLastCandle {
		return r.ingestEvaluateAndCommit(s, candle, tradingDate, b, true)
	}

	if candle.CandleTime().Before(s.day.lastCandleTime) {
		reason := fmt.Sprintf("время свечи %s раньше последней обработанной %s", candle.CandleTime(), s.day.lastCandleTime)

		return degradedDecision(ruleDegradedOrder, reason)
	}

	if candle.CandleTime().Equal(s.day.lastCandleTime) {
		if s.memo.has && s.memo.candleTime.Equal(candle.CandleTime()) {
			return s.memo.decision
		}

		return r.ingestEvaluateAndCommit(s, candle, tradingDate, b, false)
	}

	return r.ingestEvaluateAndCommit(s, candle, tradingDate, b, true)
}

func (r *Reversion) Observe(candle market.Candle) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := r.seriesFor(candle)

	ohlc, err := candle.Prices()
	if err != nil {
		return
	}

	b := barFrom(candle.CandleTime(), ohlc)

	tradingDate := candle.TradingDate()

	switch {
	case !s.day.initialized:
		s.day = dayState{tradingDate: tradingDate, win: newWindow(r.params.Window), initialized: true}
	case tradingDate < s.day.tradingDate:
		return
	case tradingDate > s.day.tradingDate:
		s.day = dayState{tradingDate: tradingDate, win: newWindow(r.params.Window), initialized: true}
	case s.day.hasLastCandle:
		if candle.CandleTime().Before(s.day.lastCandleTime) || candle.CandleTime().Equal(s.day.lastCandleTime) {
			return
		}
	}

	s.day.win.add(b)
	s.day.lastCandleTime = candle.CandleTime()
	s.day.hasLastCandle = true
}

func (r *Reversion) ingestEvaluateAndCommit(
	s *series,
	candle market.Candle,
	tradingDate string,
	b bar,
	shouldIngest bool,
) strategy.Decision {
	if shouldIngest {
		s.day.win.add(b)
	}

	s.day.lastCandleTime = candle.CandleTime()
	s.day.hasLastCandle = true

	snapshot := *s
	out := r.evaluate(snapshot, candle, tradingDate, b)
	r.commit(s, candle.CandleTime(), out)

	return out.decision
}

func (*Reversion) commit(s *series, candleTime time.Time, out outcome) {
	s.position = out.position
	s.positionDate = out.positionDate
	s.memo = memo{has: true, candleTime: candleTime, decision: out.decision}
}

func (r *Reversion) decisionContextFor(
	s series,
	candle market.Candle,
	tradingDate, phase string,
	positionBefore int,
) decisionContext {
	ctx := decisionContext{
		tradingDate:    tradingDate,
		sessionPhase:   phase,
		candleTime:     candle.CandleTime(),
		windowLen:      s.day.win.len(),
		windowCapacity: r.params.Window,
		minCandles:     r.params.MinCandles,
		positionBefore: positionBefore,
		isWarmup:       candle.IsWarmup(),
	}
	if from, ok := s.day.win.from(); ok {
		ctx.windowFrom = from
		ctx.hasWindowFrom = true
	}

	return ctx
}

func (r *Reversion) evaluateWarmup(
	ctx *decisionContext, s series, candle market.Candle, phase, tradingDate string, positionBefore int,
) outcome {
	ctx.rule = ruleWarmup
	reason := fmt.Sprintf(
		"прогрев: %d из %d свечей, isWarmup=%v, фаза=%s, дата=%s",
		ctx.windowLen, r.params.MinCandles, candle.IsWarmup(), phase, tradingDate,
	)
	decision := holdDecision(ctx, reason, positionBefore)

	return outcome{decision: decision, position: positionBefore, positionDate: s.positionDate}
}

func (*Reversion) evaluateZeroVolume(
	ctx *decisionContext, s series, b bar, phase, tradingDate string, positionBefore int,
) outcome {
	ctx.rule = ruleZeroVolume
	reason := fmt.Sprintf(
		"нулевой суммарный объём окна: close=%.6f, фаза=%s, дата=%s", round6(b.close), phase, tradingDate,
	)
	decision := holdDecision(ctx, reason, positionBefore)

	return outcome{decision: decision, position: positionBefore, positionDate: s.positionDate}
}

func (r *Reversion) evaluate(s series, candle market.Candle, tradingDate string, b bar) outcome {
	phase := string(candle.SessionPhase())
	positionBefore := s.position
	carryOver := s.position != 0 && s.positionDate < tradingDate

	ctx := r.decisionContextFor(s, candle, tradingDate, phase, positionBefore)

	mustExitForSession := phase == string(market.SessionPhaseFlatten) ||
		phase == string(market.SessionPhaseOutsideMainSession) ||
		carryOver

	if positionBefore != 0 && mustExitForSession {
		return r.evaluateSessionExit(&ctx, positionBefore, phase, tradingDate)
	}

	if candle.IsWarmup() || ctx.windowLen < r.params.MinCandles {
		return r.evaluateWarmup(&ctx, s, candle, phase, tradingDate, positionBefore)
	}

	vwapValue, ok := s.day.win.vwap()
	if !ok {
		return r.evaluateZeroVolume(&ctx, s, b, phase, tradingDate, positionBefore)
	}

	deviation := (b.close - vwapValue) / vwapValue

	if positionBefore != 0 {
		return r.evaluateOpenPosition(&ctx, positionBefore, s.positionDate, phase, tradingDate, vwapValue, b.close, deviation)
	}

	return r.evaluateEntry(&ctx, s.positionDate, phase, tradingDate, vwapValue, b.close, deviation)
}

func (*Reversion) evaluateSessionExit(ctx *decisionContext, positionBefore int, phase, tradingDate string) outcome {
	rule := ruleExitDateRollover

	switch phase {
	case string(market.SessionPhaseFlatten):
		rule = ruleExitFlatten
	case string(market.SessionPhaseOutsideMainSession):
		rule = ruleExitOutsideSession
	}

	ctx.rule = rule
	signal := closingSignal(positionBefore)
	qty := closingQuantity(positionBefore)
	reason := fmt.Sprintf(
		"принудительное закрытие позиции %s (%d лотов): фаза=%s, дата=%s, правило=%s",
		positionSide(positionBefore), qty, phase, tradingDate, rule,
	)
	decision := closeDecision(ctx, signal, qty, reason)

	return outcome{decision: decision, position: 0, positionDate: ""}
}

func (r *Reversion) evaluateOpenPosition(
	ctx *decisionContext,
	positionBefore int,
	positionDate, phase, tradingDate string,
	vwapValue, closePrice, deviation float64,
) outcome {
	exit := (positionBefore > 0 && deviation >= -r.params.ExitDeviation) ||
		(positionBefore < 0 && deviation <= r.params.ExitDeviation)
	if exit {
		ctx.rule = ruleExitReversion
		signal := closingSignal(positionBefore)
		qty := closingQuantity(positionBefore)
		decision := exitReversionDecision(
			ctx, signal, qty, vwapValue, closePrice, deviation, r.params.ExitDeviation, r.params.EntryDeviation,
		)

		return outcome{decision: decision, position: 0, positionDate: ""}
	}

	ctx.rule = ruleHoldPosition
	reason := fmt.Sprintf(
		"удержание позиции %s: close=%.6f, vwap=%.6f, отклонение=%.6f не достигло порога выхода %.6f, фаза=%s, дата=%s",
		positionSide(positionBefore), round6(closePrice), round6(vwapValue), round6(deviation),
		round6(r.params.ExitDeviation), phase, tradingDate,
	)
	decision := holdDecision(ctx, reason, positionBefore)

	return outcome{decision: decision, position: positionBefore, positionDate: positionDate}
}

func (r *Reversion) evaluateEntry(
	ctx *decisionContext,
	positionDate, phase, tradingDate string,
	vwapValue, closePrice, deviation float64,
) outcome {
	if !market.SessionPhase(phase).AllowsEntries() {
		ctx.rule = ruleEntryBlockedPhase
		reason := fmt.Sprintf(
			"вход запрещён в фазе %q: close=%.6f, vwap=%.6f, отклонение=%.6f, дата=%s",
			phase, round6(closePrice), round6(vwapValue), round6(deviation), tradingDate,
		)
		decision := holdDecision(ctx, reason, 0)

		return outcome{decision: decision, position: 0, positionDate: positionDate}
	}

	if deviation <= -r.params.EntryDeviation {
		return r.evaluateLongEntry(ctx, tradingDate, vwapValue, closePrice, deviation)
	}

	if deviation >= r.params.EntryDeviation {
		return r.evaluateShortEntry(ctx, positionDate, phase, tradingDate, vwapValue, closePrice, deviation)
	}

	ctx.rule = ruleNoSignal
	reason := fmt.Sprintf(
		"нет сигнала: close=%.6f, vwap=%.6f, отклонение=%.6f внутри порога входа %.6f, фаза=%s, дата=%s",
		round6(closePrice), round6(vwapValue), round6(deviation), round6(r.params.EntryDeviation), phase, tradingDate,
	)
	decision := holdDecision(ctx, reason, 0)

	return outcome{decision: decision, position: 0, positionDate: positionDate}
}

func (r *Reversion) evaluateLongEntry(
	ctx *decisionContext,
	tradingDate string,
	vwapValue, closePrice, deviation float64,
) outcome {
	ctx.rule = ruleEntryBuy
	decision := entryDecision(ctx, entryDecisionParams{
		signal:         strategy.SignalBuy,
		lots:           r.params.EntryLots,
		positionAfter:  r.params.EntryLots,
		vwapValue:      vwapValue,
		closePrice:     closePrice,
		deviation:      deviation,
		entryThreshold: r.params.EntryDeviation,
		exitThreshold:  r.params.ExitDeviation,
	})

	return outcome{decision: decision, position: r.params.EntryLots, positionDate: tradingDate}
}

func (r *Reversion) evaluateShortEntry(
	ctx *decisionContext,
	positionDate, phase, tradingDate string,
	vwapValue, closePrice, deviation float64,
) outcome {
	if !r.params.AllowShort {
		ctx.rule = ruleShortDisabled
		reason := fmt.Sprintf(
			"короткая продажа отключена: close=%.6f, vwap=%.6f, отклонение=%.6f превышает порог %.6f, фаза=%s, дата=%s",
			round6(closePrice), round6(vwapValue), round6(deviation), round6(r.params.EntryDeviation), phase, tradingDate,
		)
		decision := holdDecision(ctx, reason, 0)

		return outcome{decision: decision, position: 0, positionDate: positionDate}
	}

	ctx.rule = ruleEntrySell
	decision := entryDecision(ctx, entryDecisionParams{
		signal:         strategy.SignalSell,
		lots:           r.params.EntryLots,
		positionAfter:  -r.params.EntryLots,
		vwapValue:      vwapValue,
		closePrice:     closePrice,
		deviation:      deviation,
		entryThreshold: r.params.EntryDeviation,
		exitThreshold:  r.params.ExitDeviation,
	})

	return outcome{decision: decision, position: -r.params.EntryLots, positionDate: tradingDate}
}
