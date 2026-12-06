package vwap

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

type Reversion struct {
	Logger *slog.Logger

	params Params

	mu     sync.Mutex
	series map[seriesKey]*series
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
		series: make(map[seriesKey]*series),
	}, nil
}

func (r *Reversion) log() *slog.Logger {
	if r.Logger != nil {
		return r.Logger
	}
	return slog.Default()
}

func (r *Reversion) seriesFor(payload events.CandleClosedPayload) *series {
	key := seriesKey{runID: payload.RunID, ticker: payload.Instrument.Ticker}
	s, ok := r.series[key]
	if !ok {
		s = newSeries(r.params.Window)
		r.series[key] = s
	}
	return s
}

func (r *Reversion) Decide(payload events.CandleClosedPayload) strategy.Decision {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := r.seriesFor(payload)

	b, err := parseBar(payload)
	if err != nil {
		return degradedDecision(ruleDegradedInput, fmt.Sprintf("некорректные данные свечи: %v", err))
	}

	tradingDate := tradingDateOf(payload)

	if !s.day.initialized {
		s.day = dayState{tradingDate: tradingDate, win: newWindow(r.params.Window), initialized: true}
		return r.evaluate(s, payload, tradingDate, b, true)
	}

	if tradingDate < s.day.tradingDate {
		return degradedDecision(ruleDegradedStaleDate, fmt.Sprintf("дата свечи %s старше текущей даты серии %s", tradingDate, s.day.tradingDate))
	}

	if tradingDate == s.day.tradingDate {
		if s.day.hasLastCandle {
			if payload.CandleTime.Before(s.day.lastCandleTime) {
				return degradedDecision(ruleDegradedOrder, fmt.Sprintf("время свечи %s раньше последней обработанной %s", payload.CandleTime, s.day.lastCandleTime))
			}
			if payload.CandleTime.Equal(s.day.lastCandleTime) {
				if s.memo.has && s.memo.candleTime.Equal(payload.CandleTime) {
					return s.memo.decision
				}
				return r.evaluate(s, payload, tradingDate, b, false)
			}
		}
		return r.evaluate(s, payload, tradingDate, b, true)
	}

	s.day = dayState{tradingDate: tradingDate, win: newWindow(r.params.Window), initialized: true}
	return r.evaluate(s, payload, tradingDate, b, true)
}

func (r *Reversion) Observe(payload events.CandleClosedPayload) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := r.seriesFor(payload)

	b, err := parseBar(payload)
	if err != nil {
		return
	}

	tradingDate := tradingDateOf(payload)

	if !s.day.initialized {
		s.day = dayState{tradingDate: tradingDate, win: newWindow(r.params.Window), initialized: true}
	} else if tradingDate < s.day.tradingDate {
		return
	} else if tradingDate > s.day.tradingDate {
		s.day = dayState{tradingDate: tradingDate, win: newWindow(r.params.Window), initialized: true}
	} else if s.day.hasLastCandle {
		if payload.CandleTime.Before(s.day.lastCandleTime) || payload.CandleTime.Equal(s.day.lastCandleTime) {
			return
		}
	}

	s.day.win.add(b)
	s.day.lastCandleTime = payload.CandleTime
	s.day.hasLastCandle = true
}

func (r *Reversion) saveMemo(s *series, candleTime time.Time, decision strategy.Decision) {
	s.memo = memo{has: true, candleTime: candleTime, decision: decision}
}

func (r *Reversion) evaluate(s *series, payload events.CandleClosedPayload, tradingDate string, b bar, shouldIngest bool) strategy.Decision {
	if shouldIngest {
		s.day.win.add(b)
	}
	s.day.lastCandleTime = payload.CandleTime
	s.day.hasLastCandle = true

	phase := payload.SessionPhase
	positionBefore := s.position
	carryOver := s.position != 0 && s.positionDate < tradingDate

	ctx := decisionContext{
		tradingDate:    tradingDate,
		sessionPhase:   phase,
		candleTime:     payload.CandleTime,
		windowLen:      s.day.win.len(),
		windowCapacity: r.params.Window,
		minCandles:     r.params.MinCandles,
		positionBefore: positionBefore,
		isWarmup:       payload.IsWarmup,
	}
	if from, ok := s.day.win.from(); ok {
		ctx.windowFrom = from
		ctx.hasWindowFrom = true
	}

	if positionBefore != 0 && (phase == events.SessionPhaseFlatten || phase == events.SessionPhaseOutsideMainSession || carryOver) {
		rule := ruleExitDateRollover
		switch phase {
		case events.SessionPhaseFlatten:
			rule = ruleExitFlatten
		case events.SessionPhaseOutsideMainSession:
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
		s.position = 0
		s.positionDate = ""
		r.saveMemo(s, payload.CandleTime, decision)
		return decision
	}

	if payload.IsWarmup || ctx.windowLen < r.params.MinCandles {
		ctx.rule = ruleWarmup
		reason := fmt.Sprintf(
			"прогрев: %d из %d свечей, isWarmup=%v, фаза=%s, дата=%s",
			ctx.windowLen, r.params.MinCandles, payload.IsWarmup, phase, tradingDate,
		)
		decision := holdDecision(ctx, reason, positionBefore)
		r.saveMemo(s, payload.CandleTime, decision)
		return decision
	}

	vwapValue, ok := s.day.win.vwap()
	if !ok {
		ctx.rule = ruleZeroVolume
		reason := fmt.Sprintf("нулевой суммарный объём окна: close=%.6f, фаза=%s, дата=%s", round6(b.close), phase, tradingDate)
		decision := holdDecision(ctx, reason, positionBefore)
		r.saveMemo(s, payload.CandleTime, decision)
		return decision
	}

	deviation := (b.close - vwapValue) / vwapValue

	if positionBefore != 0 {
		exit := (positionBefore > 0 && deviation >= -r.params.ExitDeviation) ||
			(positionBefore < 0 && deviation <= r.params.ExitDeviation)
		if exit {
			ctx.rule = ruleExitReversion
			signal := closingSignal(positionBefore)
			qty := closingQuantity(positionBefore)
			decision := exitReversionDecision(ctx, signal, qty, vwapValue, b.close, deviation, r.params.ExitDeviation, r.params.EntryDeviation)
			s.position = 0
			s.positionDate = ""
			r.saveMemo(s, payload.CandleTime, decision)
			return decision
		}
		ctx.rule = ruleHoldPosition
		reason := fmt.Sprintf(
			"удержание позиции %s: close=%.6f, vwap=%.6f, отклонение=%.6f не достигло порога выхода %.6f, фаза=%s, дата=%s",
			positionSide(positionBefore), round6(b.close), round6(vwapValue), round6(deviation), round6(r.params.ExitDeviation), phase, tradingDate,
		)
		decision := holdDecision(ctx, reason, positionBefore)
		r.saveMemo(s, payload.CandleTime, decision)
		return decision
	}

	if !entriesAllowed(phase) {
		ctx.rule = ruleEntryBlockedPhase
		reason := fmt.Sprintf(
			"вход запрещён в фазе %q: close=%.6f, vwap=%.6f, отклонение=%.6f, дата=%s",
			phase, round6(b.close), round6(vwapValue), round6(deviation), tradingDate,
		)
		decision := holdDecision(ctx, reason, 0)
		r.saveMemo(s, payload.CandleTime, decision)
		return decision
	}

	if deviation <= -r.params.EntryDeviation {
		ctx.rule = ruleEntryBuy
		decision := entryDecision(ctx, events.SignalBuy, r.params.EntryLots, r.params.EntryLots, vwapValue, b.close, deviation, r.params.EntryDeviation, r.params.ExitDeviation)
		s.position = r.params.EntryLots
		s.positionDate = tradingDate
		r.saveMemo(s, payload.CandleTime, decision)
		return decision
	}

	if deviation >= r.params.EntryDeviation {
		if !r.params.AllowShort {
			ctx.rule = ruleShortDisabled
			reason := fmt.Sprintf(
				"короткая продажа отключена: close=%.6f, vwap=%.6f, отклонение=%.6f превышает порог %.6f, фаза=%s, дата=%s",
				round6(b.close), round6(vwapValue), round6(deviation), round6(r.params.EntryDeviation), phase, tradingDate,
			)
			decision := holdDecision(ctx, reason, 0)
			r.saveMemo(s, payload.CandleTime, decision)
			return decision
		}
		ctx.rule = ruleEntrySell
		decision := entryDecision(ctx, events.SignalSell, r.params.EntryLots, -r.params.EntryLots, vwapValue, b.close, deviation, r.params.EntryDeviation, r.params.ExitDeviation)
		s.position = -r.params.EntryLots
		s.positionDate = tradingDate
		r.saveMemo(s, payload.CandleTime, decision)
		return decision
	}

	ctx.rule = ruleNoSignal
	reason := fmt.Sprintf(
		"нет сигнала: close=%.6f, vwap=%.6f, отклонение=%.6f внутри порога входа %.6f, фаза=%s, дата=%s",
		round6(b.close), round6(vwapValue), round6(deviation), round6(r.params.EntryDeviation), phase, tradingDate,
	)
	decision := holdDecision(ctx, reason, 0)
	r.saveMemo(s, payload.CandleTime, decision)
	return decision
}
