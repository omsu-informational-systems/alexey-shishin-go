package vwap

import (
	"fmt"
	"math"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
)

const strategyName = "vwap-reversion"

func StrategyName() string { return strategyName }

const (
	ruleDegradedInput      = "DEGRADED_INPUT"
	ruleDegradedStaleDate  = "DEGRADED_STALE_DATE"
	ruleDegradedOrder      = "DEGRADED_ORDER"
	ruleWarmup             = "WARMUP"
	ruleZeroVolume         = "ZERO_VOLUME"
	ruleEntryBlockedPhase  = "ENTRY_BLOCKED_PHASE"
	ruleEntryBuy           = "ENTRY_BUY"
	ruleEntrySell          = "ENTRY_SELL"
	ruleShortDisabled      = "SHORT_DISABLED"
	ruleNoSignal           = "NO_SIGNAL"
	ruleHoldPosition       = "HOLD_POSITION"
	ruleExitReversion      = "EXIT_REVERSION"
	ruleExitFlatten        = "EXIT_FLATTEN"
	ruleExitOutsideSession = "EXIT_OUTSIDE_SESSION"
	ruleExitDateRollover   = "EXIT_DATE_ROLLOVER"
)

const entryConfidenceMultiplier = 2.0

const round6Factor = 1e6

func clamp01(v float64) float64 {
	switch {
	case math.IsNaN(v):
		return 0
	case v < 0:
		return 0
	case v > 1:
		return 1
	default:
		return v
	}
}

func round6(v float64) float64 {
	return math.Round(v*round6Factor) / round6Factor
}

type decisionContext struct {
	rule           string
	tradingDate    string
	sessionPhase   string
	candleTime     time.Time
	windowLen      int
	windowCapacity int
	minCandles     int
	windowFrom     time.Time
	hasWindowFrom  bool
	positionBefore int
	isWarmup       bool
}

func (c *decisionContext) baseDiagnostics() map[string]any {
	m := map[string]any{
		"strategy":       strategyName,
		"warmup":         c.isWarmup || c.windowLen < c.minCandles,
		"windowSize":     c.windowLen,
		"minCandles":     c.minCandles,
		"windowCapacity": c.windowCapacity,
		"tradingDate":    c.tradingDate,
		"sessionPhase":   c.sessionPhase,
		"candleTime":     c.candleTime,
		"position":       c.positionBefore,
	}
	if c.hasWindowFrom {
		m["windowFrom"] = c.windowFrom
	}

	return m
}

func diagnosticsOf(values map[string]any) strategy.Diagnostics {
	d, err := strategy.NewDiagnostics(values)
	if err != nil {
		panic(err)
	}

	return d
}

func mustHold(dataQuality strategy.DataQuality, reason, rule string, values map[string]any) strategy.Decision {
	d, err := strategy.NewHold(dataQuality, reason, strategy.Rule(rule), diagnosticsOf(values))
	if err != nil {
		panic(err)
	}

	return d
}

func mustEntry(
	signal strategy.Signal, confidence float64, quantity int, reason, rule string, values map[string]any,
) strategy.Decision {
	d, err := strategy.NewEntry(signal, confidence, quantity, reason, strategy.Rule(rule), diagnosticsOf(values))
	if err != nil {
		panic(err)
	}

	return d
}

func mustClose(
	signal strategy.Signal, confidence float64, quantity int, reason, rule string, values map[string]any,
) strategy.Decision {
	d, err := strategy.NewClose(signal, confidence, quantity, reason, strategy.Rule(rule), diagnosticsOf(values))
	if err != nil {
		panic(err)
	}

	return d
}

func degradedDecision(rule, reason string) strategy.Decision {
	return mustHold(strategy.DataQualityDegraded, reason, rule, map[string]any{"strategy": strategyName})
}

func holdDecision(ctx *decisionContext, reason string, positionAfter int) strategy.Decision {
	m := ctx.baseDiagnostics()
	m["positionAfter"] = positionAfter

	return mustHold(strategy.DataQualityOK, reason, ctx.rule, m)
}

func closeDecision(ctx *decisionContext, signal strategy.Signal, quantity int, reason string) strategy.Decision {
	m := ctx.baseDiagnostics()
	m["positionAfter"] = 0

	return mustClose(signal, 1, quantity, reason, ctx.rule, m)
}

type entryDecisionParams struct {
	signal         strategy.Signal
	lots           int
	positionAfter  int
	vwapValue      float64
	closePrice     float64
	deviation      float64
	entryThreshold float64
	exitThreshold  float64
}

func entryDecision(ctx *decisionContext, p entryDecisionParams) strategy.Decision {
	signal, lots, positionAfter := p.signal, p.lots, p.positionAfter
	vwapValue, closePrice, deviation := p.vwapValue, p.closePrice, p.deviation
	entryThreshold, exitThreshold := p.entryThreshold, p.exitThreshold

	confidence := clamp01(math.Abs(deviation) / (entryConfidenceMultiplier * entryThreshold))
	m := ctx.baseDiagnostics()
	m["positionAfter"] = positionAfter
	m["vwap"] = round6(vwapValue)
	m["close"] = round6(closePrice)
	m["deviation"] = round6(deviation)
	m["entryThreshold"] = round6(entryThreshold)
	m["exitThreshold"] = round6(exitThreshold)
	reason := fmt.Sprintf(
		"вход %s: close=%.6f, vwap=%.6f, отклонение=%.6f превышает порог входа %.6f, фаза=%s, дата=%s",
		signal, round6(closePrice), round6(vwapValue), round6(deviation), round6(entryThreshold),
		ctx.sessionPhase, ctx.tradingDate,
	)

	return mustEntry(signal, confidence, lots, reason, ctx.rule, m)
}

func exitReversionDecision(
	ctx *decisionContext,
	signal strategy.Signal,
	quantity int,
	vwapValue, closePrice, deviation, exitThreshold, entryThreshold float64,
) strategy.Decision {
	a := -deviation
	if ctx.positionBefore < 0 {
		a = deviation
	}

	confidence := clamp01(1 - a/entryThreshold)
	m := ctx.baseDiagnostics()
	m["positionAfter"] = 0
	m["vwap"] = round6(vwapValue)
	m["close"] = round6(closePrice)
	m["deviation"] = round6(deviation)
	m["exitThreshold"] = round6(exitThreshold)
	reason := fmt.Sprintf(
		"возврат к vwap: close=%.6f, vwap=%.6f, отклонение=%.6f вернулось за порог выхода %.6f, фаза=%s, дата=%s",
		round6(closePrice), round6(vwapValue), round6(deviation), round6(exitThreshold), ctx.sessionPhase, ctx.tradingDate,
	)

	return mustClose(signal, confidence, quantity, reason, ctx.rule, m)
}
