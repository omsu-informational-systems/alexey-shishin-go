package vwap

import (
	"fmt"
	"math"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

const strategyName = "vwap-reversion"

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
	return math.Round(v*1e6) / 1e6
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

func (c decisionContext) baseMetadata() map[string]any {
	m := map[string]any{
		"strategy":       strategyName,
		"rule":           c.rule,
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

func degradedDecision(rule, reason string) strategy.Decision {
	return strategy.Decision{
		Signal:            events.SignalHold,
		Confidence:        0,
		SuggestedQuantity: 0,
		DataQuality:       events.DataQualityDegraded,
		Reason:            reason,
		Metadata: map[string]any{
			"strategy": strategyName,
			"rule":     rule,
		},
	}
}

func holdDecision(ctx decisionContext, reason string, positionAfter int) strategy.Decision {
	m := ctx.baseMetadata()
	m["positionAfter"] = positionAfter
	return strategy.Decision{
		Signal:            events.SignalHold,
		Confidence:        0,
		SuggestedQuantity: 0,
		DataQuality:       events.DataQualityOK,
		Reason:            reason,
		Metadata:          m,
	}
}

func closeDecision(ctx decisionContext, signal string, quantity int, reason string) strategy.Decision {
	m := ctx.baseMetadata()
	m["positionAfter"] = 0
	m[events.MetadataKeyPositionEffect] = events.PositionEffectClose
	m[events.MetadataKeyTargetPosition] = 0
	return strategy.Decision{
		Signal:            signal,
		Confidence:        1,
		SuggestedQuantity: quantity,
		DataQuality:       events.DataQualityOK,
		Reason:            reason,
		Metadata:          m,
	}
}

func entryDecision(ctx decisionContext, signal string, lots int, positionAfter int, vwapValue, closePrice, deviation, entryThreshold, exitThreshold float64) strategy.Decision {
	confidence := clamp01(math.Abs(deviation) / (entryConfidenceMultiplier * entryThreshold))
	m := ctx.baseMetadata()
	m["positionAfter"] = positionAfter
	m["vwap"] = round6(vwapValue)
	m["close"] = round6(closePrice)
	m["deviation"] = round6(deviation)
	m["entryThreshold"] = round6(entryThreshold)
	m["exitThreshold"] = round6(exitThreshold)
	reason := fmt.Sprintf(
		"вход %s: close=%.6f, vwap=%.6f, отклонение=%.6f превышает порог входа %.6f, фаза=%s, дата=%s",
		signal, round6(closePrice), round6(vwapValue), round6(deviation), round6(entryThreshold), ctx.sessionPhase, ctx.tradingDate,
	)
	return strategy.Decision{
		Signal:            signal,
		Confidence:        confidence,
		SuggestedQuantity: lots,
		DataQuality:       events.DataQualityOK,
		Reason:            reason,
		Metadata:          m,
	}
}

func exitReversionDecision(ctx decisionContext, signal string, quantity int, vwapValue, closePrice, deviation, exitThreshold, entryThreshold float64) strategy.Decision {
	a := -deviation
	if ctx.positionBefore < 0 {
		a = deviation
	}
	confidence := clamp01(1 - a/entryThreshold)
	m := ctx.baseMetadata()
	m["positionAfter"] = 0
	m[events.MetadataKeyPositionEffect] = events.PositionEffectClose
	m[events.MetadataKeyTargetPosition] = 0
	m["vwap"] = round6(vwapValue)
	m["close"] = round6(closePrice)
	m["deviation"] = round6(deviation)
	m["exitThreshold"] = round6(exitThreshold)
	reason := fmt.Sprintf(
		"возврат к vwap: close=%.6f, vwap=%.6f, отклонение=%.6f вернулось за порог выхода %.6f, фаза=%s, дата=%s",
		round6(closePrice), round6(vwapValue), round6(deviation), round6(exitThreshold), ctx.sessionPhase, ctx.tradingDate,
	)
	return strategy.Decision{
		Signal:            signal,
		Confidence:        confidence,
		SuggestedQuantity: quantity,
		DataQuality:       events.DataQualityOK,
		Reason:            reason,
		Metadata:          m,
	}
}
