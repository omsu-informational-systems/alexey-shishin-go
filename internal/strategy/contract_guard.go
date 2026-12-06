package strategy

import (
	"fmt"
	"log/slog"
	"math"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type ContractGuard struct {
	Next   Strategy
	Logger *slog.Logger
}

func NewContractGuard(next Strategy, logger *slog.Logger) *ContractGuard {
	return &ContractGuard{Next: next, Logger: logger}
}

func (g *ContractGuard) log() *slog.Logger {
	if g.Logger != nil {
		return g.Logger
	}
	return slog.Default()
}

func (g *ContractGuard) Decide(candle events.CandleClosedPayload) (decision Decision) {
	defer func() {
		if r := recover(); r != nil {
			g.log().Error("strategy decide panicked, falling back to HOLD",
				"ticker", candle.Instrument.Ticker,
				"runId", candle.RunID,
				"sequenceNumber", candle.SequenceNumber,
				"panic", fmt.Sprintf("%v", r),
			)
			decision = degradedHold("стратегия аварийно завершилась (panic), решение заменено на HOLD")
		}
	}()

	raw := g.Next.Decide(candle)
	if violation := validateDecision(raw); violation != "" {
		g.log().Error("strategy produced an invalid decision, replacing with HOLD",
			"ticker", candle.Instrument.Ticker,
			"runId", candle.RunID,
			"sequenceNumber", candle.SequenceNumber,
			"violation", violation,
		)
		return degradedHold(fmt.Sprintf("решение стратегии нарушает контракт (%s), заменено на HOLD", violation))
	}
	return raw
}

func degradedHold(reason string) Decision {
	return Decision{
		Signal:            events.SignalHold,
		Confidence:        0,
		SuggestedQuantity: 0,
		DataQuality:       events.DataQualityDegraded,
		Reason:            reason,
		Metadata:          map[string]any{"rule": "CONTRACT_VIOLATION"},
	}
}

func validateDecision(d Decision) string {
	switch d.Signal {
	case events.SignalBuy, events.SignalSell, events.SignalHold:
	default:
		return fmt.Sprintf("неизвестный signal %q", d.Signal)
	}

	if math.IsNaN(d.Confidence) || math.IsInf(d.Confidence, 0) || d.Confidence < 0 || d.Confidence > 1 {
		return fmt.Sprintf("confidence вне диапазона [0,1] или не число: %v", d.Confidence)
	}

	if d.SuggestedQuantity < 0 {
		return fmt.Sprintf("suggestedQuantity отрицательно: %d", d.SuggestedQuantity)
	}
	if d.Signal == events.SignalHold && d.SuggestedQuantity != 0 {
		return fmt.Sprintf("HOLD с ненулевым suggestedQuantity: %d", d.SuggestedQuantity)
	}
	if (d.Signal == events.SignalBuy || d.Signal == events.SignalSell) && d.SuggestedQuantity <= 0 {
		return fmt.Sprintf("%s с suggestedQuantity <= 0: %d", d.Signal, d.SuggestedQuantity)
	}

	switch d.DataQuality {
	case events.DataQualityOK, events.DataQualityDegraded:
	default:
		return fmt.Sprintf("dataQuality не из OK/DEGRADED: %q", d.DataQuality)
	}

	if d.Reason == "" {
		return "пустой reason"
	}

	if violation := validateMetadataNumbers(d.Metadata); violation != "" {
		return violation
	}

	if positionEffect, ok := d.Metadata[events.MetadataKeyPositionEffect]; ok {
		if positionEffect != events.PositionEffectClose {
			return fmt.Sprintf("неизвестный positionEffect %v", positionEffect)
		}
		target, hasTarget := d.Metadata[events.MetadataKeyTargetPosition]
		if !hasTarget || !isZero(target) {
			return "positionEffect=CLOSE без targetPosition=0"
		}
		if d.Signal == events.SignalHold {
			return "positionEffect=CLOSE при signal=HOLD"
		}
	}

	return ""
}

func isZero(v any) bool {
	switch n := v.(type) {
	case int:
		return n == 0
	case int64:
		return n == 0
	case float64:
		return n == 0
	default:
		return false
	}
}

func validateMetadataNumbers(metadata map[string]any) string {
	for key, v := range metadata {
		f, ok := v.(float64)
		if !ok {
			continue
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Sprintf("metadata[%q] не конечное число: %v", key, f)
		}
	}
	return ""
}
