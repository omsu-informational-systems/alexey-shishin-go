package strategy

import (
	"fmt"
	"log/slog"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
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

func (g *ContractGuard) Advance(candle market.Candle) Decision {
	outcome := g.advanceGuarded(candle)

	return outcome.decision
}

type guardedOutcome struct {
	decision Decision
}

func (g *ContractGuard) advanceGuarded(candle market.Candle) guardedOutcome {
	result := guardedOutcome{}

	func() {
		defer func() {
			if r := recover(); r != nil {
				g.log().Error("strategy decide panicked, falling back to HOLD",
					"ticker", candle.Instrument().Ticker,
					"runId", candle.RunID(),
					"sequenceNumber", candle.SequenceNumber(),
					"panic", fmt.Sprintf("%v", r),
				)

				result.decision = degradedHold(
					"стратегия аварийно завершилась (panic), решение заменено на HOLD",
				)
			}
		}()

		raw := g.Next.Advance(candle)

		if err := validateRawDecision(raw); err != nil {
			g.log().Error("strategy produced an invalid decision, replacing with HOLD",
				"ticker", candle.Instrument().Ticker,
				"runId", candle.RunID(),
				"sequenceNumber", candle.SequenceNumber(),
				"violation", err.Error(),
			)

			result.decision = degradedHold(
				fmt.Sprintf("решение стратегии нарушает контракт (%s), заменено на HOLD", err.Error()),
			)

			return
		}

		result.decision = raw
	}()

	return result
}

func validateRawDecision(raw Decision) error {
	positionEffect, _ := raw.PositionEffect()
	targetPosition, hasTargetPosition := raw.TargetPosition()

	_, err := NewDecision(
		raw.Signal(),
		raw.Confidence(),
		raw.SuggestedQuantity(),
		raw.DataQuality(),
		raw.Reason(),
		positionEffect,
		targetPosition,
		hasTargetPosition,
		raw.Rule(),
		raw.Diagnostics(),
	)

	return err
}

func degradedHold(reason string) Decision {
	d, err := NewHold(DataQualityDegraded, reason, Rule("CONTRACT_VIOLATION"), Diagnostics{})
	if err != nil {
		panic(err)
	}

	return d
}
