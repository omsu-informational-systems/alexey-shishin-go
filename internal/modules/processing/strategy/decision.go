package strategy

import (
	"errors"
	"fmt"
	"math"
)

type Decision struct {
	signal            Signal
	confidence        float64
	suggestedQuantity int
	dataQuality       DataQuality
	reason            string
	positionEffect    PositionEffect
	targetPosition    int
	hasTargetPosition bool
	rule              Rule
	diagnostics       Diagnostics
}

func NewDecision(
	signal Signal,
	confidence float64,
	suggestedQuantity int,
	dataQuality DataQuality,
	reason string,
	positionEffect PositionEffect,
	targetPosition int,
	hasTargetPosition bool,
	rule Rule,
	diagnostics Diagnostics,
) (Decision, error) {
	fields := decisionFields{
		signal:            signal,
		confidence:        confidence,
		quantity:          suggestedQuantity,
		dataQuality:       dataQuality,
		reason:            reason,
		positionEffect:    positionEffect,
		targetPosition:    targetPosition,
		hasTargetPosition: hasTargetPosition,
	}

	return decisionOf(fields, rule, diagnostics)
}

func decisionOf(fields decisionFields, rule Rule, diagnostics Diagnostics) (Decision, error) {
	if violation := validateDecisionFields(fields); violation != "" {
		return Decision{}, errors.New(violation)
	}

	if violation := validateDiagnostics(diagnostics); violation != "" {
		return Decision{}, errors.New(violation)
	}

	return Decision{
		signal:            fields.signal,
		confidence:        fields.confidence,
		suggestedQuantity: fields.quantity,
		dataQuality:       fields.dataQuality,
		reason:            fields.reason,
		positionEffect:    fields.positionEffect,
		targetPosition:    fields.targetPosition,
		hasTargetPosition: fields.hasTargetPosition,
		rule:              rule,
		diagnostics:       diagnostics,
	}, nil
}

func NewHold(dataQuality DataQuality, reason string, rule Rule, diagnostics Diagnostics) (Decision, error) {
	return NewDecision(SignalHold, 0, 0, dataQuality, reason, "", 0, false, rule, diagnostics)
}

func NewEntry(
	signal Signal, confidence float64, quantity int, reason string, rule Rule, diagnostics Diagnostics,
) (Decision, error) {
	return NewDecision(signal, confidence, quantity, DataQualityOK, reason, "", 0, false, rule, diagnostics)
}

func NewClose(
	signal Signal, confidence float64, quantity int, reason string, rule Rule, diagnostics Diagnostics,
) (Decision, error) {
	return NewDecision(
		signal, confidence, quantity, DataQualityOK, reason, PositionEffectClose, 0, true, rule, diagnostics,
	)
}

func (d Decision) isZero() bool {
	return d.signal == ""
}

func (d Decision) Signal() Signal {
	return d.signal
}

func (d Decision) Confidence() float64 {
	return d.confidence
}

func (d Decision) SuggestedQuantity() int {
	return d.suggestedQuantity
}

func (d Decision) DataQuality() DataQuality {
	return d.dataQuality
}

func (d Decision) Reason() string {
	return d.reason
}

func (d Decision) PositionEffect() (PositionEffect, bool) {
	return d.positionEffect, d.positionEffect != ""
}

func (d Decision) TargetPosition() (int, bool) {
	return d.targetPosition, d.hasTargetPosition
}

func (d Decision) Rule() Rule {
	return d.rule
}

func (d Decision) Diagnostics() Diagnostics {
	return d.diagnostics
}

func (d Decision) metadataMap() map[string]any {
	metadata := d.diagnostics.All()
	if d.rule != "" {
		metadata["rule"] = string(d.rule)
	}

	if d.positionEffect != "" {
		metadata[MetadataKeyPositionEffect] = d.positionEffect
	}

	if d.hasTargetPosition {
		metadata[MetadataKeyTargetPosition] = d.targetPosition
	}

	return metadata
}

func (d Decision) Metadata() map[string]any {
	return d.metadataMap()
}

func validateDiagnostics(diagnostics Diagnostics) string {
	for key, value := range diagnostics.All() {
		f, ok := value.(float64)
		if !ok {
			continue
		}

		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Sprintf("metadata[%q] не конечное число: %v", key, f)
		}
	}

	return ""
}

type decisionFields struct {
	signal            Signal
	confidence        float64
	quantity          int
	dataQuality       DataQuality
	reason            string
	positionEffect    PositionEffect
	targetPosition    int
	hasTargetPosition bool
}

func validateDecisionFields(f decisionFields) string {
	if violation := validateSignalAndConfidence(f); violation != "" {
		return violation
	}

	if violation := validateQuantity(f); violation != "" {
		return violation
	}

	switch f.dataQuality {
	case DataQualityOK, DataQualityDegraded:
	default:
		return fmt.Sprintf("dataQuality не из OK/DEGRADED: %q", f.dataQuality)
	}

	if f.reason == "" {
		return "пустой reason"
	}

	return validatePositionEffect(f)
}

func validateSignalAndConfidence(f decisionFields) string {
	switch f.signal {
	case SignalBuy, SignalSell, SignalHold:
	default:
		return fmt.Sprintf("неизвестный signal %q", f.signal)
	}

	if math.IsNaN(f.confidence) || math.IsInf(f.confidence, 0) || f.confidence < 0 || f.confidence > 1 {
		return fmt.Sprintf("confidence вне диапазона [0,1] или не число: %v", f.confidence)
	}

	return ""
}

func validateQuantity(f decisionFields) string {
	if f.quantity < 0 {
		return fmt.Sprintf("suggestedQuantity отрицательно: %d", f.quantity)
	}

	if f.signal == SignalHold && f.quantity != 0 {
		return fmt.Sprintf("HOLD с ненулевым suggestedQuantity: %d", f.quantity)
	}

	if (f.signal == SignalBuy || f.signal == SignalSell) && f.quantity <= 0 {
		return fmt.Sprintf("%s с suggestedQuantity <= 0: %d", f.signal, f.quantity)
	}

	return ""
}

func validatePositionEffect(f decisionFields) string {
	if f.positionEffect == "" {
		return ""
	}

	if f.positionEffect != PositionEffectClose {
		return fmt.Sprintf("неизвестный positionEffect %v", f.positionEffect)
	}

	if !f.hasTargetPosition || f.targetPosition != 0 {
		return "positionEffect=CLOSE без targetPosition=0"
	}

	if f.signal == SignalHold {
		return "positionEffect=CLOSE при signal=HOLD"
	}

	return ""
}
