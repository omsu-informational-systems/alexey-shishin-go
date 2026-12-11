package strategy

import (
	"fmt"
	"math"
)

type Diagnostics struct {
	values map[string]any
}

func NewDiagnostics(values map[string]any) (Diagnostics, error) {
	copied := make(map[string]any, len(values))
	for key, value := range values {
		if f, ok := value.(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
			return Diagnostics{}, fmt.Errorf("metadata[%q] не конечное число: %v", key, f)
		}

		copied[key] = value
	}

	return Diagnostics{values: copied}, nil
}

func (d Diagnostics) Value(key string) (any, bool) {
	value, ok := d.values[key]

	return value, ok
}

func (d Diagnostics) All() map[string]any {
	copied := make(map[string]any, len(d.values))
	for key, value := range d.values {
		copied[key] = value
	}

	return copied
}
