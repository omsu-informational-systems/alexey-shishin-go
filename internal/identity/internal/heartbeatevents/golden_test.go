package heartbeatevents_test

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/heartbeatevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

var updateWireGolden = flag.Bool("update-wire-golden", false, "regenerate wire golden files from the current code output")

func wireGoldenPath(tb testing.TB, relPath string) string {
	tb.Helper()

	return filepath.Join(fixtures.WireTestdata(tb), relPath)
}

func checkWireGolden(t *testing.T, relPath string, got []byte) {
	t.Helper()

	path := wireGoldenPath(t, relPath)
	if *updateWireGolden {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir golden dir for %s: %v", path, err)
		}

		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("write golden %s: %v", path, err)
		}

		return
	}

	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s (run with -update-wire-golden to regenerate): %v", path, err)
	}

	if !bytes.Equal(want, got) {
		t.Fatalf("golden mismatch for %s:\n--- want ---\n%s\n--- got ---\n%s", path, want, got)
	}
}

func marshalWireJSON(t *testing.T, v any) []byte {
	t.Helper()

	out, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	return append(out, '\n')
}

func TestGoldenHeartbeat(t *testing.T) {
	t.Parallel()

	seq := 42
	hb := heartbeatevents.HeartbeatPayload{
		SecretKey:                   "golden-secret",
		AccountID:                   "acc-golden",
		GroupID:                     "group-golden",
		StrategyID:                  "strat-golden",
		ServiceName:                 "vwap-reversion",
		InstanceID:                  "instance-golden",
		Status:                      heartbeatevents.HeartbeatStatusUp,
		StartedAt:                   time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC),
		SentAt:                      time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		ProcessedCandles:            7,
		PublishedRecommendations:    3,
		LastProcessedSequenceNumber: &seq,
	}
	checkWireGolden(t, "heartbeat.json", marshalWireJSON(t, hb))
}
