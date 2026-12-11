package fixtures_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

func TestEventsTestdataPointsToExistingDirectory(t *testing.T) {
	t.Parallel()

	dir := fixtures.EventsTestdata(t)

	info, err := os.Stat(filepath.Join(dir, "candle-payload.json"))
	if err != nil {
		t.Fatalf("stat golden fixture in %s: %v", dir, err)
	}

	if info.IsDir() {
		t.Fatalf("%s/candle-payload.json must be a file", dir)
	}
}
