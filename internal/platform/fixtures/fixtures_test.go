package fixtures_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

func TestEventsTestdataPointsToExistingDirectory(t *testing.T) {
	t.Parallel()

	dir := fixtures.WireTestdata(t)

	info, err := os.Stat(filepath.Join(dir, "candle-payload.json"))
	if err != nil {
		t.Fatalf("stat golden fixture in %s: %v", dir, err)
	}

	if info.IsDir() {
		t.Fatalf("%s/candle-payload.json must be a file", dir)
	}
}

func TestModuleRootFromFindsGoModAboveAnyDepth(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte("module sample\n"), 0o600); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}

	deep := filepath.Join(root, "a", "b", "c", "d")
	if err := os.MkdirAll(deep, 0o750); err != nil {
		t.Fatalf("create nested dir: %v", err)
	}

	if got := fixtures.ModuleRootFrom(t, deep); got != root {
		t.Fatalf("module root from %s = %s, want %s", deep, got, root)
	}
}

func TestWireTestdataIsIndependentOfTheCallerDepth(t *testing.T) {
	t.Parallel()

	want := filepath.Join(fixtures.ModuleRoot(t), "internal", "platform", "events", "testdata")

	if got := fixtures.WireTestdata(t); got != want {
		t.Fatalf("wire testdata = %s, want %s", got, want)
	}
}
