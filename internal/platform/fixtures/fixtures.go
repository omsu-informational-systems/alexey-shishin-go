package fixtures

import (
	"os"
	"path/filepath"
	"testing"
)

const moduleFile = "go.mod"

func WireTestdata(tb testing.TB) string {
	tb.Helper()

	return filepath.Join(ModuleRoot(tb), "internal", "platform", "events", "testdata")
}

func ModuleRoot(tb testing.TB) string {
	tb.Helper()

	dir, err := os.Getwd()
	if err != nil {
		tb.Fatalf("get working directory: %v", err)
	}

	return ModuleRootFrom(tb, dir)
}

func ModuleRootFrom(tb testing.TB, dir string) string {
	tb.Helper()

	for {
		if _, err := os.Stat(filepath.Join(dir, moduleFile)); err == nil {
			return dir
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			tb.Fatalf("no %s found above %s", moduleFile, dir)
		}

		dir = parent
	}
}
