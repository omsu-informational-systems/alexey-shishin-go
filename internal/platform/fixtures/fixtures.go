package fixtures

import (
	"os"
	"path/filepath"
	"testing"
)

const moduleFile = "go.mod"

func EventsTestdata(tb testing.TB) string {
	tb.Helper()

	return filepath.Join(ModuleRoot(tb), "internal", "transport", "events", "testdata")
}

func ModuleRoot(tb testing.TB) string {
	tb.Helper()

	dir, err := os.Getwd()
	if err != nil {
		tb.Fatalf("get working directory: %v", err)
	}

	for {
		if _, err := os.Stat(filepath.Join(dir, moduleFile)); err == nil {
			return dir
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			tb.Fatalf("no %s found above the test working directory", moduleFile)
		}

		dir = parent
	}
}
