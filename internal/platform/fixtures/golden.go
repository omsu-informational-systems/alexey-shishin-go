package fixtures

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

const (
	updateGoldenEnv = "UPDATE_GOLDEN"
	goldenDirMode   = 0o750
	goldenFileMode  = 0o600
)

func CheckGolden(tb testing.TB, relPath string, got []byte) {
	tb.Helper()

	path := filepath.Join(WireTestdata(tb), relPath)
	if os.Getenv(updateGoldenEnv) != "" {
		writeGolden(tb, path, got)

		return
	}

	want, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		tb.Fatalf("read golden %s (set %s=1 to regenerate): %v", path, updateGoldenEnv, err)
	}

	if !bytes.Equal(want, got) {
		tb.Fatalf("golden mismatch for %s:\n--- want ---\n%s\n--- got ---\n%s", path, want, got)
	}
}

func MarshalGolden(tb testing.TB, v any) []byte {
	tb.Helper()

	out, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		tb.Fatalf("marshal golden: %v", err)
	}

	return append(out, '\n')
}

func writeGolden(tb testing.TB, path string, got []byte) {
	tb.Helper()

	if err := os.MkdirAll(filepath.Dir(path), goldenDirMode); err != nil {
		tb.Fatalf("mkdir golden dir for %s: %v", path, err)
	}

	if err := os.WriteFile(path, got, goldenFileMode); err != nil {
		tb.Fatalf("write golden %s: %v", path, err)
	}
}
