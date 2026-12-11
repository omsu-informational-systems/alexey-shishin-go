package archtest_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

var relativeTestdataTraversal = regexp.MustCompile(`"\.\.",\s*"` + testdataDir + `"`)

func goSources(t *testing.T, root string, testsOnly bool) map[string]string {
	t.Helper()

	sources := map[string]string{}

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if entry.IsDir() && entry.Name() == testdataDir {
			return filepath.SkipDir
		}

		isGo := !entry.IsDir() && strings.HasSuffix(entry.Name(), goFileSuffix)
		if !isGo || testsOnly && !strings.HasSuffix(entry.Name(), testFileSuffix) {
			return nil
		}

		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}

		sources[path] = string(raw)

		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}

	return sources
}

func goldenFiles(t *testing.T, dir string) []string {
	t.Helper()

	var files []string

	err := filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !entry.IsDir() {
			files = append(files, entry.Name())
		}

		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}

	sort.Strings(files)

	return files
}

func unreadGoldens(t *testing.T, goldenDir, sourceRoot string) []string {
	t.Helper()

	goldens := goldenFiles(t, goldenDir)
	if len(goldens) == 0 {
		return []string{"no golden files found in " + goldenDir}
	}

	var joined strings.Builder
	for _, source := range goSources(t, sourceRoot, true) {
		joined.WriteString(source)
	}

	var unread []string

	for _, golden := range goldens {
		if !strings.Contains(joined.String(), golden) {
			unread = append(unread, golden)
		}
	}

	return unread
}

func relativeTestdataReaders(t *testing.T, sourceRoot string) []string {
	t.Helper()

	var offenders []string

	for path, source := range goSources(t, sourceRoot, false) {
		if relativeTestdataTraversal.MatchString(source) {
			offenders = append(offenders, path)
		}
	}

	sort.Strings(offenders)

	return offenders
}

func TestEveryWireGoldenIsReadByATest(t *testing.T) {
	t.Parallel()

	root := fixtures.ModuleRoot(t)

	if unread := unreadGoldens(t, fixtures.WireTestdata(t), filepath.Join(root, internalRoot)); len(unread) > 0 {
		t.Errorf("wire golden files that no test reads: %v", unread)
	}
}

func TestWireGoldensAreReachedOnlyThroughFixtures(t *testing.T) {
	t.Parallel()

	root := fixtures.ModuleRoot(t)

	for _, scanned := range scannedRoots {
		if offenders := relativeTestdataReaders(t, filepath.Join(root, scanned)); len(offenders) > 0 {
			t.Errorf("use fixtures.WireTestdata instead of a relative testdata path in %v", offenders)
		}
	}
}

func TestUnreadGoldenIsReported(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	goldenDir := filepath.Join(dir, "golden")
	sourceDir := filepath.Join(dir, "src")

	writeSource(t, filepath.Join(goldenDir, "read.json"), "{}")
	writeSource(t, filepath.Join(goldenDir, "nested", "orphan.json"), "{}")
	writeSource(t, filepath.Join(sourceDir, "reader_test.go"), "package x\n\nconst name = \"read.json\"\n")
	writeSource(t, filepath.Join(sourceDir, "mention.go"), "package x\n\nconst other = \"orphan.json\"\n")

	unread := unreadGoldens(t, goldenDir, sourceDir)
	if len(unread) != 1 || unread[0] != "orphan.json" {
		t.Fatalf("expected only orphan.json to be reported, got %v", unread)
	}
}

func TestGoldenRuleRejectsAnEmptyGoldenDirectory(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	if unread := unreadGoldens(t, dir, dir); len(unread) != 1 {
		t.Fatalf("an empty golden directory must be reported, got %v", unread)
	}
}

func TestRelativeTestdataTraversalIsReported(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	traversal := "filepath.Join(\"..\", \"" + testdataDir + "\", name)"

	writeSource(t, filepath.Join(dir, "bad_test.go"), "package x\n\nvar path = "+traversal+"\n")
	writeSource(t, filepath.Join(dir, "good_test.go"), "package x\n\nvar path = fixtures.WireTestdata(t)\n")

	offenders := relativeTestdataReaders(t, dir)
	if len(offenders) != 1 || filepath.Base(offenders[0]) != "bad_test.go" {
		t.Fatalf("expected only bad_test.go to be reported, got %v", offenders)
	}
}
