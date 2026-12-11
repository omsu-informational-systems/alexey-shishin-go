package archtest_test

import (
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

const (
	testFileSuffix = "_test.go"
	goFileSuffix   = ".go"
	testdataDir    = "testdata"
)

var scannedRoots = []string{"internal", "cmd"}

type packageFacts struct {
	Path        string
	Production  map[string]bool
	Tests       map[string]bool
	HasTestFile bool
}

type repository struct {
	Root       string
	ModulePath string
	Packages   []packageFacts
}

func loadRepository(t *testing.T) repository {
	t.Helper()

	root := fixtures.ModuleRoot(t)

	repo := repository{Root: root, ModulePath: readModulePath(t, root)}
	for _, scanned := range scannedRoots {
		repo.Packages = append(repo.Packages, scanPackages(t, root, scanned)...)
	}

	sort.Slice(repo.Packages, func(i, j int) bool { return repo.Packages[i].Path < repo.Packages[j].Path })

	return repo
}

func readModulePath(t *testing.T, root string) string {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}

	for _, line := range strings.Split(string(raw), "\n") {
		if path, found := strings.CutPrefix(strings.TrimSpace(line), "module "); found {
			return strings.TrimSpace(path)
		}
	}

	t.Fatalf("go.mod has no module directive")

	return ""
}

func scanPackages(t *testing.T, root, scanned string) []packageFacts {
	t.Helper()

	var packages []packageFacts

	err := filepath.WalkDir(filepath.Join(root, scanned), func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !entry.IsDir() {
			return nil
		}

		if entry.Name() == testdataDir {
			return filepath.SkipDir
		}

		facts, found := readPackage(t, root, path)
		if found {
			packages = append(packages, facts)
		}

		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", scanned, err)
	}

	return packages
}

func readPackage(t *testing.T, root, dir string) (packageFacts, bool) {
	t.Helper()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}

	rel, err := filepath.Rel(root, dir)
	if err != nil {
		t.Fatalf("relative path of %s: %v", dir, err)
	}

	facts := packageFacts{
		Path:       filepath.ToSlash(rel),
		Production: map[string]bool{},
		Tests:      map[string]bool{},
	}
	found := false
	fset := token.NewFileSet()

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, goFileSuffix) {
			continue
		}

		found = true
		target := facts.Production

		if strings.HasSuffix(name, testFileSuffix) {
			facts.HasTestFile = true
			target = facts.Tests
		}

		collectImports(t, fset, filepath.Join(dir, name), target)
	}

	return facts, found
}

func collectImports(t *testing.T, fset *token.FileSet, path string, into map[string]bool) {
	t.Helper()

	file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse imports of %s: %v", path, err)
	}

	for _, imp := range file.Imports {
		value, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			t.Fatalf("unquote import path in %s: %v", path, err)
		}

		into[value] = true
	}
}

func goListPackages(t *testing.T, repo repository) []string {
	t.Helper()

	cmd := exec.CommandContext(t.Context(), "go", "list", "-f", "{{.ImportPath}}", "./...")
	cmd.Dir = repo.Root

	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list ./...: %v", err)
	}

	var paths []string

	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		paths = append(paths, strings.TrimPrefix(line, repo.ModulePath+"/"))
	}

	sort.Strings(paths)

	return paths
}
