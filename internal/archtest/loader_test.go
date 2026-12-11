package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path"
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
	apiFileName    = "api.go"
	moduleFileName = "module.go"
)

var scannedRoots = []string{"internal", "cmd"}

type apiFacts struct {
	Present    bool
	Exported   map[string]bool
	Violations []string
}

type packageFacts struct {
	Path        string
	Production  map[string]bool
	Tests       map[string]bool
	HasTestFile bool
	Files       []string
	API         apiFacts
	ModuleFile  *moduleFile
	Uses        map[string]map[string]bool
}

type moduleFile struct {
	Exported map[string]bool
	Imports  map[string]bool
}

func (m *moduleFile) exports(name string) bool {
	return m != nil && m.Exported[name]
}

func (m *moduleFile) imports(importPath string) bool {
	return m != nil && m.Imports[importPath]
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
		if declared, found := strings.CutPrefix(strings.TrimSpace(line), "module "); found {
			return strings.TrimSpace(declared)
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
		Uses:       map[string]map[string]bool{},
	}
	found := false
	fset := token.NewFileSet()

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, goFileSuffix) {
			continue
		}

		found = true

		facts.Files = append(facts.Files, name)

		if strings.HasSuffix(name, testFileSuffix) {
			facts.HasTestFile = true
		}

		scanFile(t, fset, dir, name, &facts)
	}

	return facts, found
}

func scanFile(t *testing.T, fset *token.FileSet, dir, name string, facts *packageFacts) {
	t.Helper()

	filePath := filepath.Join(dir, name)

	file, err := parser.ParseFile(fset, filePath, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse %s: %v", filePath, err)
	}

	into := facts.Production
	if strings.HasSuffix(name, testFileSuffix) {
		into = facts.Tests
	}

	localNames := map[string]string{}

	for _, imp := range file.Imports {
		value, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			t.Fatalf("unquote import path in %s: %v", filePath, err)
		}

		into[value] = true
		localNames[importLocalName(imp, value)] = value
	}

	recordSelectorUses(file, localNames, facts.Uses)

	switch name {
	case apiFileName:
		facts.API = inspectAPI(file)
	case moduleFileName:
		facts.ModuleFile = &moduleFile{Exported: exportedDeclarations(file), Imports: fileImports(file)}
	}
}

func fileImports(file *ast.File) map[string]bool {
	imports := map[string]bool{}

	for _, imp := range file.Imports {
		if value, err := strconv.Unquote(imp.Path.Value); err == nil {
			imports[value] = true
		}
	}

	return imports
}

func importLocalName(imp *ast.ImportSpec, importPath string) string {
	if imp.Name != nil {
		return imp.Name.Name
	}

	return path.Base(importPath)
}

func recordSelectorUses(file *ast.File, localNames map[string]string, uses map[string]map[string]bool) {
	ast.Inspect(file, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		qualifier, ok := sel.X.(*ast.Ident)
		if !ok {
			return true
		}

		importPath, imported := localNames[qualifier.Name]
		if !imported {
			return true
		}

		if uses[importPath] == nil {
			uses[importPath] = map[string]bool{}
		}

		uses[importPath][sel.Sel.Name] = true

		return true
	})
}

func inspectAPI(file *ast.File) apiFacts {
	facts := apiFacts{Present: true, Exported: map[string]bool{}}

	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.GenDecl:
			facts.addGenDecl(d)
		case *ast.FuncDecl:
			facts.addFuncDecl(d)
		}
	}

	return facts
}

func (f *apiFacts) addGenDecl(decl *ast.GenDecl) {
	if decl.Tok == token.VAR {
		f.Violations = append(f.Violations, "var declaration")

		return
	}

	for _, spec := range decl.Specs {
		switch typed := spec.(type) {
		case *ast.TypeSpec:
			f.exportIfNamed(typed.Name)
		case *ast.ValueSpec:
			for _, name := range typed.Names {
				f.exportIfNamed(name)
			}
		}
	}
}

func (f *apiFacts) addFuncDecl(decl *ast.FuncDecl) {
	f.exportIfNamed(decl.Name)

	if decl.Recv != nil {
		f.Violations = append(f.Violations, "method "+decl.Name.Name)

		return
	}

	if !isThinFunction(decl) {
		f.Violations = append(f.Violations, "function "+decl.Name.Name+" holds logic")
	}
}

func (f *apiFacts) exportIfNamed(name *ast.Ident) {
	if name.IsExported() {
		f.Exported[name.Name] = true
	}
}

func isThinFunction(decl *ast.FuncDecl) bool {
	if decl.Body == nil || len(decl.Body.List) != 1 {
		return false
	}

	if _, isReturn := decl.Body.List[0].(*ast.ReturnStmt); !isReturn {
		return false
	}

	hasLiteral := false

	ast.Inspect(decl.Body, func(n ast.Node) bool {
		if _, isLiteral := n.(*ast.FuncLit); isLiteral {
			hasLiteral = true
		}

		return !hasLiteral
	})

	return !hasLiteral
}

func exportedDeclarations(file *ast.File) map[string]bool {
	exported := map[string]bool{}
	facts := apiFacts{Exported: exported}

	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.GenDecl:
			facts.addGenDecl(d)
		case *ast.FuncDecl:
			if d.Recv == nil {
				facts.exportIfNamed(d.Name)
			}
		}
	}

	return exported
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
