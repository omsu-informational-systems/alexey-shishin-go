package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

var forbiddenClockSelectors = map[string]map[string]bool{
	"time":    {"Now": true, "After": true, "Sleep": true},
	"context": {"WithDeadline": true, "WithTimeout": true},
}

func findDirectClockCalls(t *testing.T, pkgDir string, includeTests bool, exemptFuncs, testFuncSafetyNetSelectors map[string]bool) []string {
	t.Helper()

	var violations []string

	fset := token.NewFileSet()

	entries, err := os.ReadDir(pkgDir)
	if err != nil {
		t.Fatalf("read dir %s: %v", pkgDir, err)
	}

	for _, entry := range entries {
		name := entry.Name()

		isTest := strings.HasSuffix(name, "_test.go")
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || (isTest != includeTests) {
			continue
		}

		path := filepath.Join(pkgDir, name)

		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}

		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)

			enclosingFunc := ""
			if ok {
				enclosingFunc = fn.Name.Name
			}

			if exemptFuncs[enclosingFunc] {
				continue
			}

			isTestFunc := strings.HasPrefix(enclosingFunc, "Test")

			ast.Inspect(decl, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}

				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}

				pkgIdent, ok := sel.X.(*ast.Ident)
				if !ok {
					return true
				}

				methods, known := forbiddenClockSelectors[pkgIdent.Name]
				if !known || !methods[sel.Sel.Name] {
					return true
				}

				selector := pkgIdent.Name + "." + sel.Sel.Name
				if isTestFunc && testFuncSafetyNetSelectors[selector] {
					return true
				}

				pos := fset.Position(call.Pos())
				violations = append(violations, pos.Filename+":"+pos.String()+" "+selector)

				return true
			})
		}
	}

	return violations
}

func TestInjectedClockPackagesDoNotCallTimeOrDeadlineAPIs(t *testing.T) {
	t.Parallel()

	root := fixtures.ModuleRoot(t)
	checked := 0

	for _, spec := range repositoryManifest {
		if !spec.InjectedClock {
			continue
		}

		checked++

		violations := findDirectClockCalls(t, filepath.Join(root, filepath.FromSlash(spec.Path)), false, nil, nil)
		if len(violations) > 0 {
			t.Errorf("%s calls time/context deadline APIs directly instead of using clock.Clock: %v", spec.Path, violations)
		}
	}

	if checked == 0 {
		t.Error("no package is governed by the injected clock rule")
	}
}

var hangGuardExemptions = map[string]bool{
	"waitFor":      true,
	"next":         true,
	"awaitOutcome": true,
}

func TestInjectedClockTestsAvoidTimeAPIsExceptHangGuards(t *testing.T) {
	t.Parallel()

	root := fixtures.ModuleRoot(t)
	safetyNet := map[string]bool{"context.WithTimeout": true}
	checked := 0

	for _, spec := range repositoryManifest {
		if !spec.InjectedClockInTests {
			continue
		}

		checked++

		pkgDir := filepath.Join(root, filepath.FromSlash(spec.Path))

		violations := findDirectClockCalls(t, pkgDir, true, hangGuardExemptions, safetyNet)
		if len(violations) > 0 {
			t.Errorf("%s test files call time/context deadline APIs directly outside the exempted hang-guard helpers: %v", spec.Path, violations)
		}
	}

	if checked == 0 {
		t.Error("no package is governed by the injected clock in tests rule")
	}
}

func TestClockRuleDetectsDirectTimeNow(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	source := "package sample\n\nimport \"time\"\n\nfunc stamp() time.Time { return time.Now() }\n"

	if err := os.WriteFile(filepath.Join(dir, "sample.go"), []byte(source), 0o600); err != nil {
		t.Fatalf("write sample: %v", err)
	}

	if violations := findDirectClockCalls(t, dir, false, nil, nil); len(violations) != 1 {
		t.Errorf("want exactly one violation for time.Now, got %v", violations)
	}
}
