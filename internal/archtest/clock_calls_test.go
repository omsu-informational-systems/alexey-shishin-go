package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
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

func TestRegistrationAndHeartbeatUseInjectedClockOnly(t *testing.T) {
	t.Parallel()

	for _, pkgDir := range []string{
		filepath.Join("..", "registration"),
		filepath.Join("..", "heartbeat"),
	} {
		if violations := findDirectClockCalls(t, pkgDir, false, nil, nil); len(violations) > 0 {
			t.Errorf("%s calls time/context deadline APIs directly instead of using clock.Clock: %v", pkgDir, violations)
		}
	}
}

func TestRecommendationResultUsesInjectedClockOnly(t *testing.T) {
	t.Parallel()

	pkgDir := filepath.Join("..", "recommendationresult")
	if violations := findDirectClockCalls(t, pkgDir, false, nil, nil); len(violations) > 0 {
		t.Errorf("%s calls time/context deadline APIs directly instead of using clock.Clock: %v", pkgDir, violations)
	}
}

var registrationTestHangGuardExemptions = map[string]bool{
	"waitFor":      true,
	"next":         true,
	"awaitOutcome": true,
}

func TestRegistrationTestsUseInjectedClockExceptHangGuards(t *testing.T) {
	t.Parallel()

	pkgDir := filepath.Join("..", "registration")
	safetyNet := map[string]bool{"context.WithTimeout": true}

	violations := findDirectClockCalls(t, pkgDir, true, registrationTestHangGuardExemptions, safetyNet)
	if len(violations) > 0 {
		t.Errorf("%s test files call time/context deadline APIs directly outside the exempted hang-guard helpers: %v", pkgDir, violations)
	}
}

func TestEventsProductionDoesNotCallTimeNow(t *testing.T) {
	t.Parallel()

	pkgDir := filepath.Join("..", "events")

	violations := findDirectClockCalls(t, pkgDir, false, nil, nil)
	if len(violations) > 0 {
		t.Errorf("%s calls time.Now directly instead of going through an injected Clock: %v", pkgDir, violations)
	}
}
