package archtest_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func facadeFacts(path string, files, exported []string, production ...string) packageFacts {
	facts := syntheticFacts(path, production...)
	facts.Uses = map[string]map[string]bool{}
	facts.Files = files
	facts.API = apiFacts{Present: slices.Contains(files, apiFileName), Exported: map[string]bool{}}

	for _, name := range exported {
		facts.API.Exported[name] = true
	}

	facts.ModuleFile = &moduleFile{Exported: map[string]bool{"New": true}}

	return facts
}

func usesOf(facts *packageFacts, importRel string, names ...string) {
	importPath := syntheticPath(importRel)
	facts.Production[importPath] = true

	if facts.Uses[importPath] == nil {
		facts.Uses[importPath] = map[string]bool{}
	}

	for _, name := range names {
		facts.Uses[importPath][name] = true
	}
}

func facadeArchitecture() architecture {
	rootFiles := []string{"api.go", "module.go", "module_test.go"}

	arch := architecture{
		ModulePath: syntheticModule,
		Specs: []*packageSpec{
			{Path: "internal/platform/clock", Category: categoryPlatform},
			{Path: "internal/config", Category: categoryRuntime},
			{Path: "internal/c", Category: categoryModuleFacade, Module: "c", APIBudget: 3},
			{Path: "internal/c/internal/impl", Category: categoryModuleInternal, Module: "c"},
			{Path: "internal/c/ctest", Category: categoryModuleTestSupport, Module: "c"},
			{Path: "internal/d", Category: categoryModuleFacade, Module: "d", APIBudget: 2},
			{Path: "internal/d/internal/impl", Category: categoryModuleInternal, Module: "d"},
			{
				Path: "cmd/svc", Category: categoryRuntime, NoTestFiles: true,
				Allow: []string{"internal/c", "internal/d"},
			},
		},
		Dependencies: map[string][]string{"c": {}, "d": {"c"}},
		Packages: []packageFacts{
			facadeFacts("internal/platform/clock", []string{"clock.go"}, nil),
			facadeFacts("internal/config", []string{"config.go"}, nil),
			facadeFacts("internal/c", rootFiles, []string{"Thing", "Limit", "Make"},
				syntheticPath("internal/c/internal/impl"), syntheticPath("internal/platform/clock")),
			facadeFacts("internal/c/internal/impl", []string{"impl.go"}, nil),
			facadeFacts("internal/c/ctest", []string{"ctest.go"}, nil, syntheticPath("internal/c/internal/impl")),
			facadeFacts("internal/d", rootFiles, []string{"Other"}, syntheticPath("internal/d/internal/impl")),
			facadeFacts("internal/d/internal/impl", []string{"impl.go"}, nil),
			facadeFacts("cmd/svc", []string{"main.go"}, nil),
		},
	}

	usesOf(packageIndex(&arch, "internal/d/internal/impl"), "internal/c", "Thing")
	usesOf(packageIndex(&arch, "cmd/svc"), "internal/c", "New", "Thing")
	usesOf(packageIndex(&arch, "cmd/svc"), "internal/d", "New")
	usesOf(packageIndex(&arch, "cmd/svc"), "internal/platform/clock")

	return arch
}

func facadeSuite() []namedRule {
	rules := append(guardRules(), facadeRules()...)
	rules = append(rules,
		namedRule{"classification", architecture.classificationViolations},
		namedRule{"allowed edges", architecture.edgeViolations},
		namedRule{"composition root boundary", architecture.runtimeBoundaryViolations},
	)

	return rules
}

func TestFacadeArchitectureIsClean(t *testing.T) {
	t.Parallel()

	arch := facadeArchitecture()

	for _, rule := range facadeSuite() {
		if violations := rule.Run(arch); len(violations) > 0 {
			t.Errorf("clean facade layout must satisfy %q, got %v", rule.Name, violations)
		}
	}
}

func specIndex(arch *architecture, path string) *packageSpec {
	for _, spec := range arch.Specs {
		if spec.Path == path {
			return spec
		}
	}

	panic("synthetic spec not found: " + path)
}

func TestFacadeRulesRejectViolations(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		mutate func(*architecture)
		rule   func(architecture) []string
		want   string
	}{
		{
			name: "platform imports a module facade",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/platform/clock").Production[syntheticPath("internal/c")] = true
			},
			rule: architecture.platformIsolationViolations,
			want: "platform package internal/platform/clock must not import module or runtime package internal/c",
		},
		{
			name: "platform imports a module in a test file",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/platform/clock").Tests[syntheticPath("internal/c/ctest")] = true
			},
			rule: architecture.platformIsolationViolations,
			want: "internal/c/ctest in tests",
		},
		{
			name: "platform imports the runtime",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/platform/clock").Production[syntheticPath("internal/config")] = true
			},
			rule: architecture.platformIsolationViolations,
			want: "internal/config",
		},
		{
			name: "platform rule without platform packages",
			mutate: func(a *architecture) {
				for _, spec := range a.Specs {
					if spec.Category == categoryPlatform {
						spec.Category = categoryRuntime
					}
				}
			},
			rule: architecture.platformIsolationViolations,
			want: "no package is governed by the platform isolation rule",
		},
		{
			name: "facade root holds an extra file",
			mutate: func(a *architecture) {
				facts := packageIndex(a, "internal/c")
				facts.Files = append(facts.Files, "helpers.go")
			},
			rule: architecture.facadeLayoutViolations,
			want: "unexpected root file helpers.go",
		},
		{
			name: "facade without api.go",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/c").API.Present = false
			},
			rule: architecture.facadeLayoutViolations,
			want: "has no api.go",
		},
		{
			name: "facade rule without facades",
			mutate: func(a *architecture) {
				for _, spec := range a.Specs {
					if spec.isFacade() {
						spec.Category = categoryModuleInternal
					}
				}
			},
			rule: architecture.facadeLayoutViolations,
			want: "no package is governed by the facade layout rule",
		},
		{
			name: "api.go declares a variable",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/c").API.Violations = []string{"var declaration"}
			},
			rule: architecture.apiPurityViolations,
			want: "internal/c/api.go must hold only types, constants and thin functions: var declaration",
		},
		{
			name: "api.go function holds logic",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/c").API.Violations = []string{"function Make holds logic"}
			},
			rule: architecture.apiPurityViolations,
			want: "function Make holds logic",
		},
		{
			name: "api purity without facades",
			mutate: func(a *architecture) {
				for _, spec := range a.Specs {
					if spec.isFacade() {
						spec.Category = categoryModuleInternal
					}
				}
			},
			rule: architecture.apiPurityViolations,
			want: "no package is governed by the api purity rule",
		},
		{
			name: "api.go outgrows its budget",
			mutate: func(a *architecture) {
				specIndex(a, "internal/c").APIBudget = 2
			},
			rule: architecture.apiBudgetViolations,
			want: "exports 3 symbols from api.go, budget is 2",
		},
		{
			name: "facade without a budget",
			mutate: func(a *architecture) {
				specIndex(a, "internal/c").APIBudget = 0
			},
			rule: architecture.apiBudgetViolations,
			want: "declares no api.go symbol budget",
		},
		{
			name: "budget rule without facades",
			mutate: func(a *architecture) {
				for _, spec := range a.Specs {
					if spec.isFacade() {
						spec.Category = categoryModuleInternal
					}
				}
			},
			rule: architecture.apiBudgetViolations,
			want: "no package is governed by the api budget rule",
		},
		{
			name: "module references an identifier outside api.go",
			mutate: func(a *architecture) {
				usesOf(packageIndex(a, "internal/d/internal/impl"), "internal/c", "Hidden")
			},
			rule: architecture.facadeIdentifierViolations,
			want: "internal/d/internal/impl references internal/c.Hidden",
		},
		{
			name: "module references a module.go identifier",
			mutate: func(a *architecture) {
				usesOf(packageIndex(a, "internal/d/internal/impl"), "internal/c", "New")
			},
			rule: architecture.facadeIdentifierViolations,
			want: "internal/d/internal/impl references internal/c.New",
		},
		{
			name: "composition root references an undeclared identifier",
			mutate: func(a *architecture) {
				usesOf(packageIndex(a, "cmd/svc"), "internal/c", "Hidden")
			},
			rule: architecture.facadeIdentifierViolations,
			want: "cmd/svc references internal/c.Hidden",
		},
		{
			name: "identifier rule without facades",
			mutate: func(a *architecture) {
				for _, spec := range a.Specs {
					if spec.isFacade() {
						spec.Category = categoryModuleInternal
					}
				}
			},
			rule: architecture.facadeIdentifierViolations,
			want: "no package is governed by the facade identifier rule",
		},
		{
			name: "test helper imported by production code",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/d/internal/impl").Production[syntheticPath("internal/c/ctest")] = true
			},
			rule: architecture.testSupportViolations,
			want: "production package internal/d/internal/impl must not import test support package internal/c/ctest",
		},
		{
			name: "test support rule without helpers",
			mutate: func(a *architecture) {
				specIndex(a, "internal/c/ctest").Category = categoryModuleInternal
			},
			rule: architecture.testSupportViolations,
			want: "no package is governed by the test support rule",
		},
		{
			name: "composition root imports a module internal",
			mutate: func(a *architecture) {
				packageIndex(a, "cmd/svc").Production[syntheticPath("internal/c/internal/impl")] = true
			},
			rule: architecture.runtimeBoundaryViolations,
			want: "composition root cmd/svc must not import module internal internal/c/internal/impl",
		},
		{
			name: "composition root rule without cmd packages",
			mutate: func(a *architecture) {
				specIndex(a, "cmd/svc").Category = categoryTooling
			},
			rule: architecture.runtimeBoundaryViolations,
			want: "no package is governed by the composition root boundary rule",
		},
		{
			name: "module imports the internal of another module",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/d/internal/impl").Production[syntheticPath("internal/c/internal/impl")] = true
			},
			rule: architecture.edgeViolations,
			want: "internal/d/internal/impl",
		},
		{
			name: "module imports the facade of a module it does not depend on",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/c/internal/impl").Production[syntheticPath("internal/d")] = true
			},
			rule: architecture.edgeViolations,
			want: "internal/c/internal/impl",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			arch := facadeArchitecture()
			c.mutate(&arch)

			violations := c.rule(arch)
			if len(violations) == 0 {
				t.Fatalf("expected a violation containing %q, got none", c.want)
			}

			if !strings.Contains(strings.Join(violations, "\n"), c.want) {
				t.Errorf("expected a violation containing %q, got %v", c.want, violations)
			}
		})
	}
}

func TestTestSupportMayImportTestSupportAndTestsMayImportHelpers(t *testing.T) {
	t.Parallel()

	arch := facadeArchitecture()
	packageIndex(&arch, "internal/d/internal/impl").Tests[syntheticPath("internal/c/ctest")] = true

	if violations := arch.testSupportViolations(); len(violations) > 0 {
		t.Fatalf("tests may import test support, got %v", violations)
	}
}

func TestCompositionRootMayUseModuleFileIdentifiers(t *testing.T) {
	t.Parallel()

	arch := facadeArchitecture()

	if violations := arch.facadeIdentifierViolations(); len(violations) > 0 {
		t.Fatalf("cmd may reference module.go identifiers, got %v", violations)
	}
}

func TestDriverImportedDeeperThanItsAdapterIsRejected(t *testing.T) {
	t.Parallel()

	arch := syntheticArchitecture()
	packageIndex(&arch, "internal/b/internal/impl").Production["example.org/driver/sub/deeper/leaf"] = true

	violations := arch.restrictionViolations()
	if !strings.Contains(strings.Join(violations, "\n"), "example.org/driver/sub/deeper/leaf") {
		t.Fatalf("expected a deep driver import to be reported, got %v", violations)
	}
}

func writeSource(t *testing.T, path, source string) {
	t.Helper()

	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatalf("create %s: %v", filepath.Dir(path), err)
	}

	if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func scannedByPath(t *testing.T, root, scanned string) map[string]packageFacts {
	t.Helper()

	found := map[string]packageFacts{}
	for _, pkg := range scanPackages(t, root, scanned) {
		found[pkg.Path] = pkg
	}

	return found
}

func TestScannerWalksNestedPackagesAndSkipsTestdata(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeSource(t, filepath.Join(root, "internal", "a", "b", "c", "deep.go"), "package c\n")
	writeSource(t, filepath.Join(root, "internal", "a", "testdata", "skipped.go"), "package skipped\n")

	found := scannedByPath(t, root, "internal")

	if _, ok := found["internal/a/b/c"]; !ok {
		t.Errorf("nested package was not scanned, got %v", found)
	}

	if _, ok := found["internal/a/testdata"]; ok {
		t.Error("testdata directory must not be scanned as a package")
	}
}

func TestScannerFlagsImpureApiFile(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	source := `package facade

import domain "example.com/sample/internal/x/internal/domain"

type Thing = domain.Thing

const Limit = domain.Limit

var Default = domain.Default

func Make() Thing { return domain.Make() }

func Compute(a int) int {
	if a > 0 {
		return a
	}

	return 0
}

func Wrapped() func() int { return func() int { return 1 } }

func (Thing) Method() {}
`
	writeSource(t, filepath.Join(root, "internal", "facade", "api.go"), source)

	facts := scannedByPath(t, root, "internal")["internal/facade"]

	for _, want := range []string{"var declaration", "function Compute holds logic", "function Wrapped holds logic"} {
		if !slices.Contains(facts.API.Violations, want) {
			t.Errorf("expected api violation %q, got %v", want, facts.API.Violations)
		}
	}

	for _, name := range []string{"Thing", "Limit", "Make", "Compute", "Wrapped"} {
		if !facts.API.Exported[name] {
			t.Errorf("expected %s to be reported as exported", name)
		}
	}

	if facts.API.Exported["Default"] {
		t.Error("variables must not be reported as part of the contract")
	}

	if slices.Contains(facts.API.Violations, "function Make holds logic") {
		t.Errorf("a single-return constructor is thin, got %v", facts.API.Violations)
	}
}

func TestScannerRecordsQualifiedIdentifierUses(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	source := `package user

import (
	other "example.com/sample/internal/facade"
	"example.com/sample/internal/plain"
)

func use() {
	_ = other.Thing{}
	_ = plain.Make()
}
`
	writeSource(t, filepath.Join(root, "internal", "user", "user.go"), source)

	facts := scannedByPath(t, root, "internal")["internal/user"]

	if !facts.Uses["example.com/sample/internal/facade"]["Thing"] {
		t.Errorf("aliased import use was not recorded: %v", facts.Uses)
	}

	if !facts.Uses["example.com/sample/internal/plain"]["Make"] {
		t.Errorf("plain import use was not recorded: %v", facts.Uses)
	}
}

func TestScannerRecordsModuleFileDeclarations(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeSource(t, filepath.Join(root, "internal", "facade", "module.go"),
		"package facade\n\ntype Module struct{}\n\nfunc New() *Module { return nil }\n\nfunc (*Module) Run() {}\n")

	facts := scannedByPath(t, root, "internal")["internal/facade"]

	if !facts.ModuleFile.exports("Module") || !facts.ModuleFile.exports("New") {
		t.Errorf("module.go declarations were not recorded: %v", facts.ModuleFile)
	}

	if facts.ModuleFile.exports("Run") {
		t.Error("methods must not be reported as package level identifiers")
	}
}
