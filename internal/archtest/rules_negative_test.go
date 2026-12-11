package archtest_test

import (
	"strings"
	"testing"
)

const syntheticModule = "example.com/sample"

func syntheticPath(rel string) string {
	return syntheticModule + "/" + rel
}

func syntheticFacts(path string, production ...string) packageFacts {
	facts := packageFacts{Path: path, Production: map[string]bool{}, Tests: map[string]bool{}}
	for _, imp := range production {
		facts.Production[imp] = true
	}

	return facts
}

func syntheticArchitecture() architecture {
	return architecture{
		ModulePath: syntheticModule,
		Specs: []*packageSpec{
			{Path: "internal/platform/clock", Category: categoryPlatform},
			{Path: "internal/config", Category: categoryRuntime},
			{Path: "internal/a", Category: categoryModuleFacade, Module: "a", APIBudget: 3},
			{
				Path: "internal/a/internal/dom", Category: categoryModuleInternal, Module: "a",
				StdlibOnly: true, JSON: jsonForbiddenInProduction,
			},
			{
				Path: "internal/a/internal/impl", Category: categoryModuleInternal, Module: "a",
				Forbid: []string{"internal/a/internal/storage"},
			},
			{Path: "internal/a/internal/storage", Category: categoryModuleInternal, Module: "a"},
			{Path: "internal/a/internal/payload", Category: categoryModuleInternal, Module: "a"},
			{Path: "internal/b", Category: categoryModuleFacade, Module: "b", APIBudget: 3},
			{Path: "internal/b/internal/impl", Category: categoryModuleInternal, Module: "b"},
			{
				Path: "cmd/svc", Category: categoryRuntime, NoTestFiles: true,
				Allow: []string{"internal/a", "internal/b"},
			},
		},
		Dependencies: map[string][]string{"a": {}, "b": {"a"}},
		Restrictions: []importRestriction{
			{
				Name:              "payload only from impl",
				Target:            "internal/a/internal/payload",
				Importers:         []string{"internal/a/internal/impl"},
				RequiredImporters: []string{"internal/a/internal/impl"},
			},
			{
				Name:      "driver only from storage",
				Target:    "example.org/driver",
				Importers: []string{"internal/a/internal/storage"},
			},
		},
		Packages: []packageFacts{
			syntheticFacts("internal/platform/clock"),
			syntheticFacts("internal/config"),
			syntheticFacts("internal/a", syntheticPath("internal/a/internal/impl")),
			syntheticFacts("internal/a/internal/dom"),
			syntheticFacts("internal/a/internal/impl",
				syntheticPath("internal/a/internal/dom"), syntheticPath("internal/platform/clock"),
				syntheticPath("internal/a/internal/payload")),
			syntheticFacts("internal/a/internal/storage", "example.org/driver"),
			syntheticFacts("internal/a/internal/payload"),
			syntheticFacts("internal/b", syntheticPath("internal/b/internal/impl")),
			syntheticFacts("internal/b/internal/impl", syntheticPath("internal/a")),
			syntheticFacts("cmd/svc", syntheticPath("internal/a"), syntheticPath("internal/b")),
		},
	}
}

func packageIndex(arch *architecture, path string) *packageFacts {
	for i := range arch.Packages {
		if arch.Packages[i].Path == path {
			return &arch.Packages[i]
		}
	}

	panic("synthetic package not found: " + path)
}

func TestSyntheticArchitectureIsClean(t *testing.T) {
	t.Parallel()

	if violations := syntheticArchitecture().violations(); len(violations) > 0 {
		t.Fatalf("clean synthetic layout must have no violations, got %v", violations)
	}
}

func TestRulesRejectViolations(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		mutate func(*architecture)
		rule   func(architecture) []string
		want   string
	}{
		{
			name: "unclassified package",
			mutate: func(a *architecture) {
				a.Packages = append(a.Packages, syntheticFacts("internal/stray"))
			},
			rule: architecture.classificationViolations,
			want: "internal/stray is not classified",
		},
		{
			name: "manifest entry without package",
			mutate: func(a *architecture) {
				a.Specs = append(a.Specs, &packageSpec{Path: "internal/ghost", Category: categoryPlatform})
			},
			rule: architecture.classificationViolations,
			want: "internal/ghost does not match any package",
		},
		{
			name: "module imports a module it does not depend on",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/a/internal/impl").Production[syntheticPath("internal/b")] = true
			},
			rule: architecture.edgeViolations,
			want: "internal/a/internal/impl",
		},
		{
			name: "module imports the internal of another module",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/b/internal/impl").Production[syntheticPath("internal/a/internal/impl")] = true
			},
			rule: architecture.edgeViolations,
			want: "internal/b/internal/impl",
		},
		{
			name: "platform imports a module facade",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/platform/clock").Production[syntheticPath("internal/a")] = true
			},
			rule: architecture.edgeViolations,
			want: "internal/platform/clock",
		},
		{
			name: "module imports the runtime in a test file",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/a/internal/impl").Tests[syntheticPath("internal/config")] = true
			},
			rule: architecture.edgeViolations,
			want: "internal/config",
		},
		{
			name: "composition root imports a module internal",
			mutate: func(a *architecture) {
				packageIndex(a, "cmd/svc").Production[syntheticPath("internal/a/internal/impl")] = true
			},
			rule: architecture.edgeViolations,
			want: "cmd/svc (runtime) must not import internal/a/internal/impl",
		},
		{
			name: "runtime allow list does not cover the facade of another module",
			mutate: func(a *architecture) {
				specIndex(a, "cmd/svc").Allow = []string{"internal/a"}
			},
			rule: architecture.edgeViolations,
			want: "cmd/svc (runtime) must not import internal/b",
		},
		{
			name: "runtime allow list is not a prefix match",
			mutate: func(a *architecture) {
				specIndex(a, "cmd/svc").Allow = []string{"internal"}
			},
			rule: architecture.edgeViolations,
			want: "cmd/svc (runtime) must not import internal/a",
		},
		{
			name: "import of an unclassified package",
			mutate: func(a *architecture) {
				packageIndex(a, "cmd/svc").Production[syntheticPath("internal/stray")] = true
			},
			rule: architecture.edgeViolations,
			want: "unclassified package internal/stray",
		},
		{
			name: "module dependency cycle",
			mutate: func(a *architecture) {
				a.Dependencies["a"] = []string{"b"}
			},
			rule: architecture.moduleGraphViolations,
			want: "module dependency cycle",
		},
		{
			name: "module without a facade",
			mutate: func(a *architecture) {
				specIndex(a, "internal/b").Category = categoryModuleInternal
			},
			rule: architecture.moduleGraphViolations,
			want: "module b has no facade package",
		},
		{
			name: "module without a dependency declaration",
			mutate: func(a *architecture) {
				delete(a.Dependencies, "b")
			},
			rule: architecture.moduleGraphViolations,
			want: "module b has no dependency declaration",
		},
		{
			name: "dependency on an unknown module",
			mutate: func(a *architecture) {
				a.Dependencies["b"] = []string{"ghost"}
			},
			rule: architecture.moduleGraphViolations,
			want: "module b depends on unknown module ghost",
		},
		{
			name: "forbidden intra-module import",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/a/internal/impl").Production[syntheticPath("internal/a/internal/storage")] = true
			},
			rule: architecture.forbiddenImportViolations,
			want: "internal/a/internal/impl must not import internal/a/internal/storage",
		},
		{
			name: "forbidden import rule without declarations",
			mutate: func(a *architecture) {
				specIndex(a, "internal/a/internal/impl").Forbid = nil
			},
			rule: architecture.forbiddenImportViolations,
			want: "no package declares forbidden imports",
		},
		{
			name: "encoding/json in production",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/a/internal/dom").Production["encoding/json"] = true
			},
			rule: architecture.jsonViolations,
			want: "must not import encoding/json",
		},
		{
			name: "third-party import in a stdlib-only package",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/a/internal/dom").Production["example.org/driver"] = true
			},
			rule: architecture.stdlibOnlyViolations,
			want: "must import only the standard library",
		},
		{
			name: "test file in a package without tests",
			mutate: func(a *architecture) {
				packageIndex(a, "cmd/svc").HasTestFile = true
			},
			rule: architecture.noTestFilesViolations,
			want: "must not contain test files",
		},
		{
			name: "restricted package imported by an outsider",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/a/internal/storage").Production[syntheticPath("internal/a/internal/payload")] = true
			},
			rule: architecture.restrictionViolations,
			want: "internal/a/internal/storage must not import",
		},
		{
			name: "restriction importer list is exact and not a prefix",
			mutate: func(a *architecture) {
				a.Restrictions[1].Importers = []string{"internal/a"}
			},
			rule: architecture.restrictionViolations,
			want: "internal/a/internal/storage must not import example.org/driver",
		},
		{
			name: "driver imported outside its adapter",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/b/internal/impl").Tests["example.org/driver/sub"] = true
			},
			rule: architecture.restrictionViolations,
			want: "internal/b/internal/impl must not import example.org/driver/sub",
		},
		{
			name: "required importer stops importing",
			mutate: func(a *architecture) {
				delete(packageIndex(a, "internal/a/internal/impl").Production, syntheticPath("internal/a/internal/payload"))
			},
			rule: architecture.restrictionViolations,
			want: "internal/a/internal/impl is expected to import",
		},
		{
			name: "restriction target nobody imports",
			mutate: func(a *architecture) {
				delete(packageIndex(a, "internal/a/internal/storage").Production, "example.org/driver")
			},
			rule: architecture.restrictionViolations,
			want: "the rule is vacuous",
		},
		{
			name: "restriction rule without declarations",
			mutate: func(a *architecture) {
				a.Restrictions = nil
			},
			rule: architecture.restrictionViolations,
			want: "no import restrictions are declared",
		},
		{
			name: "rule with an empty target set",
			mutate: func(a *architecture) {
				for i := range a.Specs {
					a.Specs[i].JSON = jsonAllowed
				}
			},
			rule: architecture.jsonViolations,
			want: "no package is governed",
		},
		{
			name: "stdlib rule with an empty target set",
			mutate: func(a *architecture) {
				specIndex(a, "internal/a/internal/dom").StdlibOnly = false
			},
			rule: architecture.stdlibOnlyViolations,
			want: "no package is governed by the stdlib-only rule",
		},
		{
			name: "no-test-files rule with an empty target set",
			mutate: func(a *architecture) {
				specIndex(a, "cmd/svc").NoTestFiles = false
			},
			rule: architecture.noTestFilesViolations,
			want: "no package is governed by the no-test-files rule",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			arch := syntheticArchitecture()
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

func TestTestOnlyEdgeIsHonouredOnlyInTests(t *testing.T) {
	t.Parallel()

	arch := syntheticArchitecture()
	for i := range arch.Specs {
		if arch.Specs[i].Path == "internal/a/internal/impl" {
			arch.Specs[i].TestAllow = []string{"internal/config"}
		}
	}

	packageIndex(&arch, "internal/a/internal/impl").Tests[syntheticPath("internal/config")] = true

	if violations := arch.edgeViolations(); len(violations) > 0 {
		t.Fatalf("test-only edge must be allowed in tests, got %v", violations)
	}

	delete(packageIndex(&arch, "internal/a/internal/impl").Tests, syntheticPath("internal/config"))
	packageIndex(&arch, "internal/a/internal/impl").Production[syntheticPath("internal/config")] = true

	if violations := arch.edgeViolations(); len(violations) == 0 {
		t.Fatal("test-only edge must be rejected in production code")
	}
}

func TestProductionOnlyRestrictionIgnoresTests(t *testing.T) {
	t.Parallel()

	arch := syntheticArchitecture()
	arch.Restrictions[0].ProductionOnly = true
	packageIndex(&arch, "internal/a/internal/storage").Tests[syntheticPath("internal/a/internal/payload")] = true

	if violations := arch.restrictionViolations(); len(violations) > 0 {
		t.Fatalf("production-only restriction must ignore test imports, got %v", violations)
	}
}

func TestModuleCycleDetectionFindsLongCycle(t *testing.T) {
	t.Parallel()

	cycle := findModuleCycle(map[string][]string{"a": {"b"}, "b": {"c"}, "c": {"a"}})
	if len(cycle) != 4 {
		t.Fatalf("expected a closed cycle of three modules, got %v", cycle)
	}
}
