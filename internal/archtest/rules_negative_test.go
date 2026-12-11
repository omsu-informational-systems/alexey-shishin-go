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
			{Path: "internal/transport/events", Category: categoryTransport},
			{Path: "internal/config", Category: categoryRuntime},
			{
				Path: "internal/modules/a/api", Category: categoryModule, Module: "a", Contract: true,
				StdlibOnly: true, JSON: jsonForbiddenInProduction,
			},
			{Path: "internal/modules/a/impl", Category: categoryModule, Module: "a", Forbid: []string{"internal/modules/a/storage"}},
			{Path: "internal/modules/a/storage", Category: categoryModule, Module: "a"},
			{Path: "internal/modules/b/api", Category: categoryModule, Module: "b", Contract: true},
			{Path: "internal/modules/b/impl", Category: categoryModule, Module: "b"},
			{Path: "cmd/svc", Category: categoryRuntime, NoTestFiles: true, Allow: []string{"internal"}},
		},
		Dependencies: map[string][]string{"a": {}, "b": {"a"}},
		Restrictions: []importRestriction{
			{
				Name:              "events only from the composition root",
				Target:            "internal/transport/events",
				Importers:         []string{"cmd/svc"},
				RequiredImporters: []string{"cmd/svc"},
			},
			{
				Name:      "driver only from storage",
				Target:    "example.org/driver",
				Importers: []string{"internal/modules/a/storage"},
			},
		},
		Packages: []packageFacts{
			syntheticFacts("internal/platform/clock"),
			syntheticFacts("internal/transport/events", syntheticPath("internal/platform/clock")),
			syntheticFacts("internal/config"),
			syntheticFacts("internal/modules/a/api"),
			syntheticFacts("internal/modules/a/impl", syntheticPath("internal/modules/a/api"), syntheticPath("internal/platform/clock")),
			syntheticFacts("internal/modules/a/storage", "example.org/driver"),
			syntheticFacts("internal/modules/b/api"),
			syntheticFacts("internal/modules/b/impl", syntheticPath("internal/modules/a/api"), syntheticPath("internal/modules/b/api")),
			syntheticFacts("cmd/svc", syntheticPath("internal/transport/events"), syntheticPath("internal/modules/a/impl")),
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
				packageIndex(a, "internal/modules/a/impl").Production[syntheticPath("internal/modules/b/api")] = true
			},
			rule: architecture.edgeViolations,
			want: "internal/modules/a/impl",
		},
		{
			name: "module imports implementation of another module",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/modules/b/impl").Production[syntheticPath("internal/modules/a/impl")] = true
			},
			rule: architecture.edgeViolations,
			want: "internal/modules/b/impl",
		},
		{
			name: "platform imports a module",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/platform/clock").Production[syntheticPath("internal/modules/a/api")] = true
			},
			rule: architecture.edgeViolations,
			want: "internal/platform/clock",
		},
		{
			name: "module imports transport",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/modules/a/impl").Production[syntheticPath("internal/transport/events")] = true
			},
			rule: architecture.edgeViolations,
			want: "internal/transport/events",
		},
		{
			name: "module imports config in a test file",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/modules/a/impl").Tests[syntheticPath("internal/config")] = true
			},
			rule: architecture.edgeViolations,
			want: "internal/config",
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
			name: "module without contract",
			mutate: func(a *architecture) {
				for i := range a.Specs {
					a.Specs[i].Contract = false
				}
			},
			rule: architecture.moduleGraphViolations,
			want: "exposes no contract package",
		},
		{
			name: "forbidden intra-module import",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/modules/a/impl").Production[syntheticPath("internal/modules/a/storage")] = true
			},
			rule: architecture.forbiddenImportViolations,
			want: "internal/modules/a/impl must not import internal/modules/a/storage",
		},
		{
			name: "encoding/json in production",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/modules/a/api").Production["encoding/json"] = true
			},
			rule: architecture.jsonViolations,
			want: "must not import encoding/json",
		},
		{
			name: "third-party import in a stdlib-only package",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/modules/a/api").Production["example.org/driver"] = true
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
				packageIndex(a, "internal/modules/a/impl").Production[syntheticPath("internal/transport/events")] = true
			},
			rule: architecture.restrictionViolations,
			want: "internal/modules/a/impl must not import",
		},
		{
			name: "driver imported outside its adapter",
			mutate: func(a *architecture) {
				packageIndex(a, "internal/modules/b/impl").Tests["example.org/driver/sub"] = true
			},
			rule: architecture.restrictionViolations,
			want: "internal/modules/b/impl must not import example.org/driver/sub",
		},
		{
			name: "required importer stops importing",
			mutate: func(a *architecture) {
				delete(packageIndex(a, "cmd/svc").Production, syntheticPath("internal/transport/events"))
			},
			rule: architecture.restrictionViolations,
			want: "cmd/svc is expected to import",
		},
		{
			name: "restriction target nobody imports",
			mutate: func(a *architecture) {
				delete(packageIndex(a, "internal/modules/a/storage").Production, "example.org/driver")
			},
			rule: architecture.restrictionViolations,
			want: "the rule is vacuous",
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
		if arch.Specs[i].Path == "internal/modules/a/impl" {
			arch.Specs[i].TestAllow = []string{"internal/config"}
		}
	}

	packageIndex(&arch, "internal/modules/a/impl").Tests[syntheticPath("internal/config")] = true

	if violations := arch.edgeViolations(); len(violations) > 0 {
		t.Fatalf("test-only edge must be allowed in tests, got %v", violations)
	}

	delete(packageIndex(&arch, "internal/modules/a/impl").Tests, syntheticPath("internal/config"))
	packageIndex(&arch, "internal/modules/a/impl").Production[syntheticPath("internal/config")] = true

	if violations := arch.edgeViolations(); len(violations) == 0 {
		t.Fatal("test-only edge must be rejected in production code")
	}
}

func TestProductionOnlyRestrictionIgnoresTests(t *testing.T) {
	t.Parallel()

	arch := syntheticArchitecture()
	arch.Restrictions[0].ProductionOnly = true
	packageIndex(&arch, "internal/modules/a/impl").Tests[syntheticPath("internal/transport/events")] = true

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
