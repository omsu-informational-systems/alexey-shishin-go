package archtest_test

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func moduleFileArchitecture() architecture {
	arch := syntheticArchitecture()
	arch.Restrictions = []importRestriction{{
		Name:              "payload only from the module file",
		Target:            "internal/a/internal/payload",
		Importers:         []string{"internal/a"},
		ModuleFileOnly:    true,
		RequiredImporters: []string{"internal/a"},
	}}

	facade := packageIndex(&arch, "internal/a")
	facade.Production[syntheticPath("internal/a/internal/payload")] = true
	facade.ModuleFile = &moduleFile{Imports: map[string]bool{syntheticPath("internal/a/internal/payload"): true}}

	delete(packageIndex(&arch, "internal/a/internal/impl").Production, syntheticPath("internal/a/internal/payload"))

	return arch
}

func TestModuleFileOnlyRestrictionAcceptsTheModuleFile(t *testing.T) {
	t.Parallel()

	if violations := moduleFileArchitecture().restrictionViolations(); len(violations) > 0 {
		t.Fatalf("an import from module.go must satisfy the rule, got %v", violations)
	}
}

func TestModuleFileOnlyRestrictionRejectsOtherFilesOfTheFacade(t *testing.T) {
	t.Parallel()

	arch := moduleFileArchitecture()
	packageIndex(&arch, "internal/a").ModuleFile = &moduleFile{}

	violations := strings.Join(arch.restrictionViolations(), "\n")
	if !strings.Contains(violations, "internal/a must import") || !strings.Contains(violations, "from module.go only") {
		t.Fatalf("an import from another facade file must be rejected, got %s", violations)
	}
}

func TestModuleFileOnlyRestrictionRejectsOtherPackages(t *testing.T) {
	t.Parallel()

	arch := moduleFileArchitecture()
	packageIndex(&arch, "internal/a/internal/impl").Production[syntheticPath("internal/a/internal/payload")] = true

	violations := strings.Join(arch.restrictionViolations(), "\n")
	if !strings.Contains(violations, "internal/a/internal/impl must not import") {
		t.Fatalf("an import from a sibling package must be rejected, got %s", violations)
	}
}

func TestModuleDependenciesMatchTheDeclaredGraph(t *testing.T) {
	t.Parallel()

	want := map[string][]string{
		moduleProcessing: {moduleIdentity, moduleMarket},
		moduleIdentity:   {},
		moduleMarket:     {},
	}

	if !reflect.DeepEqual(moduleDependencies, want) {
		t.Fatalf("module graph = %v, want %v", moduleDependencies, want)
	}
}

func TestSyntheticModuleGraphCyclesAreDetected(t *testing.T) {
	t.Parallel()

	if cycle := findModuleCycle(map[string][]string{"x": {"y"}, "y": {"x"}}); len(cycle) != 3 {
		t.Fatalf("expected a closed two-module cycle, got %v", cycle)
	}

	if cycle := findModuleCycle(moduleDependencies); cycle != nil {
		t.Fatalf("the real module graph must be acyclic, got %v", cycle)
	}
}

func TestEveryManifestCategoryIsKnownAndEveryModuleNamesItsOwner(t *testing.T) {
	t.Parallel()

	known := map[category]bool{
		categoryPlatform: true, categoryModuleFacade: true, categoryModuleInternal: true,
		categoryModuleTestSupport: true, categoryRuntime: true, categoryTooling: true,
	}

	for _, spec := range repositoryManifest {
		if !known[spec.Category] {
			t.Errorf("%s has unknown category %q", spec.Path, spec.Category)
		}

		if spec.isModuleUnit() != (spec.Module != "") {
			t.Errorf("%s: module name %q does not match category %q", spec.Path, spec.Module, spec.Category)
		}
	}

	owners := slices.Sorted(maps.Keys(moduleDependencies))
	if len(owners) != 3 {
		t.Errorf("expected three modules, got %v", owners)
	}
}

func TestFacadeBudgetsEqualTheCurrentSymbolCount(t *testing.T) {
	t.Parallel()

	arch, _ := repositoryArchitecture(t)
	checked := 0

	for _, spec := range arch.Specs {
		if !spec.isFacade() {
			continue
		}

		pkg, found := arch.packageByPath(spec.Path)
		if !found {
			t.Errorf("facade %s was not scanned", spec.Path)

			continue
		}

		checked++

		if got := len(pkg.API.Exported); got != spec.APIBudget {
			t.Errorf("facade %s exports %d symbols from %s, budget is %d", spec.Path, got, apiFileName, spec.APIBudget)
		}
	}

	if checked != len(moduleDependencies) {
		t.Errorf("expected one facade per module, checked %d", checked)
	}
}

func TestCompositionRootIsGovernedByTheClockRuleWithoutExemption(t *testing.T) {
	t.Parallel()

	for _, spec := range repositoryManifest {
		if spec.Path == "cmd/service" {
			if !spec.InjectedClock || !spec.NoTestFiles {
				t.Fatalf("cmd/service must forbid direct clock calls and test files, got %+v", spec)
			}

			return
		}
	}

	t.Fatal("cmd/service is missing from the manifest")
}

func TestCompositionRootMayNotImportModuleInternalsThroughAllowList(t *testing.T) {
	t.Parallel()

	arch, _ := repositoryArchitecture(t)

	for _, spec := range arch.Specs {
		if spec.Category != categoryRuntime {
			continue
		}

		for _, allowed := range spec.Allow {
			target, known := arch.specByPath()[allowed]
			if !known {
				t.Errorf("%s allows unknown package %s", spec.Path, allowed)

				continue
			}

			if target.isModuleUnit() && !target.isFacade() {
				t.Errorf("%s allows module internal %s", spec.Path, allowed)
			}
		}
	}
}
