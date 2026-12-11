package archtest_test

import (
	"reflect"
	"testing"
)

type namedRule struct {
	Name string
	Run  func(architecture) []string
}

func architectureRules() []namedRule {
	return append(append(baseRules(), guardRules()...), facadeRules()...)
}

func baseRules() []namedRule {
	return []namedRule{
		{"classification", architecture.classificationViolations},
		{"module graph", architecture.moduleGraphViolations},
		{"allowed edges", architecture.edgeViolations},
		{"forbidden imports", architecture.forbiddenImportViolations},
		{"encoding/json", architecture.jsonViolations},
		{"stdlib only", architecture.stdlibOnlyViolations},
		{"no test files", architecture.noTestFilesViolations},
		{"import restrictions", architecture.restrictionViolations},
	}
}

func repositoryArchitecture(t *testing.T) (architecture, repository) {
	t.Helper()

	repo := loadRepository(t)

	return architecture{
		ModulePath:   repo.ModulePath,
		Specs:        repositoryManifest,
		Dependencies: moduleDependencies,
		Restrictions: repositoryRestrictions,
		Packages:     repo.Packages,
	}, repo
}

func TestRepositoryArchitecture(t *testing.T) {
	t.Parallel()

	arch, _ := repositoryArchitecture(t)

	for _, rule := range architectureRules() {
		t.Run(rule.Name, func(t *testing.T) {
			t.Parallel()

			for _, violation := range rule.Run(arch) {
				t.Error(violation)
			}
		})
	}
}

func TestScannedPackagesMatchGoList(t *testing.T) {
	t.Parallel()

	_, repo := repositoryArchitecture(t)

	scanned := make([]string, 0, len(repo.Packages))
	for _, pkg := range repo.Packages {
		scanned = append(scanned, pkg.Path)
	}

	listed := goListPackages(t, repo)
	if len(listed) == 0 {
		t.Fatal("go list reported no packages")
	}

	if !reflect.DeepEqual(scanned, listed) {
		t.Errorf("scanned packages differ from go list\nscanned: %v\ngo list: %v", scanned, listed)
	}
}

func TestModuleDependenciesAreAcyclic(t *testing.T) {
	t.Parallel()

	if cycle := findModuleCycle(moduleDependencies); cycle != nil {
		t.Errorf("module dependency cycle: %v", cycle)
	}
}
