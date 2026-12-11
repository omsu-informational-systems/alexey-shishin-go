package archtest_test

import (
	"fmt"
	"slices"
	"strings"
)

const facadeSeparator = "/"

func isRootFileAllowed(name string) bool {
	switch name {
	case apiFileName, moduleFileName, "doc.go":
		return true
	}

	return strings.HasSuffix(name, testFileSuffix)
}

func (a architecture) packageByPath(path string) (packageFacts, bool) {
	for _, pkg := range a.Packages {
		if pkg.Path == path {
			return pkg, true
		}
	}

	return packageFacts{}, false
}

func (a architecture) platformIsolationViolations() []string {
	var out []string

	specs := a.specByPath()
	governed := 0

	for _, pkg := range a.Packages {
		spec, ok := specs[pkg.Path]
		if !ok || spec.Category != categoryPlatform {
			continue
		}

		governed++

		for _, use := range importsOf(pkg) {
			rel, internal := a.internalPath(use.Path)
			if !internal {
				continue
			}

			target, known := specs[rel]
			if known && (target.isModuleUnit() || target.Category == categoryRuntime) {
				out = append(out, fmt.Sprintf("platform package %s must not import module or runtime package %s%s",
					pkg.Path, rel, testMark(use.Test)))
			}
		}
	}

	if governed == 0 {
		out = append(out, "no package is governed by the platform isolation rule")
	}

	return out
}

func (a architecture) facadeLayoutViolations() []string {
	var out []string

	governed := 0

	for _, spec := range a.Specs {
		if !spec.isFacade() {
			continue
		}

		governed++

		pkg, found := a.packageByPath(spec.Path)
		if !found {
			continue
		}

		if !pkg.API.Present {
			out = append(out, fmt.Sprintf("facade %s has no %s", spec.Path, apiFileName))
		}

		for _, file := range pkg.Files {
			if !isRootFileAllowed(file) {
				out = append(out, fmt.Sprintf("facade %s holds unexpected root file %s", spec.Path, file))
			}
		}
	}

	if governed == 0 {
		out = append(out, "no package is governed by the facade layout rule")
	}

	return out
}

func (a architecture) apiPurityViolations() []string {
	var out []string

	governed := 0

	for _, spec := range a.Specs {
		if !spec.isFacade() {
			continue
		}

		pkg, found := a.packageByPath(spec.Path)
		if !found {
			continue
		}

		governed++

		for _, violation := range pkg.API.Violations {
			out = append(out, fmt.Sprintf("%s/%s must hold only types, constants and thin functions: %s",
				spec.Path, apiFileName, violation))
		}
	}

	if governed == 0 {
		out = append(out, "no package is governed by the api purity rule")
	}

	return out
}

func (a architecture) apiBudgetViolations() []string {
	var out []string

	governed := 0

	for _, spec := range a.Specs {
		if !spec.isFacade() {
			continue
		}

		pkg, found := a.packageByPath(spec.Path)
		if !found {
			continue
		}

		governed++

		if spec.APIBudget <= 0 {
			out = append(out, fmt.Sprintf("facade %s declares no %s symbol budget", spec.Path, apiFileName))

			continue
		}

		if exported := len(pkg.API.Exported); exported > spec.APIBudget {
			out = append(out, fmt.Sprintf("facade %s exports %d symbols from %s, budget is %d",
				spec.Path, exported, apiFileName, spec.APIBudget))
		}
	}

	if governed == 0 {
		out = append(out, "no package is governed by the api budget rule")
	}

	return out
}

func (a architecture) facadeIdentifierViolations() []string {
	var out []string

	specs := a.specByPath()
	governed := 0

	for _, spec := range a.Specs {
		if !spec.isFacade() {
			continue
		}

		facade, found := a.packageByPath(spec.Path)
		if !found {
			continue
		}

		governed++

		out = append(out, a.identifierViolationsOf(spec, facade, specs)...)
	}

	if governed == 0 {
		out = append(out, "no package is governed by the facade identifier rule")
	}

	return out
}

func (a architecture) identifierViolationsOf(
	facade *packageSpec, facts packageFacts, specs map[string]*packageSpec,
) []string {
	var out []string

	importPath := a.ModulePath + facadeSeparator + facade.Path

	for _, pkg := range a.Packages {
		if pathMatches(pkg.Path, facade.Path) {
			continue
		}

		used := pkg.Uses[importPath]
		if len(used) == 0 {
			continue
		}

		allowModuleFile := specs[pkg.Path] != nil && pathMatches(pkg.Path, commandRoot)

		for _, name := range sortedKeys(used) {
			if facts.API.Exported[name] || allowModuleFile && facts.ModuleFile.exports(name) {
				continue
			}

			out = append(out, fmt.Sprintf("%s references %s.%s which %s does not declare in %s",
				pkg.Path, facade.Path, name, facade.Path, apiFileName))
		}
	}

	return out
}

func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	return keys
}

func (a architecture) testSupportViolations() []string {
	var out []string

	specs := a.specByPath()
	governed := 0

	for _, spec := range a.Specs {
		if spec.isTestSupport() {
			governed++
		}
	}

	for _, pkg := range a.Packages {
		from, ok := specs[pkg.Path]
		if !ok || from.isTestSupport() {
			continue
		}

		for imp := range pkg.Production {
			rel, internal := a.internalPath(imp)
			if !internal {
				continue
			}

			if target, known := specs[rel]; known && target.isTestSupport() {
				out = append(out, fmt.Sprintf("production package %s must not import test support package %s", pkg.Path, rel))
			}
		}
	}

	if governed == 0 {
		out = append(out, "no package is governed by the test support rule")
	}

	return out
}

func (a architecture) runtimeBoundaryViolations() []string {
	var out []string

	specs := a.specByPath()
	governed := 0

	for _, pkg := range a.Packages {
		from, ok := specs[pkg.Path]
		if !ok || from.Category != categoryRuntime || !pathMatches(pkg.Path, commandRoot) {
			continue
		}

		governed++

		for _, use := range importsOf(pkg) {
			rel, internal := a.internalPath(use.Path)
			if !internal {
				continue
			}

			if target, known := specs[rel]; known && target.isModuleUnit() && !target.isFacade() {
				out = append(out, fmt.Sprintf("composition root %s must not import module internal %s%s",
					pkg.Path, rel, testMark(use.Test)))
			}
		}
	}

	if governed == 0 {
		out = append(out, "no package is governed by the composition root boundary rule")
	}

	return out
}

func guardRules() []namedRule {
	return []namedRule{
		{"platform isolation", architecture.platformIsolationViolations},
		{"test support only from tests", architecture.testSupportViolations},
	}
}

func facadeRules() []namedRule {
	return []namedRule{
		{"facade layout", architecture.facadeLayoutViolations},
		{"api purity", architecture.apiPurityViolations},
		{"api budget", architecture.apiBudgetViolations},
		{"facade identifiers", architecture.facadeIdentifierViolations},
	}
}
