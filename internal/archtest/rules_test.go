package archtest_test

import (
	"fmt"
	"slices"
	"sort"
	"strings"
)

const (
	jsonPackage     = "encoding/json"
	internalRoot    = "internal"
	commandRoot     = "cmd"
	externalDotMark = "."
)

type architecture struct {
	ModulePath   string
	Specs        []*packageSpec
	Dependencies map[string][]string
	Restrictions []importRestriction
	Packages     []packageFacts
}

func (a architecture) violations() []string {
	var all []string

	all = append(all, a.classificationViolations()...)
	all = append(all, a.moduleGraphViolations()...)
	all = append(all, a.edgeViolations()...)
	all = append(all, a.forbiddenImportViolations()...)
	all = append(all, a.jsonViolations()...)
	all = append(all, a.stdlibOnlyViolations()...)
	all = append(all, a.noTestFilesViolations()...)
	all = append(all, a.restrictionViolations()...)

	return all
}

func (a architecture) specByPath() map[string]*packageSpec {
	specs := make(map[string]*packageSpec, len(a.Specs))
	for _, spec := range a.Specs {
		specs[spec.Path] = spec
	}

	return specs
}

func (a architecture) internalPath(importPath string) (string, bool) {
	rel, found := strings.CutPrefix(importPath, a.ModulePath+"/")

	return rel, found
}

func (a architecture) classificationViolations() []string {
	var out []string

	specs := a.specByPath()
	seen := map[string]bool{}

	for _, pkg := range a.Packages {
		seen[pkg.Path] = true
		if _, ok := specs[pkg.Path]; !ok {
			out = append(out, fmt.Sprintf("package %s is not classified in the manifest", pkg.Path))
		}
	}

	for _, spec := range a.Specs {
		if !seen[spec.Path] {
			out = append(out, fmt.Sprintf("manifest entry %s does not match any package", spec.Path))
		}
	}

	if len(a.Packages) == 0 {
		out = append(out, "no packages were scanned")
	}

	return out
}

func (a architecture) moduleGraphViolations() []string {
	var out []string

	modules := map[string]bool{}
	hasFacade := map[string]bool{}

	for _, spec := range a.Specs {
		if !spec.isModuleUnit() {
			continue
		}

		modules[spec.Module] = true

		if spec.isFacade() {
			hasFacade[spec.Module] = true
		}
	}

	if len(modules) == 0 {
		out = append(out, "manifest declares no modules")
	}

	for module := range modules {
		if module == "" {
			out = append(out, "a module package declares no module name")

			continue
		}

		if !hasFacade[module] {
			out = append(out, fmt.Sprintf("module %s has no facade package", module))
		}

		if _, ok := a.Dependencies[module]; !ok {
			out = append(out, fmt.Sprintf("module %s has no dependency declaration", module))
		}
	}

	for module, deps := range a.Dependencies {
		if !modules[module] {
			out = append(out, "dependency declaration for unknown module "+module)
		}

		for _, dep := range deps {
			if !modules[dep] {
				out = append(out, fmt.Sprintf("module %s depends on unknown module %s", module, dep))
			}
		}
	}

	if cycle := findModuleCycle(a.Dependencies); cycle != nil {
		out = append(out, "module dependency cycle: "+strings.Join(cycle, " -> "))
	}

	return out
}

func findModuleCycle(deps map[string][]string) []string {
	const (
		unvisited = iota
		visiting
		done
	)

	state := map[string]int{}

	var stack []string

	var visit func(string) []string

	visit = func(module string) []string {
		switch state[module] {
		case visiting:
			start := slices.Index(stack, module)

			return append(slices.Clone(stack[start:]), module)
		case done:
			return nil
		}

		state[module] = visiting

		stack = append(stack, module)

		for _, dep := range deps[module] {
			if cycle := visit(dep); cycle != nil {
				return cycle
			}
		}

		stack = stack[:len(stack)-1]
		state[module] = done

		return nil
	}

	modules := make([]string, 0, len(deps))
	for module := range deps {
		modules = append(modules, module)
	}

	sort.Strings(modules)

	for _, module := range modules {
		if cycle := visit(module); cycle != nil {
			return cycle
		}
	}

	return nil
}

func pathMatches(path, pattern string) bool {
	return path == pattern || strings.HasPrefix(path, pattern+"/")
}

func matchesAny(path string, patterns []string) bool {
	for _, pattern := range patterns {
		if pathMatches(path, pattern) {
			return true
		}
	}

	return false
}

func (a architecture) edgeAllowed(from, to *packageSpec, isTest bool) bool {
	if from.Path == to.Path || from.Category == categoryTooling {
		return true
	}

	if slices.Contains(from.Allow, to.Path) || isTest && slices.Contains(from.TestAllow, to.Path) {
		return true
	}

	switch from.Category {
	case categoryPlatform, categoryRuntime:
		return to.Category == categoryPlatform
	case categoryModuleFacade, categoryModuleInternal, categoryModuleTestSupport:
		return a.moduleEdgeAllowed(from, to)
	case categoryTooling:
		return true
	}

	return false
}

func (a architecture) moduleEdgeAllowed(from, to *packageSpec) bool {
	if to.Category == categoryPlatform {
		return true
	}

	if !to.isModuleUnit() {
		return false
	}

	if to.Module == from.Module {
		return true
	}

	return (to.isFacade() || to.isTestSupport()) && slices.Contains(a.Dependencies[from.Module], to.Module)
}

func importsOf(pkg packageFacts) []importUse {
	var uses []importUse

	for imp := range pkg.Production {
		uses = append(uses, importUse{Path: imp})
	}

	for imp := range pkg.Tests {
		uses = append(uses, importUse{Path: imp, Test: true})
	}

	sort.Slice(uses, func(i, j int) bool {
		if uses[i].Path != uses[j].Path {
			return uses[i].Path < uses[j].Path
		}

		return !uses[i].Test && uses[j].Test
	})

	return uses
}

type importUse struct {
	Path string
	Test bool
}

func (a architecture) edgeViolations() []string {
	var out []string

	specs := a.specByPath()

	for _, pkg := range a.Packages {
		from, ok := specs[pkg.Path]
		if !ok {
			continue
		}

		for _, use := range importsOf(pkg) {
			rel, internal := a.internalPath(use.Path)
			if !internal {
				continue
			}

			to, known := specs[rel]
			if !known {
				out = append(out, fmt.Sprintf("%s imports unclassified package %s", pkg.Path, rel))

				continue
			}

			if !a.edgeAllowed(from, to, use.Test) {
				out = append(out, fmt.Sprintf("%s (%s) must not import %s (%s)%s",
					pkg.Path, describe(from), rel, describe(to), testMark(use.Test)))
			}
		}
	}

	return out
}

func describe(spec *packageSpec) string {
	if spec.Module == "" {
		return string(spec.Category)
	}

	return fmt.Sprintf("%s:%s", spec.Category, spec.Module)
}

func testMark(isTest bool) string {
	if isTest {
		return " in tests"
	}

	return ""
}

func (a architecture) forbiddenImportViolations() []string {
	var out []string

	specs := a.specByPath()
	forbiddenEverywhere := 0

	for _, pkg := range a.Packages {
		spec, ok := specs[pkg.Path]
		if !ok {
			continue
		}

		forbiddenEverywhere += len(spec.Forbid)

		for _, use := range importsOf(pkg) {
			rel, internal := a.internalPath(use.Path)
			if internal && matchesAny(rel, spec.Forbid) {
				out = append(out, fmt.Sprintf("%s must not import %s%s", pkg.Path, rel, testMark(use.Test)))
			}
		}
	}

	if forbiddenEverywhere == 0 {
		out = append(out, "no package declares forbidden imports")
	}

	return out
}

func (a architecture) jsonViolations() []string {
	var out []string

	specs := a.specByPath()
	governed := 0

	for _, pkg := range a.Packages {
		spec, ok := specs[pkg.Path]
		if !ok || spec.JSON == jsonAllowed {
			continue
		}

		governed++

		for _, use := range importsOf(pkg) {
			if !pathMatches(use.Path, jsonPackage) {
				continue
			}

			if !use.Test || spec.JSON == jsonForbiddenEverywhere {
				out = append(out, fmt.Sprintf("%s must not import %s%s", pkg.Path, jsonPackage, testMark(use.Test)))
			}
		}
	}

	if governed == 0 {
		out = append(out, "no package is governed by the encoding/json rule")
	}

	return out
}

func (a architecture) stdlibOnlyViolations() []string {
	var out []string

	specs := a.specByPath()
	governed := 0

	for _, pkg := range a.Packages {
		spec, ok := specs[pkg.Path]
		if !ok || !spec.StdlibOnly {
			continue
		}

		governed++

		for _, use := range importsOf(pkg) {
			first := strings.SplitN(use.Path, "/", 2)[0]
			if strings.Contains(first, externalDotMark) && !a.isSelfImport(pkg, use.Path) {
				out = append(out, fmt.Sprintf("%s must import only the standard library, got %s", pkg.Path, use.Path))
			}
		}
	}

	if governed == 0 {
		out = append(out, "no package is governed by the stdlib-only rule")
	}

	return out
}

func (a architecture) isSelfImport(pkg packageFacts, importPath string) bool {
	return importPath == a.ModulePath+"/"+pkg.Path
}

func (a architecture) noTestFilesViolations() []string {
	var out []string

	specs := a.specByPath()
	governed := 0

	for _, pkg := range a.Packages {
		spec, ok := specs[pkg.Path]
		if !ok || !spec.NoTestFiles {
			continue
		}

		governed++

		if pkg.HasTestFile {
			out = append(out, pkg.Path+" must not contain test files")
		}
	}

	if governed == 0 {
		out = append(out, "no package is governed by the no-test-files rule")
	}

	return out
}

func (a architecture) resolveTarget(target string) string {
	if pathMatches(target, internalRoot) || pathMatches(target, commandRoot) {
		return a.ModulePath + "/" + target
	}

	return target
}

func (a architecture) restrictionViolations() []string {
	var out []string

	for _, restriction := range a.Restrictions {
		target := a.resolveTarget(restriction.Target)
		importers := map[string]bool{}

		for _, pkg := range a.Packages {
			for _, use := range importsOf(pkg) {
				if !pathMatches(use.Path, target) || pathMatches(pkg.Path, strings.TrimPrefix(target, a.ModulePath+"/")) {
					continue
				}

				if use.Test && restriction.ProductionOnly {
					continue
				}

				importers[pkg.Path] = true

				if !slices.Contains(restriction.Importers, pkg.Path) {
					out = append(out, fmt.Sprintf("%s: %s must not import %s%s",
						restriction.Name, pkg.Path, use.Path, testMark(use.Test)))

					continue
				}

				if restriction.ModuleFileOnly && !use.Test && !pkg.ModuleFile.imports(use.Path) {
					out = append(out, fmt.Sprintf("%s: %s must import %s from %s only",
						restriction.Name, pkg.Path, use.Path, moduleFileName))
				}
			}
		}

		out = append(out, requiredImporterViolations(restriction, importers)...)
	}

	if len(a.Restrictions) == 0 {
		out = append(out, "no import restrictions are declared")
	}

	return out
}

func requiredImporterViolations(restriction importRestriction, importers map[string]bool) []string {
	var out []string

	if len(importers) == 0 {
		out = append(out, fmt.Sprintf("%s: target %s is imported by no package, so the rule is vacuous",
			restriction.Name, restriction.Target))
	}

	for _, required := range restriction.RequiredImporters {
		if !importers[required] {
			out = append(out, fmt.Sprintf("%s: %s is expected to import %s", restriction.Name, required, restriction.Target))
		}
	}

	return out
}
