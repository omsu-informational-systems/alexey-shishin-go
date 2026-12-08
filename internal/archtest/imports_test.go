package archtest_test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const modulePrefix = "github.com/omsu-informational-systems/alexey-shishin/internal/"

func packageImportsFiltered(t *testing.T, pkgDir string, includeTests bool) map[string]bool {
	t.Helper()

	imports := map[string]bool{}
	fset := token.NewFileSet()

	entries, err := os.ReadDir(pkgDir)
	if err != nil {
		t.Fatalf("read dir %s: %v", pkgDir, err)
	}

	for _, entry := range entries {
		name := entry.Name()

		isTest := strings.HasSuffix(name, "_test.go")
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || (isTest && !includeTests) {
			continue
		}

		path := filepath.Join(pkgDir, name)

		file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse imports of %s: %v", path, err)
		}

		for _, imp := range file.Imports {
			value, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("unquote import path in %s: %v", path, err)
			}

			imports[value] = true
		}
	}

	return imports
}

func packageImports(t *testing.T, pkgDir string) map[string]bool {
	t.Helper()

	return packageImportsFiltered(t, pkgDir, true)
}

func productionImports(t *testing.T, pkgDir string) map[string]bool {
	t.Helper()

	return packageImportsFiltered(t, pkgDir, false)
}

func assertNoneImported(t *testing.T, pkgDir string, forbidden ...string) {
	t.Helper()

	imports := packageImports(t, pkgDir)
	for _, f := range forbidden {
		for imp := range imports {
			if importMatchesPrefix(imp, f) {
				t.Errorf("%s must not import %q (matched %q)", pkgDir, f, imp)
			}
		}
	}
}

func assertNoneImportedInProduction(t *testing.T, pkgDir string, forbidden ...string) {
	t.Helper()

	imports := productionImports(t, pkgDir)
	for _, f := range forbidden {
		for imp := range imports {
			if importMatchesPrefix(imp, f) {
				t.Errorf("%s production files must not import %q (matched %q)", pkgDir, f, imp)
			}
		}
	}
}

func importMatchesPrefix(imp, forbidden string) bool {
	if imp == forbidden {
		return true
	}

	return strings.HasPrefix(imp, forbidden+"/")
}

func TestPgxAndKafkaGoImportedOnlyFromAdapters(t *testing.T) {
	t.Parallel()

	forbidden := []string{"github.com/jackc/pgx/v5", "github.com/segmentio/kafka-go"}
	allowed := map[string]bool{
		filepath.Join("..", "postgres"):                 true,
		filepath.Join("..", "postgres", "postgrestest"): true,
		filepath.Join("..", "broker"):                   true,
	}

	root := ".."

	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatalf("read dir %s: %v", root, err)
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		pkgDir := filepath.Join(root, entry.Name())
		if allowed[pkgDir] {
			continue
		}

		assertNoneImported(t, pkgDir, forbidden...)

		sub, err := os.ReadDir(pkgDir)
		if err != nil {
			continue
		}

		for _, s := range sub {
			if !s.IsDir() {
				continue
			}

			subDir := filepath.Join(pkgDir, s.Name())
			if allowed[subDir] {
				continue
			}

			assertNoneImported(t, subDir, forbidden...)
		}
	}
}

func TestStrategyAndVWAPDoNotImportLedgerOrPostgres(t *testing.T) {
	t.Parallel()

	forbidden := []string{modulePrefix + "ledger", modulePrefix + "postgres"}
	assertNoneImported(t, filepath.Join("..", "strategy"), forbidden...)
	assertNoneImported(t, filepath.Join("..", "strategy", "vwap"), forbidden...)
}

func TestStrategyAndVWAPDoNotImportEventsBrokerMessagingOrAdapters(t *testing.T) {
	t.Parallel()

	forbidden := []string{
		modulePrefix + "events",
		modulePrefix + "broker",
		modulePrefix + "messaging",
		modulePrefix + "httpserver",
		modulePrefix + "config",
		"github.com/segmentio/kafka-go",
		"github.com/jackc/pgx/v5",
	}
	assertNoneImported(t, filepath.Join("..", "strategy"), forbidden...)
	assertNoneImported(t, filepath.Join("..", "strategy", "vwap"), forbidden...)
}

func TestRegistrationAndAppDoNotImportBrokerOrEvents(t *testing.T) {
	t.Parallel()

	forbidden := []string{modulePrefix + "broker", modulePrefix + "events"}
	assertNoneImported(t, filepath.Join("..", "registration"), forbidden...)
	assertNoneImported(t, filepath.Join("..", "app"), forbidden...)
}

func TestMessagingImportedOnlyFromCmdService(t *testing.T) {
	t.Parallel()

	messagingImportPath := modulePrefix + "messaging"
	allowed := map[string]bool{
		filepath.Join("..", "..", "cmd", "service"): true,
		filepath.Join("..", "messaging"):            true,
	}

	root := ".."

	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatalf("read dir %s: %v", root, err)
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		pkgDir := filepath.Join(root, entry.Name())
		if allowed[pkgDir] {
			continue
		}

		assertNoneImported(t, pkgDir, messagingImportPath)
	}

	cmdServiceDir := filepath.Join("..", "..", "cmd", "service")
	if _, err := os.Stat(cmdServiceDir); err == nil {
		assertImported := packageImports(t, cmdServiceDir)
		if !assertImported[messagingImportPath] {
			t.Errorf("expected %s to import %q", cmdServiceDir, messagingImportPath)
		}
	}
}

func TestVWAPDoesNotImportEvents(t *testing.T) {
	t.Parallel()

	forbidden := []string{modulePrefix + "events"}
	assertNoneImported(t, filepath.Join("..", "strategy", "vwap"), forbidden...)
}

func TestCandlesDoesNotImportBrokerEventsMessagingOrAdapters(t *testing.T) {
	t.Parallel()

	forbidden := []string{
		modulePrefix + "broker",
		modulePrefix + "events",
		modulePrefix + "messaging",
		modulePrefix + "httpserver",
		modulePrefix + "config",
		"github.com/segmentio/kafka-go",
		"github.com/jackc/pgx/v5",
		"encoding/json",
	}
	assertNoneImported(t, filepath.Join("..", "candles"), forbidden...)
}

func TestRecommendationResultDoesNotImportEventsBrokerMessagingOrAdapters(t *testing.T) {
	t.Parallel()

	forbidden := []string{
		modulePrefix + "events",
		modulePrefix + "broker",
		modulePrefix + "messaging",
		modulePrefix + "httpserver",
		modulePrefix + "config",
		modulePrefix + "postgres",
		modulePrefix + "ledger",
		modulePrefix + "strategy",
		"github.com/segmentio/kafka-go",
		"github.com/jackc/pgx/v5",
		"encoding/json",
	}
	assertNoneImported(t, filepath.Join("..", "recommendationresult"), forbidden...)
}

func TestPostgresDoesNotImportStrategy(t *testing.T) {
	t.Parallel()

	forbidden := []string{modulePrefix + "strategy"}
	assertNoneImported(t, filepath.Join("..", "postgres"), forbidden...)
}

func TestPostgresDoesNotImportEvents(t *testing.T) {
	t.Parallel()

	forbidden := []string{modulePrefix + "events"}
	assertNoneImported(t, filepath.Join("..", "postgres"), forbidden...)
}

func TestLedgerDoesNotImportEventsBrokerMessagingOrAdapters(t *testing.T) {
	t.Parallel()

	forbidden := []string{
		modulePrefix + "events",
		modulePrefix + "broker",
		modulePrefix + "messaging",
		modulePrefix + "httpserver",
		modulePrefix + "config",
		"github.com/segmentio/kafka-go",
		"github.com/jackc/pgx/v5",
	}
	assertNoneImported(t, filepath.Join("..", "ledger"), forbidden...)
	assertNoneImported(t, filepath.Join("..", "ledger", "storecontract"), forbidden...)
}

func TestStrategyAndLedgerProductionDoNotImportEncodingJSON(t *testing.T) {
	t.Parallel()

	assertNoneImportedInProduction(t, filepath.Join("..", "strategy"), "encoding/json")
	assertNoneImportedInProduction(t, filepath.Join("..", "ledger"), "encoding/json")
}

func TestMarketAndRegistrationProductionDoNotImportEncodingJSON(t *testing.T) {
	t.Parallel()

	assertNoneImportedInProduction(t, filepath.Join("..", "market"), "encoding/json")
	assertNoneImportedInProduction(t, filepath.Join("..", "registration"), "encoding/json")
}

func TestAccountDoesNotImportBrokerEventsMessagingOrAdapters(t *testing.T) {
	t.Parallel()

	forbidden := []string{
		modulePrefix + "events",
		modulePrefix + "broker",
		modulePrefix + "messaging",
		modulePrefix + "httpserver",
		modulePrefix + "config",
		"github.com/segmentio/kafka-go",
		"github.com/jackc/pgx/v5",
	}
	assertNoneImported(t, filepath.Join("..", "account"), forbidden...)
}

func TestMarketAppAndCandlesDoNotImportBrokerEventsMessagingOrAdapters(t *testing.T) {
	t.Parallel()

	forbidden := []string{
		modulePrefix + "events",
		modulePrefix + "broker",
		modulePrefix + "messaging",
		modulePrefix + "httpserver",
		modulePrefix + "config",
		"github.com/segmentio/kafka-go",
		"github.com/jackc/pgx/v5",
	}
	assertNoneImported(t, filepath.Join("..", "market"), forbidden...)
	assertNoneImported(t, filepath.Join("..", "app"), forbidden...)
	assertNoneImported(t, filepath.Join("..", "candles"), forbidden...)
	assertNoneImported(t, filepath.Join("..", "registration"), forbidden...)
}

func TestMarketImportsOnlyStdlib(t *testing.T) {
	t.Parallel()

	pkgDir := filepath.Join("..", "market")
	selfImport := modulePrefix + "market"

	imports := packageImports(t, pkgDir)
	for imp := range imports {
		if imp == selfImport {
			continue
		}

		domain := strings.SplitN(imp, "/", 2)[0]
		if strings.Contains(domain, ".") {
			t.Errorf("%s must not import non-stdlib package %q", pkgDir, imp)
		}
	}
}

func TestVWAPProductionDoesNotImportEncodingJSON(t *testing.T) {
	t.Parallel()

	assertNoneImportedInProduction(t, filepath.Join("..", "strategy", "vwap"), "encoding/json")
}

var eventsImportAllowedProductionDirs = map[string]bool{
	filepath.Join("..", "messaging"):                      true,
	filepath.Join("..", "broker"):                         true,
	filepath.Join("..", "heartbeat"):                      true,
	filepath.Join("..", "..", "cmd", "service"):           true,
	filepath.Join("..", "events"):                         true,
	filepath.Join("..", "events", "eventstest"):           true,
	filepath.Join("..", "events", "candleevents"):         true,
	filepath.Join("..", "events", "heartbeatevents"):      true,
	filepath.Join("..", "events", "recommendationevents"): true,
	filepath.Join("..", "events", "registrationevents"):   true,
}

func eventsImportAllowedFor(pkgDir string, isTestFile bool) bool {
	if eventsImportAllowedProductionDirs[pkgDir] {
		return true
	}

	if !isTestFile {
		return false
	}

	testAllowedDirs := map[string]bool{
		filepath.Join("..", "messaging"): true,
		filepath.Join("..", "broker"):    true,
		filepath.Join("..", "heartbeat"): true,
	}

	return testAllowedDirs[pkgDir]
}

func TestEventsImportAllowedForMatchesTheWhitelist(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		pkgDir     string
		isTestFile bool
		want       bool
	}{
		{"messaging production", filepath.Join("..", "messaging"), false, true},
		{"broker production", filepath.Join("..", "broker"), false, true},
		{"heartbeat production", filepath.Join("..", "heartbeat"), false, true},
		{"cmd service production", filepath.Join("..", "..", "cmd", "service"), false, true},
		{"events itself", filepath.Join("..", "events"), false, true},
		{"events eventstest", filepath.Join("..", "events", "eventstest"), false, true},
		{"events candleevents", filepath.Join("..", "events", "candleevents"), false, true},
		{"candles production", filepath.Join("..", "candles"), false, false},
		{"candles test file", filepath.Join("..", "candles"), true, false},
		{"strategy production", filepath.Join("..", "strategy"), false, false},
		{"broker test file", filepath.Join("..", "broker"), true, true},
		{"messaging test file", filepath.Join("..", "messaging"), true, true},
		{"heartbeat test file", filepath.Join("..", "heartbeat"), true, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			got := eventsImportAllowedFor(c.pkgDir, c.isTestFile)
			if got != c.want {
				t.Errorf("eventsImportAllowedFor(%q, %v) = %v, want %v", c.pkgDir, c.isTestFile, got, c.want)
			}
		})
	}
}

func TestEventsImportedOnlyFromWhitelistedPackages(t *testing.T) {
	t.Parallel()

	eventsImportPath := modulePrefix + "events"

	walkRoots := []string{"..", filepath.Join("..", "..", "cmd")}
	for _, root := range walkRoots {
		err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}

			if !d.IsDir() {
				return nil
			}

			entries, err := os.ReadDir(path)
			if err != nil {
				return err
			}

			hasGoFiles := false

			for _, e := range entries {
				if !e.IsDir() && strings.HasSuffix(e.Name(), ".go") {
					hasGoFiles = true

					break
				}
			}

			if !hasGoFiles {
				return nil
			}

			fset := token.NewFileSet()

			for _, e := range entries {
				name := e.Name()
				if e.IsDir() || !strings.HasSuffix(name, ".go") {
					continue
				}

				isTestFile := strings.HasSuffix(name, "_test.go")
				filePath := filepath.Join(path, name)

				file, err := parser.ParseFile(fset, filePath, nil, parser.ImportsOnly)
				if err != nil {
					return err
				}

				for _, imp := range file.Imports {
					value, err := strconv.Unquote(imp.Path.Value)
					if err != nil {
						return err
					}

					if !importMatchesPrefix(value, eventsImportPath) {
						continue
					}

					if !eventsImportAllowedFor(path, isTestFile) {
						t.Errorf("%s must not import %q (file %s)", path, value, filePath)
					}
				}
			}

			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", root, err)
		}
	}
}

func TestStatecodecImportedOnlyFromCmdService(t *testing.T) {
	t.Parallel()

	statecodecImportPath := modulePrefix + "strategy/vwap/statecodec"

	dirs := []string{
		filepath.Join("..", "market"),
		filepath.Join("..", "strategy"),
		filepath.Join("..", "strategy", "vwap"),
		filepath.Join("..", "ledger"),
		filepath.Join("..", "ledger", "storecontract"),
		filepath.Join("..", "postgres"),
		filepath.Join("..", "postgres", "postgrestest"),
		filepath.Join("..", "candles"),
		filepath.Join("..", "registration"),
		filepath.Join("..", "recommendationresult"),
		filepath.Join("..", "app"),
		filepath.Join("..", "account"),
		filepath.Join("..", "events"),
		filepath.Join("..", "broker"),
		filepath.Join("..", "messaging"),
	}
	for _, dir := range dirs {
		assertNoneImportedInProduction(t, dir, statecodecImportPath)
	}

	cmdServiceDir := filepath.Join("..", "..", "cmd", "service")

	assertImported := packageImports(t, cmdServiceDir)
	if !assertImported[statecodecImportPath] {
		t.Errorf("expected %s to import %q", cmdServiceDir, statecodecImportPath)
	}
}
