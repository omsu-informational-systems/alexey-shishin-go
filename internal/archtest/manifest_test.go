package archtest_test

type category string

const (
	categoryPlatform          category = "platform"
	categoryModuleFacade      category = "module-facade"
	categoryModuleInternal    category = "module-internal"
	categoryModuleTestSupport category = "module-testsupport"
	categoryRuntime           category = "runtime"
	categoryTooling           category = "tooling"
)

type jsonPolicy int

const (
	jsonAllowed jsonPolicy = iota
	jsonForbiddenInProduction
	jsonForbiddenEverywhere
)

type packageSpec struct {
	Path                 string
	Category             category
	Module               string
	StdlibOnly           bool
	JSON                 jsonPolicy
	InjectedClock        bool
	InjectedClockInTests bool
	NoTestFiles          bool
	TestSupport          bool
	APIBudget            int
	Forbid               []string
	Allow                []string
	TestAllow            []string
}

func (s *packageSpec) isFacade() bool {
	return s.Category == categoryModuleFacade
}

func (s *packageSpec) isTestSupport() bool {
	return s.TestSupport || s.Category == categoryModuleTestSupport
}

func (s *packageSpec) isModuleUnit() bool {
	switch s.Category {
	case categoryModuleFacade, categoryModuleInternal, categoryModuleTestSupport:
		return true
	case categoryPlatform, categoryRuntime, categoryTooling:
		return false
	}

	return false
}

type importRestriction struct {
	Name              string
	Target            string
	Importers         []string
	ProductionOnly    bool
	ModuleFileOnly    bool
	RequiredImporters []string
}

const (
	moduleIdentity   = "identity"
	moduleMarket     = "market"
	moduleProcessing = "processing"
)

var moduleDependencies = map[string][]string{
	moduleIdentity:   {},
	moduleMarket:     {},
	moduleProcessing: {moduleIdentity, moduleMarket},
}

const (
	platformEvents     = "internal/platform/events"
	platformBroker     = "internal/platform/broker"
	platformHTTPServer = "internal/platform/httpserver"
	processingRoot     = "internal/processing"
	processingInternal = processingRoot + "/internal"
	postgresPackage    = processingInternal + "/postgres"
	messagingPackage   = "/messaging"
)

var (
	domainAdapterImports = []string{platformEvents, platformBroker, platformHTTPServer}
	strategyForbidden    = []string{
		processingInternal + "/ledger", postgresPackage, processingInternal + "/startup",
		platformEvents, platformBroker, platformHTTPServer,
	}
)

var repositoryManifest = []*packageSpec{
	{Path: "internal/platform/clock", Category: categoryPlatform},
	{Path: "internal/platform/ids", Category: categoryPlatform},
	{Path: "internal/platform/retry", Category: categoryPlatform},
	{Path: "internal/platform/health", Category: categoryPlatform},
	{Path: "internal/platform/fixtures", Category: categoryPlatform},
	{Path: platformBroker, Category: categoryPlatform},
	{Path: platformBroker + "/brokertest", Category: categoryPlatform, TestSupport: true},
	{Path: platformEvents, Category: categoryPlatform, InjectedClock: true},
	{Path: platformEvents + "/eventstest", Category: categoryPlatform, TestSupport: true},
	{Path: platformHTTPServer, Category: categoryPlatform},

	{Path: "internal/identity", Category: categoryModuleFacade, Module: moduleIdentity, APIBudget: 14},
	{Path: "internal/identity/accounttest", Category: categoryModuleTestSupport, Module: moduleIdentity},
	{
		Path: "internal/identity/internal/account", Category: categoryModuleInternal, Module: moduleIdentity,
		Forbid: domainAdapterImports,
	},
	{
		Path: "internal/identity/internal/registration", Category: categoryModuleInternal, Module: moduleIdentity,
		JSON: jsonForbiddenInProduction, InjectedClock: true, InjectedClockInTests: true,
		Forbid: domainAdapterImports,
	},
	{
		Path: "internal/identity/internal/heartbeat", Category: categoryModuleInternal, Module: moduleIdentity,
		InjectedClock: true,
	},
	{Path: "internal/identity/internal/heartbeatevents", Category: categoryModuleInternal, Module: moduleIdentity},
	{Path: "internal/identity/internal/registrationevents", Category: categoryModuleInternal, Module: moduleIdentity},
	{Path: "internal/identity/internal/messaging", Category: categoryModuleInternal, Module: moduleIdentity},

	{Path: "internal/market", Category: categoryModuleFacade, Module: moduleMarket, APIBudget: 18},
	{Path: "internal/market/markettest", Category: categoryModuleTestSupport, Module: moduleMarket},
	{
		Path: "internal/market/internal/market", Category: categoryModuleInternal, Module: moduleMarket,
		StdlibOnly: true, JSON: jsonForbiddenInProduction,
	},
	{
		Path: "internal/market/internal/candles", Category: categoryModuleInternal, Module: moduleMarket,
		JSON: jsonForbiddenEverywhere, Forbid: domainAdapterImports,
	},
	{Path: "internal/market/internal/candleevents", Category: categoryModuleInternal, Module: moduleMarket},
	{Path: "internal/market/internal/messaging", Category: categoryModuleInternal, Module: moduleMarket},

	{Path: processingRoot, Category: categoryModuleFacade, Module: moduleProcessing, APIBudget: 4},
	{
		Path: processingInternal + "/strategy", Category: categoryModuleInternal, Module: moduleProcessing,
		JSON: jsonForbiddenInProduction, Forbid: strategyForbidden,
	},
	{
		Path: processingInternal + "/strategy/vwap", Category: categoryModuleInternal, Module: moduleProcessing,
		JSON: jsonForbiddenInProduction, Forbid: strategyForbidden,
	},
	{
		Path: processingInternal + "/strategy/vwap/statecodec", Category: categoryModuleInternal,
		Module: moduleProcessing,
	},
	{
		Path: processingInternal + "/ledger", Category: categoryModuleInternal, Module: moduleProcessing,
		JSON: jsonForbiddenInProduction, Forbid: domainAdapterImports,
	},
	{
		Path: processingInternal + "/ledger/storecontract", Category: categoryModuleTestSupport,
		Module: moduleProcessing,
	},
	{
		Path: postgresPackage, Category: categoryModuleInternal, Module: moduleProcessing,
		Forbid: []string{processingInternal + "/strategy", platformEvents, platformBroker, platformHTTPServer},
	},
	{Path: postgresPackage + "/postgrestest", Category: categoryModuleTestSupport, Module: moduleProcessing},
	{
		Path: processingInternal + "/startup", Category: categoryModuleInternal, Module: moduleProcessing,
		Forbid: domainAdapterImports,
	},
	{
		Path: processingInternal + "/recommendationresult", Category: categoryModuleInternal,
		Module: moduleProcessing, JSON: jsonForbiddenEverywhere, InjectedClock: true, Forbid: domainAdapterImports,
	},
	{Path: processingInternal + "/recommendationevents", Category: categoryModuleInternal, Module: moduleProcessing},
	{Path: processingInternal + messagingPackage, Category: categoryModuleInternal, Module: moduleProcessing},

	{Path: "internal/app", Category: categoryRuntime, Allow: []string{"internal/identity"}},
	{Path: "internal/config", Category: categoryRuntime},
	{Path: "internal/lifecycle", Category: categoryRuntime},
	{
		Path: "cmd/service", Category: categoryRuntime, NoTestFiles: true, InjectedClock: true,
		Allow: []string{
			"internal/identity", "internal/market", processingRoot,
			"internal/app", "internal/config", "internal/lifecycle",
		},
	},

	{Path: "internal/archtest", Category: categoryTooling},
}

var repositoryRestrictions = []importRestriction{
	{
		Name:              "recommendation payloads are imported only by the processing messaging adapter",
		Target:            processingInternal + "/recommendationevents",
		Importers:         []string{processingInternal + messagingPackage},
		RequiredImporters: []string{processingInternal + messagingPackage},
	},
	{
		Name:              "candle payloads are imported only by the market messaging adapter",
		Target:            "internal/market/internal/candleevents",
		Importers:         []string{"internal/market/internal/messaging"},
		ProductionOnly:    true,
		RequiredImporters: []string{"internal/market/internal/messaging"},
	},
	{
		Name:              "registration payloads are imported only by the identity messaging adapter",
		Target:            "internal/identity/internal/registrationevents",
		Importers:         []string{"internal/identity/internal/messaging"},
		ProductionOnly:    true,
		RequiredImporters: []string{"internal/identity/internal/messaging"},
	},
	{
		Name:              "heartbeat payloads are imported only by the heartbeat sender",
		Target:            "internal/identity/internal/heartbeatevents",
		Importers:         []string{"internal/identity/internal/heartbeat"},
		ProductionOnly:    true,
		RequiredImporters: []string{"internal/identity/internal/heartbeat"},
	},
	{
		Name:              "market messaging is imported only by market module.go",
		Target:            "internal/market/internal/messaging",
		Importers:         []string{"internal/market"},
		ModuleFileOnly:    true,
		RequiredImporters: []string{"internal/market"},
	},
	{
		Name:              "identity messaging is imported only by identity module.go",
		Target:            "internal/identity/internal/messaging",
		Importers:         []string{"internal/identity"},
		ModuleFileOnly:    true,
		RequiredImporters: []string{"internal/identity"},
	},
	{
		Name:              "processing messaging is imported only by processing module.go",
		Target:            processingInternal + messagingPackage,
		Importers:         []string{processingRoot},
		ModuleFileOnly:    true,
		RequiredImporters: []string{processingRoot},
	},
	{
		Name:              "statecodec is imported in production code only by processing module.go",
		Target:            processingInternal + "/strategy/vwap/statecodec",
		Importers:         []string{processingRoot},
		ProductionOnly:    true,
		ModuleFileOnly:    true,
		RequiredImporters: []string{processingRoot},
	},
	{
		Name:              "pgx is imported only by the postgres adapter",
		Target:            "github.com/jackc/pgx/v5",
		Importers:         []string{postgresPackage, postgresPackage + "/postgrestest"},
		RequiredImporters: []string{postgresPackage},
	},
	{
		Name:              "golang-migrate is imported only by the postgres adapter",
		Target:            "github.com/golang-migrate/migrate/v4",
		Importers:         []string{postgresPackage},
		RequiredImporters: []string{postgresPackage},
	},
	{
		Name:              "kafka-go is imported only by the broker adapter",
		Target:            "github.com/segmentio/kafka-go",
		Importers:         []string{platformBroker},
		RequiredImporters: []string{platformBroker},
	},
}
