package archtest_test

type category string

const (
	categoryPlatform  category = "platform"
	categoryTransport category = "transport"
	categoryModule    category = "module"
	categorySatellite category = "satellite"
	categoryRuntime   category = "runtime"
	categoryTooling   category = "tooling"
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
	Contract             bool
	StdlibOnly           bool
	JSON                 jsonPolicy
	InjectedClock        bool
	InjectedClockInTests bool
	NoTestFiles          bool
	Facade               bool
	TestSupport          bool
	APIBudget            int
	Forbid               []string
	Allow                []string
	TestAllow            []string
}

type importRestriction struct {
	Name              string
	Target            string
	Importers         []string
	ProductionOnly    bool
	RequiredImporters []string
}

const (
	moduleIdentity   = "identity"
	moduleMarket     = "market"
	moduleProcessing = "processing"
	moduleResult     = "recommendationresult"
)

var moduleDependencies = map[string][]string{
	moduleIdentity:   {},
	moduleMarket:     {},
	moduleProcessing: {moduleIdentity, moduleMarket},
	moduleResult:     {moduleIdentity},
}

var repositoryManifest = []*packageSpec{
	{Path: "internal/platform/clock", Category: categoryPlatform},
	{Path: "internal/platform/ids", Category: categoryPlatform},
	{Path: "internal/platform/retry", Category: categoryPlatform},
	{Path: "internal/platform/health", Category: categoryPlatform},
	{Path: "internal/platform/fixtures", Category: categoryPlatform},

	{Path: "internal/platform/broker", Category: categoryPlatform},
	{Path: "internal/platform/events", Category: categoryPlatform, InjectedClock: true},
	{Path: "internal/platform/events/eventstest", Category: categoryPlatform, TestSupport: true},
	{Path: "internal/platform/httpserver", Category: categoryPlatform},

	{Path: "internal/transport/messaging", Category: categoryTransport},
	{Path: "internal/transport/events/recommendationevents", Category: categoryTransport},

	{
		Path: "internal/identity", Category: categoryModule, Module: moduleIdentity, Contract: true,
		Facade: true, APIBudget: 14,
	},
	{Path: "internal/identity/internal/account", Category: categoryModule, Module: moduleIdentity},
	{
		Path: "internal/identity/accounttest", Category: categoryModule, Module: moduleIdentity,
		Contract: true, TestSupport: true,
	},
	{
		Path: "internal/identity/internal/registration", Category: categoryModule, Module: moduleIdentity,
		JSON: jsonForbiddenInProduction, InjectedClock: true, InjectedClockInTests: true,
	},
	{
		Path: "internal/identity/internal/heartbeat", Category: categoryModule, Module: moduleIdentity,
		InjectedClock: true,
	},
	{Path: "internal/identity/internal/heartbeatevents", Category: categoryModule, Module: moduleIdentity},
	{Path: "internal/identity/internal/registrationevents", Category: categoryModule, Module: moduleIdentity},
	{Path: "internal/identity/internal/messaging", Category: categoryModule, Module: moduleIdentity},

	{
		Path: "internal/market", Category: categoryModule, Module: moduleMarket, Contract: true,
		Facade: true, APIBudget: 18,
	},
	{
		Path: "internal/market/internal/market", Category: categoryModule, Module: moduleMarket,
		StdlibOnly: true, JSON: jsonForbiddenInProduction,
	},
	{Path: "internal/market/internal/candles", Category: categoryModule, Module: moduleMarket, JSON: jsonForbiddenEverywhere},
	{Path: "internal/market/internal/candleevents", Category: categoryModule, Module: moduleMarket},
	{Path: "internal/market/internal/messaging", Category: categoryModule, Module: moduleMarket},
	{
		Path: "internal/market/markettest", Category: categoryModule, Module: moduleMarket,
		Contract: true, TestSupport: true,
	},

	{
		Path: "internal/modules/processing/strategy", Category: categoryModule, Module: moduleProcessing, Contract: true,
		JSON:   jsonForbiddenInProduction,
		Forbid: []string{"internal/modules/processing/ledger", "internal/modules/processing/postgres", "internal/modules/processing/startup"},
	},
	{
		Path: "internal/modules/processing/strategy/vwap", Category: categoryModule, Module: moduleProcessing,
		JSON:   jsonForbiddenInProduction,
		Forbid: []string{"internal/modules/processing/ledger", "internal/modules/processing/postgres", "internal/modules/processing/startup"},
	},
	{Path: "internal/modules/processing/strategy/vwap/statecodec", Category: categoryModule, Module: moduleProcessing},
	{
		Path: "internal/modules/processing/ledger", Category: categoryModule, Module: moduleProcessing,
		JSON: jsonForbiddenInProduction,
	},
	{
		Path: "internal/modules/processing/ledger/storecontract", Category: categoryModule, Module: moduleProcessing,
		TestSupport: true,
	},
	{Path: "internal/modules/processing/postgres", Category: categoryModule, Module: moduleProcessing, Forbid: []string{"internal/modules/processing/strategy"}},
	{
		Path: "internal/modules/processing/postgres/postgrestest", Category: categoryModule, Module: moduleProcessing,
		TestSupport: true,
	},
	{Path: "internal/modules/processing/startup", Category: categoryModule, Module: moduleProcessing},

	{
		Path: "internal/recommendationresult", Category: categorySatellite, Module: moduleResult, Contract: true,
		JSON: jsonForbiddenEverywhere, InjectedClock: true,
	},

	{Path: "internal/app", Category: categoryRuntime, Allow: []string{"internal/identity"}},
	{Path: "internal/config", Category: categoryRuntime},
	{Path: "internal/lifecycle", Category: categoryRuntime},
	{Path: "cmd/service", Category: categoryRuntime, NoTestFiles: true, Allow: []string{"internal"}},

	{Path: "internal/archtest", Category: categoryTooling},
}

var repositoryRestrictions = []importRestriction{
	{
		Name:              "recommendation payloads are imported only by the transport adapters",
		Target:            "internal/transport/events",
		Importers:         []string{"internal/transport/events", "internal/transport/messaging"},
		RequiredImporters: []string{"internal/transport/messaging"},
	},
	{
		Name:              "candle payloads are imported only by the market messaging adapter",
		Target:            "internal/market/internal/candleevents",
		Importers:         []string{"internal/market/internal/candleevents", "internal/market/internal/messaging"},
		ProductionOnly:    true,
		RequiredImporters: []string{"internal/market/internal/messaging"},
	},
	{
		Name:              "registration payloads are imported only by the identity messaging adapter",
		Target:            "internal/identity/internal/registrationevents",
		Importers:         []string{"internal/identity/internal/registrationevents", "internal/identity/internal/messaging"},
		ProductionOnly:    true,
		RequiredImporters: []string{"internal/identity/internal/messaging"},
	},
	{
		Name:              "heartbeat payloads are imported only by the heartbeat sender",
		Target:            "internal/identity/internal/heartbeatevents",
		Importers:         []string{"internal/identity/internal/heartbeatevents", "internal/identity/internal/heartbeat"},
		ProductionOnly:    true,
		RequiredImporters: []string{"internal/identity/internal/heartbeat"},
	},
	{
		Name:              "market messaging is imported only by the market facade",
		Target:            "internal/market/internal/messaging",
		Importers:         []string{"internal/market/internal/messaging", "internal/market"},
		RequiredImporters: []string{"internal/market"},
	},
	{
		Name:              "identity messaging is imported only by the identity facade",
		Target:            "internal/identity/internal/messaging",
		Importers:         []string{"internal/identity/internal/messaging", "internal/identity"},
		RequiredImporters: []string{"internal/identity"},
	},
	{
		Name:              "messaging is imported only by the composition root",
		Target:            "internal/transport/messaging",
		Importers:         []string{"internal/transport/messaging", "cmd/service"},
		RequiredImporters: []string{"cmd/service"},
	},
	{
		Name:              "statecodec is imported in production code only by the composition root",
		Target:            "internal/modules/processing/strategy/vwap/statecodec",
		Importers:         []string{"internal/modules/processing/strategy/vwap/statecodec", "cmd/service"},
		ProductionOnly:    true,
		RequiredImporters: []string{"cmd/service"},
	},
	{
		Name:      "pgx is imported only by the postgres adapter",
		Target:    "github.com/jackc/pgx/v5",
		Importers: []string{"internal/modules/processing/postgres"},
	},
	{
		Name:      "golang-migrate is imported only by the postgres adapter",
		Target:    "github.com/golang-migrate/migrate/v4",
		Importers: []string{"internal/modules/processing/postgres"},
	},
	{
		Name:      "kafka-go is imported only by the broker adapter and the composition root",
		Target:    "github.com/segmentio/kafka-go",
		Importers: []string{"internal/platform/broker", "cmd/service"},
	},
}
