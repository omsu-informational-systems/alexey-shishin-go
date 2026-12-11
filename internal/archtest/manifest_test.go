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
	moduleHeartbeat  = "heartbeat"
	moduleResult     = "recommendationresult"
)

var moduleDependencies = map[string][]string{
	moduleIdentity:   {},
	moduleMarket:     {},
	moduleProcessing: {moduleIdentity, moduleMarket},
	moduleHeartbeat:  {moduleIdentity},
	moduleResult:     {moduleIdentity},
}

var repositoryManifest = []*packageSpec{
	{Path: "internal/platform/clock", Category: categoryPlatform},
	{Path: "internal/platform/ids", Category: categoryPlatform},
	{Path: "internal/platform/retry", Category: categoryPlatform},
	{Path: "internal/platform/health", Category: categoryPlatform, TestAllow: []string{"internal/transport/broker"}},
	{Path: "internal/platform/fixtures", Category: categoryPlatform},

	{Path: "internal/transport/broker", Category: categoryTransport},
	{Path: "internal/transport/messaging", Category: categoryTransport},
	{Path: "internal/transport/events", Category: categoryTransport, InjectedClock: true},
	{Path: "internal/transport/events/candleevents", Category: categoryTransport},
	{Path: "internal/transport/events/eventstest", Category: categoryTransport},
	{Path: "internal/transport/events/heartbeatevents", Category: categoryTransport},
	{Path: "internal/transport/events/recommendationevents", Category: categoryTransport},
	{Path: "internal/transport/events/registrationevents", Category: categoryTransport},
	{Path: "internal/transport/httpserver", Category: categoryTransport},

	{Path: "internal/modules/identity/account", Category: categoryModule, Module: moduleIdentity, Contract: true},
	{Path: "internal/modules/identity/account/accounttest", Category: categoryModule, Module: moduleIdentity, Contract: true},
	{
		Path: "internal/modules/identity/registration", Category: categoryModule, Module: moduleIdentity,
		JSON: jsonForbiddenInProduction, InjectedClock: true, InjectedClockInTests: true,
	},

	{
		Path: "internal/modules/market/market", Category: categoryModule, Module: moduleMarket, Contract: true,
		StdlibOnly: true, JSON: jsonForbiddenInProduction,
	},
	{Path: "internal/modules/market/market/markettest", Category: categoryModule, Module: moduleMarket, Contract: true},
	{Path: "internal/modules/market/candles", Category: categoryModule, Module: moduleMarket, JSON: jsonForbiddenEverywhere},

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
		JSON: jsonForbiddenInProduction, TestAllow: []string{"internal/modules/market/candles"},
	},
	{Path: "internal/modules/processing/ledger/storecontract", Category: categoryModule, Module: moduleProcessing},
	{Path: "internal/modules/processing/postgres", Category: categoryModule, Module: moduleProcessing, Forbid: []string{"internal/modules/processing/strategy"}},
	{Path: "internal/modules/processing/postgres/postgrestest", Category: categoryModule, Module: moduleProcessing},
	{Path: "internal/modules/processing/startup", Category: categoryModule, Module: moduleProcessing},

	{
		Path: "internal/heartbeat", Category: categorySatellite, Module: moduleHeartbeat, Contract: true,
		InjectedClock: true, Allow: []string{"internal/transport/events"},
	},
	{
		Path: "internal/recommendationresult", Category: categorySatellite, Module: moduleResult, Contract: true,
		JSON: jsonForbiddenEverywhere, InjectedClock: true,
	},

	{Path: "internal/app", Category: categoryRuntime, Allow: []string{"internal/modules/identity/registration"}},
	{Path: "internal/config", Category: categoryRuntime},
	{Path: "internal/lifecycle", Category: categoryRuntime},
	{Path: "cmd/service", Category: categoryRuntime, NoTestFiles: true, Allow: []string{"internal"}},

	{Path: "internal/archtest", Category: categoryTooling},
}

var repositoryRestrictions = []importRestriction{
	{
		Name:   "events payloads are imported only by transport adapters, heartbeat and the composition root",
		Target: "internal/transport/events",
		Importers: []string{
			"internal/transport/events", "internal/transport/messaging", "internal/transport/broker", "internal/heartbeat", "cmd/service",
		},
		RequiredImporters: []string{"internal/transport/messaging", "internal/transport/broker", "internal/heartbeat", "cmd/service"},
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
		Importers: []string{"internal/transport/broker", "cmd/service"},
	},
}
