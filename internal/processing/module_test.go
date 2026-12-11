package processing_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/accounttest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market/markettest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker/brokertest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing"
)

const (
	recommendationTopic = "strategy.recommendation.created"
	resultTopic         = "strategy.recommendation.result"
	expectedSuffix      = "recommendation-results"
	expectedCommitEvery = 2 * time.Second
	runTimeout          = 5 * time.Second
	unreachablePort     = 1
)

type fatalCall struct {
	message string
	err     error
}

type fatalRecorder struct {
	mu    sync.Mutex
	calls []fatalCall
}

func (r *fatalRecorder) record(message string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls = append(r.calls, fatalCall{message: message, err: err})
}

func (r *fatalRecorder) snapshot() []fatalCall {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]fatalCall(nil), r.calls...)
}

func validConfig() processing.Config {
	return processing.Config{
		Postgres: processing.PostgresSettings{
			Host: "127.0.0.1", Port: unreachablePort, Database: "db", User: "user", Password: "secret", SSLMode: "disable",
		},
		VWAP: processing.VWAPSettings{
			Window: 5, MinCandles: 2, EntryDeviation: 0.05, ExitDeviation: 0.01, EntryLots: 1, AllowShort: true,
		},
		RecommendationTopic: recommendationTopic,
		ResultTopic:         resultTopic,
		MaxCandleAge:        time.Minute,
	}
}

func validDeps(opener *brokertest.Opener) processing.Deps {
	return processing.Deps{
		Opener:    opener,
		Publisher: &eventstest.Producer{},
		Sequence:  markettest.NewStats(),
		Clock:     clock.System(),
	}
}

func newLogger(logs *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(logs, nil))
}

func newModuleWithLogger(
	t *testing.T, cfg processing.Config, deps processing.Deps, fatal *fatalRecorder, logs *bytes.Buffer,
) *processing.Module {
	t.Helper()

	module := processing.New(context.Background(), cfg, newLogger(logs), fatal.record)
	if module == nil {
		t.Fatal("expected a module")
	}

	if !module.Assemble(accounttest.Identity(), deps) {
		t.Fatal("expected assemble to succeed")
	}

	t.Cleanup(module.Close)

	return module
}

func newModule(t *testing.T, cfg processing.Config, deps processing.Deps) *processing.Module {
	t.Helper()

	return newModuleWithLogger(t, cfg, deps, &fatalRecorder{}, &bytes.Buffer{})
}

func runResultsAsync(ctx context.Context, module *processing.Module) <-chan struct{} {
	done := make(chan struct{})

	go func() {
		defer close(done)

		module.RunResults(ctx)
	}()

	return done
}

func awaitDone(t *testing.T, done <-chan struct{}) {
	t.Helper()

	select {
	case <-done:
	case <-time.After(runTimeout):
		t.Fatal("module run did not return in time")
	}
}

func TestAssembleReportsFatalAndFailsForInvalidVWAPParams(t *testing.T) {
	t.Parallel()

	cfg := validConfig()
	cfg.VWAP.Window = 0

	fatal := &fatalRecorder{}

	module := processing.New(context.Background(), cfg, newLogger(&bytes.Buffer{}), fatal.record)
	if module == nil {
		t.Fatal("expected a module after New, regardless of the strategy params")
	}

	t.Cleanup(module.Close)

	if module.Assemble(accounttest.Identity(), validDeps(&brokertest.Opener{})) {
		t.Fatal("expected assemble to fail when the strategy params are invalid")
	}

	calls := fatal.snapshot()
	if len(calls) != 1 || calls[0].message != "vwap strategy params invalid" || calls[0].err == nil {
		t.Fatalf("expected one fatal call about the strategy params, got %v", calls)
	}
}

func TestAssembleReportsFatalAndFailsForMissingPublisher(t *testing.T) {
	t.Parallel()

	fatal := &fatalRecorder{}
	deps := validDeps(&brokertest.Opener{})
	deps.Publisher = nil

	module := processing.New(context.Background(), validConfig(), newLogger(&bytes.Buffer{}), fatal.record)
	if module == nil {
		t.Fatal("expected a module after New, regardless of the publisher")
	}

	t.Cleanup(module.Close)

	if module.Assemble(accounttest.Identity(), deps) {
		t.Fatal("expected assemble to fail without a publisher")
	}

	calls := fatal.snapshot()
	if len(calls) != 1 || calls[0].message != "recommendation publisher setup failed" {
		t.Fatalf("expected one fatal call about the publisher, got %v", calls)
	}
}

func TestNewDoesNotValidateVWAPOrPublisher(t *testing.T) {
	t.Parallel()

	cfg := validConfig()
	cfg.VWAP.Window = 0

	fatal := &fatalRecorder{}

	module := processing.New(context.Background(), cfg, newLogger(&bytes.Buffer{}), fatal.record)
	if module == nil {
		t.Fatal("expected a module")
	}

	t.Cleanup(module.Close)

	if calls := fatal.snapshot(); len(calls) != 0 {
		t.Fatalf("New must not validate the strategy or the publisher, got fatal calls %v", calls)
	}
}

func TestNewOpensPostgresWithoutBrokerDependencies(t *testing.T) {
	t.Parallel()

	fatal := &fatalRecorder{}

	module := processing.New(context.Background(), validConfig(), newLogger(&bytes.Buffer{}), fatal.record)
	if module == nil {
		t.Fatal("expected New to open postgres using only a config, logger and fatal func")
	}

	t.Cleanup(module.Close)

	if calls := fatal.snapshot(); len(calls) != 0 {
		t.Fatalf("expected no fatal calls from New with a valid postgres config, got %v", calls)
	}
}

func TestAssembleLogsTheConfiguredVWAPParameters(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	newModuleWithLogger(t, validConfig(), validDeps(&brokertest.Opener{}), &fatalRecorder{}, &logs)

	if !strings.Contains(logs.String(), "vwap strategy configured") {
		t.Fatalf("expected the vwap configuration log line, got %s", logs.String())
	}
}

func TestHealthCheckersExposeOnlyPostgres(t *testing.T) {
	t.Parallel()

	module := newModule(t, validConfig(), validDeps(&brokertest.Opener{}))

	checkers := module.HealthCheckers()
	if len(checkers) != 1 || checkers[0].Name() != "postgres" {
		t.Fatalf("expected a single postgres checker, got %v", checkers)
	}
}

func TestCandleHandlerAndCounterAreReadyBeforeAnyCandle(t *testing.T) {
	t.Parallel()

	module := newModule(t, validConfig(), validDeps(&brokertest.Opener{}))

	if module.CandleHandler() == nil {
		t.Fatal("expected a candle handler")
	}

	if published := module.PublishedRecommendations(); published != 0 {
		t.Fatalf("expected no published recommendations yet, got %d", published)
	}
}

func TestPrepareStopsQuietlyWhenTheContextIsCancelled(t *testing.T) {
	t.Parallel()

	fatal := &fatalRecorder{}
	module := newModuleWithLogger(t, validConfig(), validDeps(&brokertest.Opener{}), fatal, &bytes.Buffer{})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if module.Prepare(ctx) {
		t.Fatal("a cancelled context must stop the preparation")
	}

	if calls := fatal.snapshot(); len(calls) != 0 {
		t.Fatalf("a cancelled preparation is a clean shutdown, got fatal calls %v", calls)
	}
}

func TestRunResultsOpensTheResultConsumerWithTopicGroupSuffixLastOffsetAndCommitInterval(t *testing.T) {
	t.Parallel()

	opener := &brokertest.Opener{Consumer: &brokertest.Consumer{BlockWhenEmpty: true}}
	module := newModule(t, validConfig(), validDeps(opener))

	ctx, cancel := context.WithCancel(context.Background())
	done := runResultsAsync(ctx, module)

	cancel()
	awaitDone(t, done)

	specs := opener.Specs()
	if len(specs) != 1 {
		t.Fatalf("expected one consumer to be opened, got %d", len(specs))
	}

	spec := specs[0]

	if spec.Topic != resultTopic || spec.GroupSuffix != expectedSuffix {
		t.Errorf("topic/suffix = %q/%q, want %q/%q", spec.Topic, spec.GroupSuffix, resultTopic, expectedSuffix)
	}

	if spec.StartOffset != broker.LastOffset {
		t.Errorf("start offset = %v, want last offset", spec.StartOffset)
	}

	if spec.CommitInterval != expectedCommitEvery {
		t.Errorf("commit interval = %v, want %v", spec.CommitInterval, expectedCommitEvery)
	}
}

func TestRunResultsReturnsQuietlyWhenTheBrokerClientIsClosed(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	fatal := &fatalRecorder{}
	module := newModuleWithLogger(t, validConfig(), validDeps(&brokertest.Opener{Err: broker.ErrClosed}), fatal, &logs)

	awaitDone(t, runResultsAsync(context.Background(), module))

	if calls := fatal.snapshot(); len(calls) != 0 || strings.Contains(logs.String(), `"level":"ERROR"`) {
		t.Fatalf("a closed broker client is a clean shutdown, got fatal %v and logs %s", calls, logs.String())
	}
}

func TestRunResultsLogsAnErrorInsteadOfFatalWhenTheReaderSetupFails(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	fatal := &fatalRecorder{}
	module := newModuleWithLogger(t, validConfig(), validDeps(&brokertest.Opener{Err: errors.New("topic missing")}), fatal, &logs)

	awaitDone(t, runResultsAsync(context.Background(), module))

	if calls := fatal.snapshot(); len(calls) != 0 {
		t.Fatalf("a result reader failure must not be fatal, got %v", calls)
	}

	if !strings.Contains(logs.String(), `"level":"ERROR"`) ||
		!strings.Contains(logs.String(), "recommendation result reader setup failed") {
		t.Fatalf("expected an ERROR log about the reader setup, got %s", logs.String())
	}
}

func TestRunResultsStaysSilentWhenTheReaderSetupFailsDuringShutdown(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	module := newModuleWithLogger(t, validConfig(), validDeps(&brokertest.Opener{Err: context.Canceled}), &fatalRecorder{}, &logs)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	awaitDone(t, runResultsAsync(ctx, module))

	if strings.Contains(logs.String(), "recommendation result reader setup failed") {
		t.Fatalf("a setup failure during shutdown must not be logged, got %s", logs.String())
	}
}

func TestRunResultsLogsAnErrorWhenNoConsumerIsReturned(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	fatal := &fatalRecorder{}
	module := newModuleWithLogger(t, validConfig(), validDeps(&brokertest.Opener{}), fatal, &logs)

	awaitDone(t, runResultsAsync(context.Background(), module))

	if calls := fatal.snapshot(); len(calls) != 0 {
		t.Fatalf("a result source failure must not be fatal, got %v", calls)
	}

	if !strings.Contains(logs.String(), "recommendation result source setup failed") {
		t.Fatalf("expected an ERROR log about the source setup, got %s", logs.String())
	}
}
