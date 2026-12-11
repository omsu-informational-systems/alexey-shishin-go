package ledger_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account/accounttest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/candles"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/postgres/postgrestest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap/statecodec"
)

const (
	integrationSecretKey = "integration-secret-key"
	recommendationTopic  = "strategy.recommendation.created"
	freshAge             = time.Second
	staleAge             = time.Minute
)

var integrationBase = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

var errProduceCrash = errors.New("produce crashed")

type scriptStep struct {
	n     int
	price float64
	stale bool
}

var script = []scriptStep{
	{1, 100, false},
	{2, 100, false},
	{3, 90, false},
	{4, 89, true},
	{5, 88, false},
	{6, 87, false},
	{7, 95, true},
	{8, 120, false},
	{9, 100, false},
	{10, 100, false},
}

type integrationPublisher struct {
	events  []strategy.Recommendation
	failing bool
}

func (p *integrationPublisher) Publish(_ context.Context, _, _ string, recommendation strategy.Recommendation) error {
	if p.failing {
		return errProduceCrash
	}

	p.events = append(p.events, recommendation)

	return nil
}

type recommendationPayload struct {
	RecommendationID  string
	SourceEventID     string
	RunID             string
	SequenceNumber    int64
	Instrument        string
	SecretKey         string
	StrategyID        string
	AccountID         string
	GroupID           string
	Signal            string
	Confidence        float64
	SuggestedQuantity int
	DataQuality       string
	Reason            string
	ProcessingTimeMs  int64
	Metadata          map[string]any
}

func (p *integrationPublisher) payloads(t *testing.T) []recommendationPayload {
	t.Helper()

	var result []recommendationPayload

	for i := range p.events {
		rec := &p.events[i]
		decision := rec.Decision()
		result = append(result, recommendationPayload{
			RecommendationID:  rec.ID(),
			SourceEventID:     rec.SourceEventID(),
			RunID:             rec.RunID(),
			SequenceNumber:    rec.SequenceNumber(),
			Instrument:        rec.Ticker(),
			SecretKey:         integrationSecretKey,
			StrategyID:        rec.StrategyID(),
			AccountID:         rec.AccountID(),
			GroupID:           rec.GroupID(),
			Signal:            string(decision.Signal()),
			Confidence:        decision.Confidence(),
			SuggestedQuantity: decision.SuggestedQuantity(),
			DataQuality:       string(decision.DataQuality()),
			Reason:            decision.Reason(),
			ProcessingTimeMs:  rec.ProcessingTime().Milliseconds(),
			Metadata:          decision.Metadata(),
		})
	}

	return result
}

type decideCounter struct {
	strategy.Strategy
	calls int
}

func (c *decideCounter) Advance(candle market.Candle) strategy.Decision {
	c.calls++

	return c.Strategy.Advance(candle)
}

type observeCounter struct {
	*vwap.Reversion
	calls int
}

func (c *observeCounter) Observe(candle market.Candle) {
	c.calls++
	c.Reversion.Observe(candle)
}

type stack struct {
	guard     *strategy.FreshnessGuard
	handler   *strategy.Handler
	stats     *candles.Stats
	reversion *vwap.Reversion
	decides   *decideCounter
	observes  *observeCounter
	publisher *integrationPublisher
	logs      *bytes.Buffer
	now       time.Time
}

func integrationParams() vwap.Params {
	return vwap.Params{Window: 5, MinCandles: 2, EntryDeviation: 0.05, ExitDeviation: 0.01, EntryLots: 1, AllowShort: true}
}

func integrationCandleClosed(n int, price float64) market.CandleClosed {
	text := strconv.FormatFloat(price, 'f', -1, 64)
	candleTime := integrationBase.Add(time.Duration(n) * time.Minute)

	candle, err := market.NewCandle(market.CandleParams{
		RunID:               "run-1",
		Instrument:          market.Instrument{Ticker: "SBER"},
		SequenceNumber:      int64(n),
		CandleTime:          candleTime,
		ReportedTradingDate: "2026-12-01",
		SessionPhase:        market.SessionPhaseMainSession,
		Open:                text,
		High:                text,
		Low:                 text,
		Close:               text,
		Volume:              10,
	})
	if err != nil {
		panic(err)
	}

	return market.NewCandleClosed(fmt.Sprintf("candle-%d", n), "corr-1", candleTime, candle)
}

func startStack(t *testing.T, database *postgrestest.Database, publisher *integrationPublisher) *stack {
	t.Helper()

	reversion, err := vwap.New(integrationParams())
	if err != nil {
		t.Fatalf("new reversion: %v", err)
	}

	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	s := &stack{
		stats:     candles.NewStats(),
		reversion: reversion,
		decides:   &decideCounter{Strategy: reversion},
		observes:  &observeCounter{Reversion: reversion},
		publisher: publisher,
		logs:      logs,
	}

	seriesSync := ledger.NewSeriesSync(reversion, database.Store, logger)
	s.handler = &strategy.Handler{
		Strategy:  strategy.NewContractGuard(s.decides, logger),
		Publisher: publisher,
		Clock:     strategy.ClockFunc(func() time.Time { return s.now }),
		Identity:  accounttest.IdentityWith(account.IdentitySpec{SecretKey: integrationSecretKey, AccountID: "acc-1", GroupID: "group-1", StrategyID: "strat-1", ServiceName: "vwap-reversion"}),
		Topic:     recommendationTopic,
		Logger:    logger,
		Journal:   ledger.NewJournal(database.Store, reversion, seriesSync),
	}
	s.guard = &strategy.FreshnessGuard{
		Next:    s.handler,
		MaxAge:  20 * time.Second,
		Clock:   strategy.ClockFunc(func() time.Time { return s.now }),
		Logger:  logger,
		OnStale: ledger.NewStaleRecorder(database.Store, s.observes, seriesSync, logger),
	}

	restorer := &ledger.Restorer{Store: database.Store, State: reversion, Sequence: s.stats, Logger: logger}
	if err := restorer.Restore(context.Background()); err != nil {
		t.Fatalf("restore: %v", err)
	}

	return s
}

func (s *stack) feed(step scriptStep) error {
	cc := integrationCandleClosed(step.n, step.price)

	age := freshAge
	if step.stale {
		age = staleAge
	}

	s.now = cc.OccurredAt().Add(age)
	if err := s.stats.HandleCandle(context.Background(), cc); err != nil {
		return err
	}

	return s.guard.HandleCandle(context.Background(), cc)
}

func (s *stack) mustFeed(t *testing.T, step scriptStep) {
	t.Helper()

	if err := s.feed(step); err != nil {
		t.Fatalf("candle %d: %v", step.n, err)
	}
}

type continuousRun struct {
	reversion *vwap.Reversion
	digests   map[int]string
	rules     map[int]string
}

func runContinuously(t *testing.T, steps []scriptStep) continuousRun {
	t.Helper()

	reversion, err := vwap.New(integrationParams())
	if err != nil {
		t.Fatalf("new reversion: %v", err)
	}

	run := continuousRun{reversion: reversion, digests: map[int]string{}, rules: map[int]string{}}
	for _, step := range steps {
		run.apply(t, step)
	}

	return run
}

func (r *continuousRun) apply(t *testing.T, step scriptStep) {
	t.Helper()

	candle := integrationCandleClosed(step.n, step.price).Candle()
	if step.stale {
		r.reversion.Observe(candle)

		return
	}

	decision := r.reversion.Advance(candle)
	r.digests[step.n] = decisionJSON(t, recommendationPayload{
		Signal:            string(decision.Signal()),
		Confidence:        decision.Confidence(),
		SuggestedQuantity: decision.SuggestedQuantity(),
		DataQuality:       string(decision.DataQuality()),
		Reason:            decision.Reason(),
		Metadata:          decision.Metadata(),
	})
	r.rules[step.n], _ = decision.Metadata()["rule"].(string)
}

func decisionJSON(t *testing.T, payload recommendationPayload) string {
	t.Helper()

	raw, err := json.Marshal(map[string]any{
		"signal":     payload.Signal,
		"confidence": payload.Confidence,
		"quantity":   payload.SuggestedQuantity,
		"quality":    payload.DataQuality,
		"reason":     payload.Reason,
		"metadata":   payload.Metadata,
	})
	if err != nil {
		t.Fatalf("marshal decision: %v", err)
	}

	return string(raw)
}

func countRows(t *testing.T, database *postgrestest.Database, query string) int {
	t.Helper()

	var n int
	if err := database.DB.Pool().QueryRow(context.Background(), query).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}

	return n
}

type tableCounts struct {
	candles         int
	recommendations int
	unpublished     int
	states          int
}

func snapshotCounts(t *testing.T, database *postgrestest.Database) tableCounts {
	t.Helper()

	return tableCounts{
		candles:         countRows(t, database, "select count(*) from candles"),
		recommendations: countRows(t, database, "select count(*) from recommendations"),
		unpublished:     countRows(t, database, "select count(*) from recommendations where published_at is null"),
		states:          countRows(t, database, "select count(*) from strategy_state"),
	}
}

func TestRestartRestoresStateSkipsRedeliveryAndContinuesLikeUninterruptedRun(t *testing.T) {
	t.Parallel()

	database := postgrestest.NewWithCodecs(t, ledger.StateCodecRegistry{vwap.StrategyName(): statecodec.New()})

	const cut = 6

	reference := runContinuously(t, script)
	if reference.rules[3] != "ENTRY_BUY" || reference.rules[cut] != "HOLD_POSITION" || reference.rules[8] != "EXIT_REVERSION" {
		t.Fatalf("expected the script to hold a position through the restart cut, got %v", reference.rules)
	}

	before := startStack(t, database, &integrationPublisher{})
	for _, step := range script[:cut] {
		before.mustFeed(t, step)
	}

	if got := len(before.publisher.events); got != 5 {
		t.Fatalf("expected 5 publications before the restart (candle 4 was stale), got %d", got)
	}

	after := startStack(t, database, &integrationPublisher{})

	restored := after.stats.LastProcessedSequenceNumber()
	if restored == nil || *restored != cut {
		t.Fatalf("expected the restored last sequence number %d before any candle, got %v", cut, restored)
	}

	if after.stats.ProcessedCandles() != 0 {
		t.Fatalf("expected the processed counter to start from zero, got %d", after.stats.ProcessedCandles())
	}

	if !strings.Contains(after.logs.String(), `"msg":"strategy state restored"`) || !strings.Contains(after.logs.String(), `"series":1`) {
		t.Fatalf("expected the restore log with one series, got %s", after.logs.String())
	}

	countsBefore := snapshotCounts(t, database)
	after.mustFeed(t, script[cut-1])
	after.mustFeed(t, script[3])

	if got := len(after.publisher.events); got != 0 {
		t.Fatalf("expected a redelivered candle to publish nothing, got %d publications", got)
	}

	if countsAfter := snapshotCounts(t, database); countsAfter != countsBefore {
		t.Fatalf("expected the redelivery to leave the tables untouched, before %+v, after %+v", countsBefore, countsAfter)
	}

	if got := after.handler.PublishedRecommendations(); got != 0 {
		t.Fatalf("expected the published counter to stay at 0 after a redelivery, got %d", got)
	}

	if after.decides.calls != 0 || after.observes.calls != 0 {
		t.Fatalf("expected a redelivered candle to reach neither Decide nor Observe, got %d Decide and %d Observe calls", after.decides.calls, after.observes.calls)
	}

	var want []string

	for _, step := range script[cut:] {
		after.mustFeed(t, step)

		if !step.stale {
			want = append(want, reference.digests[step.n])
		}
	}

	if after.decides.calls != len(want) || after.observes.calls != len(script[cut:])-len(want) {
		t.Fatalf("expected %d Decide and %d Observe calls for the new candles, got %d and %d", len(want), len(script[cut:])-len(want), after.decides.calls, after.observes.calls)
	}

	var got []string
	for _, payload := range after.publisher.payloads(t) {
		got = append(got, decisionJSON(t, payload))
	}

	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("decisions after the restart differ from an uninterrupted run\ngot:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	finalCounts := snapshotCounts(t, database)
	if finalCounts.candles != len(script) || finalCounts.recommendations != 8 || finalCounts.unpublished != 0 || finalCounts.states != 1 {
		t.Fatalf("unexpected final table counts: %+v", finalCounts)
	}
}

func TestRestartAfterCrashBetweenCommitAndProducePublishesExactlyOnce(t *testing.T) {
	t.Parallel()

	database := postgrestest.NewWithCodecs(t, ledger.StateCodecRegistry{vwap.StrategyName(): statecodec.New()})
	steps := script[:5]
	reference := runContinuously(t, steps)

	crashing := &integrationPublisher{}
	before := startStack(t, database, crashing)
	before.mustFeed(t, steps[0])
	before.mustFeed(t, steps[1])

	crashing.failing = true

	if err := before.feed(steps[2]); !errors.Is(err, errProduceCrash) {
		t.Fatalf("expected the produce failure to surface, got %v", err)
	}

	if unpublished := countRows(t, database, "select count(*) from recommendations where published_at is null"); unpublished != 1 {
		t.Fatalf("expected one unpublished recommendation after the crash, got %d", unpublished)
	}

	afterPublisher := &integrationPublisher{}
	after := startStack(t, database, afterPublisher)
	after.mustFeed(t, steps[2])
	after.mustFeed(t, steps[2])

	if got := len(afterPublisher.events); got != 1 {
		t.Fatalf("expected exactly one publication of the pending candle after the restart, got %d", got)
	}

	published := afterPublisher.payloads(t)[0]
	if published.SourceEventID != "candle-3" || published.Signal != string(strategy.SignalBuy) {
		t.Fatalf("expected the stored BUY decision for candle-3, got %+v", published)
	}

	if published.SecretKey != integrationSecretKey {
		t.Fatalf("expected the secret key to be restored from the identity for publication")
	}

	if got := decisionJSON(t, published); got != reference.digests[3] {
		t.Fatalf("expected the republished decision to equal the original one\ngot:  %s\nwant: %s", got, reference.digests[3])
	}

	var storedEventID string
	if err := database.DB.Pool().QueryRow(context.Background(), "select event_id from recommendations where source_event_id = 'candle-3'").Scan(&storedEventID); err != nil {
		t.Fatalf("load stored event id: %v", err)
	}

	if afterPublisher.events[0].EventID() != storedEventID {
		t.Fatalf("expected the republished eventId %q to match the stored one %q", afterPublisher.events[0].EventID(), storedEventID)
	}

	if unpublished := countRows(t, database, "select count(*) from recommendations where published_at is null"); unpublished != 0 {
		t.Fatalf("expected the recommendation to be marked published after the restart, got %d unpublished", unpublished)
	}

	after.mustFeed(t, steps[3])
	after.mustFeed(t, steps[4])

	published = afterPublisher.payloads(t)[1]
	if got := decisionJSON(t, published); got != reference.digests[5] {
		t.Fatalf("expected the position of the pending decision to survive the restart\ngot:  %s\nwant: %s", got, reference.digests[5])
	}
}

func TestPersistedRowsKeepSecretKeyOutAndLinkRecommendationsToCandles(t *testing.T) {
	t.Parallel()

	database := postgrestest.NewWithCodecs(t, ledger.StateCodecRegistry{vwap.StrategyName(): statecodec.New()})

	run := startStack(t, database, &integrationPublisher{})
	for _, step := range script[:6] {
		run.mustFeed(t, step)
	}

	if leaks := countRows(t, database, fmt.Sprintf("select count(*) from recommendations where envelope::text like '%%%s%%'", integrationSecretKey)); leaks != 0 {
		t.Fatalf("expected the secret key to be absent from stored envelopes, found it in %d rows", leaks)
	}

	if nonEmpty := countRows(t, database, "select count(*) from recommendations where coalesce(envelope -> 'payload' ->> 'secretKey', '') <> ''"); nonEmpty != 0 {
		t.Fatalf("expected an empty secretKey in every stored envelope, got %d non-empty", nonEmpty)
	}

	if strings.Contains(run.logs.String(), integrationSecretKey) {
		t.Fatalf("expected the secret key to stay out of the log")
	}

	if orphans := countRows(t, database, "select count(*) from recommendations r left join candles c using (source_event_id) where c.source_event_id is null"); orphans != 0 {
		t.Fatalf("expected no recommendation without a candle, got %d", orphans)
	}

	if duplicates := countRows(t, database, "select count(*) from (select source_event_id from recommendations group by source_event_id having count(*) > 1) d"); duplicates != 0 {
		t.Fatalf("expected one recommendation per source event, got %d duplicated", duplicates)
	}

	if broken := countRows(t, database, "select count(*) from recommendations where envelope ->> 'causationId' <> source_event_id or envelope -> 'payload' ->> 'sourceEventId' <> source_event_id"); broken != 0 {
		t.Fatalf("expected causationId and payload.sourceEventId to equal the candle event id, got %d broken rows", broken)
	}
}
