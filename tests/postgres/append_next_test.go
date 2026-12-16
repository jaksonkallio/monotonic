package postgres_integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jaksonkallio/monotonic/pkg/monotonic"
	pgstore "github.com/jaksonkallio/monotonic/pkg/store/postgres"
)

func pending(aggID, eventType string, payload any) monotonic.PendingEvent {
	return monotonic.PendingEvent{AggregateType: "thing", AggregateID: aggID, Event: monotonic.NewEvent(eventType, payload)}
}

func TestAppendNext_AssignsCountersAndMatchesWhatIsStored(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)

	appendTestEvent(t, store, "a", 1, "did")

	// JSONB keeps only the last of duplicate keys and reformats what it stores, so the returned payload must be read back rather than echoed.
	duplicateKeys := monotonic.PendingEvent{AggregateType: "thing", AggregateID: "b", Event: monotonic.Event{Type: "did", Payload: json.RawMessage(`{"n":1,"n":2}`)}}
	stored, err := store.AppendNext(ctx,
		pending("a", "did", map[string]int{"n": 1}),
		duplicateKeys,
		pending("a", "did", map[string]int{"n": 3}),
	)
	if err != nil {
		t.Fatalf("AppendNext: %v", err)
	}

	// a continues after its existing event; b starts its own history.
	wantCounters := []int64{2, 1, 3}
	for i, want := range wantCounters {
		if got := stored[i].Event.Counter; got != want {
			t.Errorf("stored[%d] counter = %d, want %d", i, got, want)
		}
	}

	// What AppendNext returned must be exactly what a reader later sees, including global counters and the stored timestamp.
	loaded, err := store.LoadGlobalEvents(ctx, []monotonic.EventFilter{{AggregateType: "thing"}}, 1, 0)
	if err != nil {
		t.Fatalf("LoadGlobalEvents: %v", err)
	}
	if len(loaded) != len(stored) {
		t.Fatalf("loaded %d events, want %d", len(loaded), len(stored))
	}
	for i := range stored {
		s, l := stored[i], loaded[i]
		if s.AggregateID != l.AggregateID || s.Event.Counter != l.Event.Counter || s.Event.GlobalCounter != l.Event.GlobalCounter || !s.Event.AcceptedAt.Equal(l.Event.AcceptedAt) {
			t.Errorf("event %d: returned %+v, loaded %+v", i, s, l)
		}
		if string(s.Event.Payload) != string(l.Event.Payload) {
			t.Errorf("event %d payload: returned %s, loaded %s", i, s.Event.Payload, l.Event.Payload)
		}
	}
	var dup map[string]int
	if err := json.Unmarshal(stored[1].Event.Payload, &dup); err != nil || dup["n"] != 2 {
		t.Errorf("duplicate-key payload returned as %s, want the stored value n=2", stored[1].Event.Payload)
	}
}

// TestAppendNext_ManyAggregatesInOneBatch covers reading every aggregate's counter in one query:
// each of many aggregates, with differing existing histories and events interleaved in the batch, must continue from its own last counter.
func TestAppendNext_ManyAggregatesInOneBatch(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)

	const aggregates = 100
	existing := func(i int) int { return i % 3 }
	for i := range aggregates {
		for c := 1; c <= existing(i); c++ {
			appendTestEvent(t, store, fmt.Sprintf("agg-%d", i), int64(c), "did")
		}
	}

	// Two rounds over every aggregate, so each aggregate's two events are separated by all the others.
	var batch []monotonic.PendingEvent
	for range 2 {
		for i := range aggregates {
			batch = append(batch, pending(fmt.Sprintf("agg-%d", i), "did", nil))
		}
	}
	stored, err := store.AppendNext(ctx, batch...)
	if err != nil {
		t.Fatalf("AppendNext: %v", err)
	}

	for j, e := range stored {
		i, round := j%aggregates, j/aggregates
		want := int64(existing(i) + round + 1)
		if e.AggregateID != fmt.Sprintf("agg-%d", i) || e.Event.Counter != want {
			t.Fatalf("stored[%d] = %s counter %d, want agg-%d counter %d", j, e.AggregateID, e.Event.Counter, i, want)
		}
	}
}

// TestAppendNext_ConcurrentWritersNeverConflict covers the reason AppendNext reads counters after taking the global ordering lock:
// writers racing on the same aggregate are serialized rather than handed the same counter.
func TestAppendNext_ConcurrentWritersNeverConflict(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)

	const writers = 20
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Each batch spans two aggregates, so the test also covers atomic multi-aggregate batches under contention.
			batch := []monotonic.PendingEvent{pending("hot", "did", nil), pending("warm", "did", nil), pending("hot", "did", map[string]int{"w": w})}
			if _, err := store.AppendNext(ctx, batch...); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("AppendNext: %v", err)
	}

	for id, want := range map[string]int{"hot": writers * 2, "warm": writers} {
		events, err := store.LoadAggregateEvents(ctx, "thing", id, 0)
		if err != nil {
			t.Fatalf("LoadAggregateEvents %s: %v", id, err)
		}
		if len(events) != want {
			t.Fatalf("%s has %d events, want %d", id, len(events), want)
		}
		for i, e := range events {
			if e.Counter != int64(i+1) {
				t.Fatalf("%s event %d has counter %d, want %d", id, i, e.Counter, i+1)
			}
		}
	}
}

func TestAppendNext_BatchIsAllOrNothing(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)

	// The second event's payload is not valid JSON, so its insert fails after the first succeeded inside the transaction.
	bad := monotonic.PendingEvent{AggregateType: "thing", AggregateID: "a", Event: monotonic.Event{Type: "did", Payload: json.RawMessage(`{not json`)}}
	if _, err := store.AppendNext(ctx, pending("a", "did", nil), bad); err == nil {
		t.Fatal("AppendNext with an invalid payload returned no error")
	}

	events, err := store.LoadAggregateEvents(ctx, "thing", "a", 0)
	if err != nil {
		t.Fatalf("LoadAggregateEvents: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("got %d events after a failed batch, want 0", len(events))
	}

	// The failed batch consumed no counters.
	stored, err := store.AppendNext(ctx, pending("a", "did", nil))
	if err != nil {
		t.Fatalf("AppendNext after failed batch: %v", err)
	}
	if got := stored[0].Event.Counter; got != 1 {
		t.Errorf("counter after failed batch = %d, want 1", got)
	}
}

// TestAppendNext_StaleAppendStillConflicts covers the other direction of sharing a partition:
// an Append whose caller-supplied counter was claimed by AppendNext fails with ErrCounterConflict, as it would against any other writer.
func TestAppendNext_StaleAppendStillConflicts(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)

	if _, err := store.AppendNext(ctx, pending("a", "did", nil)); err != nil {
		t.Fatalf("AppendNext: %v", err)
	}
	err := store.Append(ctx, monotonic.AggregateEvent{
		AggregateType: "thing",
		AggregateID:   "a",
		Event:         monotonic.AcceptedEvent{Event: monotonic.NewEvent[any]("did", nil), Counter: 1},
	})
	if err == nil {
		t.Fatal("Append with a counter AppendNext already used returned no error")
	}
}

// TestAppendNext_CaptureAndProject is the end-to-end shape AppendNext exists for: events captured from a source with no invariants to enforce,
// appended with no aggregate or hydration, and projected by an ordinary Monotonic projector into a Postgres table.
func TestAppendNext_CaptureAndProject(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	backend := resetProjectorState(t)
	resetProjectionTable(t, "captured_scores")

	type scored struct {
		Player string `json:"player"`
		Points int    `json:"points"`
	}
	capture := func(match string, events ...scored) {
		t.Helper()
		batch := make([]monotonic.PendingEvent, len(events))
		for i, e := range events {
			batch[i] = monotonic.PendingEvent{AggregateType: "match", AggregateID: match, Event: monotonic.NewEvent("scored", e)}
		}
		if _, err := store.AppendNext(ctx, batch...); err != nil {
			t.Fatalf("capture: %v", err)
		}
	}

	dispatch := monotonic.NewDispatch[pgx.Tx]().
		On("match", "scored", func(ctx context.Context, tx pgx.Tx, e monotonic.AggregateEvent) error {
			p, err := monotonic.ParsePayload[scored](e.Event)
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx,
				`INSERT INTO captured_scores (k, n) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET n = captured_scores.n + EXCLUDED.n`,
				p.Player, p.Points,
			)
			return err
		}).
		OnTruncate(func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `TRUNCATE captured_scores`)
			return err
		})
	projector, err := monotonic.NewProjector("captured-scores", store, dispatch, backend, 0)
	if err != nil {
		t.Fatalf("NewProjector: %v", err)
	}

	capture("m1", scored{"ana", 3}, scored{"ben", 5})
	capture("m2", scored{"ana", 2})
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	capture("m1", scored{"ben", 1})
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	scoreOf := func(player string) int64 {
		var n int64
		if err := sharedPool.QueryRow(ctx, `SELECT n FROM captured_scores WHERE k = $1`, player).Scan(&n); err != nil {
			t.Fatalf("read score for %s: %v", player, err)
		}
		return n
	}
	if got := scoreOf("ana"); got != 5 {
		t.Errorf("ana = %d, want 5", got)
	}
	if got := scoreOf("ben"); got != 6 {
		t.Errorf("ben = %d, want 6", got)
	}

	// The projection is rebuildable from the captured log.
	if err := projector.RequestTruncate(ctx); err != nil {
		t.Fatalf("RequestTruncate: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain after truncate: %v", err)
	}
	if got := projectedTotal(t, "captured_scores"); got != 11 {
		t.Errorf("total after rebuild = %d, want 11", got)
	}
}

// TestAppendNextTx_CommitsWithCallerWrites covers the reason AppendNextTx exists: appended events and the caller's own writes commit together.
func TestAppendNextTx_CommitsWithCallerWrites(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	resetProjectionTable(t, "append_tx_side")

	tx, err := sharedPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `INSERT INTO append_tx_side (k, n) VALUES ('ana', 3)`); err != nil {
		t.Fatalf("caller write: %v", err)
	}
	stored, err := store.AppendNextTx(ctx, tx, pending("a", "did", map[string]int{"n": 3}))
	if err != nil {
		t.Fatalf("AppendNextTx: %v", err)
	}

	// Nothing is visible outside the transaction until it commits.
	if loaded, _ := store.LoadAggregateEvents(ctx, "thing", "a", 0); len(loaded) != 0 {
		t.Fatalf("saw %d events before commit, want 0", len(loaded))
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	loaded, err := store.LoadGlobalEvents(ctx, []monotonic.EventFilter{{AggregateType: "thing"}}, 0, 0)
	if err != nil {
		t.Fatalf("LoadGlobalEvents: %v", err)
	}
	if len(loaded) != 1 || loaded[0].Event.GlobalCounter != stored[0].Event.GlobalCounter || loaded[0].Event.Counter != 1 {
		t.Fatalf("loaded %+v, want the one event AppendNextTx returned (%+v)", loaded, stored)
	}
	if got := projectedTotal(t, "append_tx_side"); got != 3 {
		t.Errorf("caller's row total = %d, want 3", got)
	}
}

func TestAppendNextTx_RollbackDiscardsBoth(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	resetProjectionTable(t, "append_tx_side")

	tx, err := sharedPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	// Releases the connection if a failure below exits before the explicit rollback; a no-op after it.
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `INSERT INTO append_tx_side (k, n) VALUES ('ana', 3)`); err != nil {
		t.Fatalf("caller write: %v", err)
	}
	if _, err := store.AppendNextTx(ctx, tx, pending("a", "did", nil)); err != nil {
		t.Fatalf("AppendNextTx: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	if got := projectedTotal(t, "append_tx_side"); got != 0 {
		t.Errorf("caller's row total = %d after rollback, want 0", got)
	}
	// The rolled-back event's counter was never claimed, so the next append reuses it.
	stored, err := store.AppendNext(ctx, pending("a", "did", nil))
	if err != nil {
		t.Fatalf("AppendNext: %v", err)
	}
	if got := stored[0].Event.Counter; got != 1 {
		t.Errorf("counter after rollback = %d, want 1", got)
	}
}

// TestAppendNextTx_RejectsRepeatableRead covers the isolation guard, and that it runs before the global lock is taken,
// so a rejected transaction left open does not block other writers.
func TestAppendNextTx_RejectsRepeatableRead(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)

	tx, err := sharedPool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	_, err = store.AppendNextTx(ctx, tx, pending("a", "did", nil))
	if !errors.Is(err, pgstore.ErrNotReadCommitted) {
		t.Fatalf("AppendNextTx under REPEATABLE READ err = %v, want ErrNotReadCommitted", err)
	}

	// tx is still open; another writer must not be waiting on a lock it took.
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := store.AppendNext(writeCtx, pending("b", "did", nil)); err != nil {
		t.Fatalf("AppendNext while the rejected transaction is open: %v", err)
	}
}
