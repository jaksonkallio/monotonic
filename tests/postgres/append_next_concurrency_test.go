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
)

// These tests guard the concurrency reasoning behind AppendNext in the Postgres store:
// it takes the global ordering lock, then reads each aggregate's counter, relying on READ COMMITTED to see the previous lock holder's commit.
//
// Each was checked by breaking one mechanism on purpose and confirming the test fails:
//   - no lock: AppendNextTx skips pg_advisory_xact_lock.
//   - read before lock: AppendNextTx reads counters before taking the lock.
//   - snapshot isolation: AppendNext begins at REPEATABLE READ with the isolation guard removed.
//
// Every test here, and TestAppendNext_ConcurrentWritersNeverConflict, failed on 5 of 5 runs under each breakage, with one expected exception:
// TestAppendNext_LockHandoffAfterRollback passes under read-before-lock and snapshot isolation,
// because after a rollback a stale read of zero still yields the right counter. It guards the lock itself, not when the read happens.
//
// In those runs the concurrent tests failed on counter conflicts before any commit-order check ran.
// TestAppendNext_GlobalCounterMatchesCommitOrder is still the only test asserting commit order directly; see global_order_test.go for why that property needs its own test.

// globalOrderLockClass mirrors the store's unexported advisory lock class ("MONO" in ASCII), so tests can find a writer waiting on it in pg_locks.
const globalOrderLockClass = 0x4D4F4E4F

// assertDenseAndGloballyOrdered checks one aggregate's history as committed: counters run 1..n with no gaps or duplicates,
// and global counters rise in the same order, so a projector replays the aggregate's events in counter order.
// It returns n.
func assertDenseAndGloballyOrdered(tb testing.TB, aggregateType, aggregateID string) int {
	tb.Helper()
	rows, err := sharedPool.Query(context.Background(),
		`SELECT counter, global_counter FROM events WHERE aggregate_type = $1 AND aggregate_id = $2 ORDER BY counter`,
		aggregateType, aggregateID,
	)
	if err != nil {
		tb.Fatalf("read %s/%s history: %v", aggregateType, aggregateID, err)
	}
	defer rows.Close()

	n := 0
	var prevGlobal int64
	for rows.Next() {
		var counter, global int64
		if err := rows.Scan(&counter, &global); err != nil {
			tb.Fatalf("scan: %v", err)
		}
		n++
		if counter != int64(n) {
			tb.Fatalf("%s/%s event %d has counter %d, want %d; counters must be dense and unique", aggregateType, aggregateID, n, counter, n)
		}
		if global <= prevGlobal {
			tb.Fatalf("%s/%s counter %d has global counter %d, not above the previous event's %d", aggregateType, aggregateID, counter, global, prevGlobal)
		}
		prevGlobal = global
	}
	if err := rows.Err(); err != nil {
		tb.Fatalf("read %s/%s history: %v", aggregateType, aggregateID, err)
	}
	return n
}

// waitForLockWaiter blocks until some projection store is waiting for the global ordering lock, failing the test if none appears.
func waitForLockWaiter(tb testing.TB) {
	tb.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var waiting int
		if err := sharedPool.QueryRow(context.Background(),
			`SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = $1 AND objsubid = 2 AND NOT granted`,
			globalOrderLockClass,
		).Scan(&waiting); err != nil {
			tb.Fatalf("read pg_locks: %v", err)
		}
		if waiting > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	tb.Fatal("no writer ever waited for the global ordering lock; the second append did not block behind the first")
}

type appendResult struct {
	events []monotonic.AggregateEvent
	err    error
}

// lockHandoff holds an AppendNextTx open on aggregate a, starts a second AppendNext on a that must block behind it,
// then ends the first transaction with finish and returns what the second append got.
func lockHandoff(t *testing.T, finish func(ctx context.Context, tx pgx.Tx) error) appendResult {
	t.Helper()
	ctx := context.Background()
	store := testStore(t)

	tx, err := sharedPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)
	first, err := store.AppendNextTx(ctx, tx, pending("a", "did", nil))
	if err != nil {
		t.Fatalf("first AppendNextTx: %v", err)
	}
	if got := first[0].Event.Counter; got != 1 {
		t.Fatalf("first append counter = %d, want 1", got)
	}

	second := make(chan appendResult, 1)
	go func() {
		events, err := store.AppendNext(ctx, pending("a", "did", nil))
		second <- appendResult{events, err}
	}()

	// The second append must be parked on the lock, not finished early with a counter read from before the first commits.
	waitForLockWaiter(t)
	select {
	case r := <-second:
		t.Fatalf("second append finished while the first still held the lock: %+v", r)
	default:
	}

	if err := finish(ctx, tx); err != nil {
		t.Fatalf("end first transaction: %v", err)
	}

	select {
	case r := <-second:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("second append never finished after the first transaction ended")
		return appendResult{}
	}
}

// TestAppendNext_LockHandoffSeesPreviousCommit is the deterministic form of the no-conflict argument:
// a writer blocked on the lock must read counters after the holder commits, so it continues from the holder's event.
func TestAppendNext_LockHandoffSeesPreviousCommit(t *testing.T) {
	r := lockHandoff(t, func(ctx context.Context, tx pgx.Tx) error {
		return tx.Commit(ctx)
	})
	if r.err != nil {
		t.Fatalf("second AppendNext: %v", r.err)
	}
	if got := r.events[0].Event.Counter; got != 2 {
		t.Errorf("second append counter = %d, want 2, continuing after the committed first", got)
	}
	assertDenseAndGloballyOrdered(t, "thing", "a")
}

// TestAppendNext_LockHandoffAfterRollback covers the other way the holder can end: its counter was never claimed, so the waiter takes it.
func TestAppendNext_LockHandoffAfterRollback(t *testing.T) {
	r := lockHandoff(t, func(ctx context.Context, tx pgx.Tx) error {
		return tx.Rollback(ctx)
	})
	if r.err != nil {
		t.Fatalf("second AppendNext: %v", r.err)
	}
	if got := r.events[0].Event.Counter; got != 1 {
		t.Errorf("second append counter = %d, want 1, reusing the rolled-back counter", got)
	}
	assertDenseAndGloballyOrdered(t, "thing", "a")
}

// TestAppendNext_GlobalCounterMatchesCommitOrder extends TestGlobalCounterMatchesCommitOrder to batched AppendNext writers mixed with Append writers.
// A multi-row AppendNext transaction must still commit in global counter order, or a polling projector can permanently skip events.
func TestAppendNext_GlobalCounterMatchesCommitOrder(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)

	const appendNextWriters = 12
	const appendWriters = 4
	const rounds = 20

	var wg sync.WaitGroup
	for w := range appendNextWriters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := range rounds {
				// Each batch spans a shared hot aggregate and the writer's own, so batches contend and interleave.
				batch := []monotonic.PendingEvent{
					pending("hot", "did", nil),
					pending(fmt.Sprintf("own-%d", w), "did", nil),
					pending("hot", "did", map[string]int{"w": w, "r": r}),
				}
				if _, err := store.AppendNext(ctx, batch...); err != nil {
					t.Errorf("AppendNext writer %d round %d: %v", w, r, err)
					return
				}
			}
		}()
	}
	for w := range appendWriters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := loadCounter(ctx, store, fmt.Sprintf("commit-order-%d", w))
			if err != nil {
				t.Errorf("hydrate Append writer %d: %v", w, err)
				return
			}
			for r := range rounds {
				// Each Append writer owns its aggregate, so a conflict here would be a real bug.
				if err := c.AcceptThenApply(ctx, monotonic.NewEvent(eventIncremented, incrementedPayload{Amount: 1})); err != nil {
					t.Errorf("Append writer %d round %d: %v", w, r, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}

	if got, want := assertDenseAndGloballyOrdered(t, "thing", "hot"), appendNextWriters*rounds*2; got != want {
		t.Errorf("hot has %d events, want %d", got, want)
	}
	for w := range appendNextWriters {
		if got := assertDenseAndGloballyOrdered(t, "thing", fmt.Sprintf("own-%d", w)); got != rounds {
			t.Errorf("own-%d has %d events, want %d", w, got, rounds)
		}
	}

	// Guard against the run having serialized by accident, which would make a green result meaningless.
	var distinctCommits int
	if err := sharedPool.QueryRow(ctx, `SELECT count(DISTINCT pg_xact_commit_timestamp(xmin)) FROM events`).Scan(&distinctCommits); err != nil {
		t.Fatalf("count distinct commits: %v", err)
	}
	if distinctCommits < 2 {
		t.Fatalf("expected many distinct commits, got %d; the test did not exercise concurrency", distinctCommits)
	}
	if inversions := countCommitOrderInversions(t); inversions != 0 {
		t.Errorf("global_counter order disagrees with commit order in %d place(s); a polling projector can permanently skip events", inversions)
	}
}

// TestAppendNext_RacesAppendOnSameAggregate mixes both kinds of writer on one aggregate.
// AppendNext must never fail; Append may lose a race, but only with ErrCounterConflict, and every success must land with no gaps or duplicates.
//
// Append loses most races here, because its counter comes from the caller's hydrated state before it queues for the lock, while AppendNext reads its counter after.
// Under continuous AppendNext traffic on the same aggregate Append can starve, so AppendNext writers pause between rounds and Append writers retry until they land.
func TestAppendNext_RacesAppendOnSameAggregate(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)

	const appendNextWriters = 6
	const appendNextRounds = 30
	const appendWriters = 6
	const appendSuccessesEach = 5
	const maxAppendAttempts = 2000
	// Payload amounts tell the two kinds of event apart in the final history.
	const appendNextAmount, appendAmount = 1, 2

	var wg sync.WaitGroup
	for w := range appendNextWriters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := range appendNextRounds {
				ev := monotonic.PendingEvent{AggregateType: "counter", AggregateID: "mixed", Event: monotonic.NewEvent(eventIncremented, incrementedPayload{Amount: appendNextAmount})}
				if _, err := store.AppendNext(ctx, ev); err != nil {
					t.Errorf("AppendNext writer %d round %d: %v", w, r, err)
					return
				}
				// At 1ms between rounds Append almost never lands until the AppendNext writers stop; 5ms usually leaves it openings.
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}

	var conflicts sync.Map
	for w := range appendWriters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := loadCounter(ctx, store, "mixed")
			if err != nil {
				t.Errorf("hydrate Append writer %d: %v", w, err)
				return
			}
			landed, lost := 0, 0
			for attempt := 0; landed < appendSuccessesEach; attempt++ {
				if attempt == maxAppendAttempts {
					t.Errorf("Append writer %d landed only %d of %d events in %d attempts", w, landed, appendSuccessesEach, maxAppendAttempts)
					return
				}
				// Accept catches up before each attempt, so a writer that lost a race tries again from the new head.
				err := c.AcceptThenApply(ctx, monotonic.NewEvent(eventIncremented, incrementedPayload{Amount: appendAmount}))
				switch {
				case err == nil:
					landed++
				case errors.Is(err, monotonic.ErrCounterConflict):
					lost++
				default:
					t.Errorf("Append writer %d failed with something other than a counter conflict: %v", w, err)
					return
				}
			}
			conflicts.Store(w, lost)
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}

	want := appendNextWriters*appendNextRounds + appendWriters*appendSuccessesEach
	if got := assertDenseAndGloballyOrdered(t, "counter", "mixed"); got != want {
		t.Errorf("mixed has %d events, want %d", got, want)
	}

	// The run only tests the race if Append writers actually contended with concurrent writers, which a lost race proves.
	totalLost := 0
	conflicts.Range(func(_, v any) bool { totalLost += v.(int); return true })
	if totalLost == 0 {
		t.Fatal("no Append attempt ever lost a race; the writers did not contend")
	}

	// Whether an Append lands before the AppendNext writers finish depends on timing, so it is logged rather than asserted.
	var firstAppend, lastAppendNext int64
	if err := sharedPool.QueryRow(ctx, `
		SELECT
			MIN(counter) FILTER (WHERE (payload->>'amount')::int = $1),
			MAX(counter) FILTER (WHERE (payload->>'amount')::int = $2)
		FROM events WHERE aggregate_type = 'counter' AND aggregate_id = 'mixed'`,
		appendAmount, appendNextAmount,
	).Scan(&firstAppend, &lastAppendNext); err != nil {
		t.Fatalf("read interleaving: %v", err)
	}
	t.Logf("first Append landed at counter %d, last AppendNext at %d; Append attempts lost %d races", firstAppend, lastAppendNext, totalLost)
}

// TestAppendNext_FailedBatchesUnderContention covers batches failing partway through while other writers succeed on the same aggregate:
// a failed batch claims no counters, so the successful writers' events still leave no gaps.
func TestAppendNext_FailedBatchesUnderContention(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)

	const writers = 15
	const batchSize = 3
	bad := monotonic.PendingEvent{AggregateType: "thing", AggregateID: "flaky", Event: monotonic.Event{Type: "did", Payload: json.RawMessage(`{not json`)}}

	var mu sync.Mutex
	succeeded := 0
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			failing := w%3 == 0
			batch := []monotonic.PendingEvent{pending("flaky", "did", nil), pending("flaky", "did", nil), pending("flaky", "did", nil)}
			if failing {
				// The invalid event comes last, so the batch fails after its earlier inserts succeeded inside the transaction.
				batch[batchSize-1] = bad
			}
			_, err := store.AppendNext(ctx, batch...)
			switch {
			case failing && err == nil:
				t.Errorf("writer %d: batch with an invalid payload succeeded", w)
			case failing && errors.Is(err, monotonic.ErrCounterConflict):
				t.Errorf("writer %d: failed with a counter conflict rather than the invalid payload: %v", w, err)
			case !failing && err != nil:
				t.Errorf("writer %d: %v", w, err)
			case !failing:
				mu.Lock()
				succeeded++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if got, want := assertDenseAndGloballyOrdered(t, "thing", "flaky"), succeeded*batchSize; got != want {
		t.Errorf("flaky has %d events, want %d from %d successful batches", got, want, succeeded)
	}
}
