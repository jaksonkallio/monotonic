package postgres_integration_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jaksonkallio/monotonic/pkg/monotonic"
	pgstore "github.com/jaksonkallio/monotonic/pkg/store/postgres"
)

// newCappedPool opens a pool on the test database with at most maxConns connections, closed when the test ends.
func newCappedPool(tb testing.TB, maxConns int32) *pgxpool.Pool {
	tb.Helper()
	cfg := sharedPool.Config().Copy()
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		tb.Fatalf("open pool: %v", err)
	}
	tb.Cleanup(pool.Close)
	return pool
}

// runConcurrentProjectors starts projectors at once against store and projection store, each calling Update repeatedly, and fails the test if any Update errors or stalls.
// It returns how many events each projector applied in total.
func runConcurrentProjectors(t *testing.T, store monotonic.Store, projectionStore *pgstore.ProjectionStore, projectors, updatesEach int) []int64 {
	t.Helper()
	ctx := context.Background()
	applied := make([]int64, projectors)

	var wg sync.WaitGroup
	for i := range projectors {
		var count atomic.Int64
		dispatch := monotonic.NewDispatch[pgx.Tx]().On("thing", "did", func(context.Context, pgx.Tx, monotonic.AggregateEvent) error {
			count.Add(1)
			return nil
		})
		// A batch size of 1 keeps every projector coming back for more, so their Updates overlap.
		p, err := monotonic.NewProjector(fmt.Sprintf("pool-%d", i), store, dispatch, projectionStore, 1)
		if err != nil {
			t.Fatalf("NewProjector: %v", err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { applied[i] = count.Load() }()
			for u := range updatesEach {
				// Without the fix these Updates never finish, so a timeout turns a hang into a failure.
				uctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_, err := p.Update(uctx)
				cancel()
				if err != nil {
					t.Errorf("projector %d update %d: %v", i, u, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	return applied
}

// TestProjector_SharedPoolDoesNotDeadlock is the regression test for projectors exhausting a shared pool.
// Update holds a connection for its transaction while it loads events; loading through a second connection from the same pool
// deadlocked once as many projectors were updating as the pool had connections, which on a 1-CPU machine is pgxpool's default of 4.
// Here 8 projectors share a pool of 2.
func TestProjector_SharedPoolDoesNotDeadlock(t *testing.T) {
	resetProjectorState(t)
	pool := newCappedPool(t, 2)
	store := pgstore.New(pool)
	projectionStore := pgstore.NewProjectionStore(pool)

	const events = 10
	for c := int64(1); c <= events; c++ {
		appendTestEvent(t, store, "a", c, "did")
	}

	for i, n := range runConcurrentProjectors(t, store, projectionStore, 8, events) {
		if n != events {
			t.Errorf("projector %d applied %d events, want %d", i, n, events)
		}
	}
}
