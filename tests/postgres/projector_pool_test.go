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

// runConcurrentProjectors starts projectors at once against store and backend, each calling Update repeatedly, and fails the test if any Update errors or stalls.
// It returns how many events each projector applied in total.
func runConcurrentProjectors(t *testing.T, store monotonic.Store, backend *pgstore.ProjectorBackend, projectors, updatesEach int) []int64 {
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
		p, err := monotonic.NewProjector(fmt.Sprintf("pool-%d", i), store, dispatch, backend, 1)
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
	backend := pgstore.NewProjectorBackend(pool)
	if !store.SharesTransactionsWith(backend) {
		t.Fatal("store and backend on one pool should share transactions")
	}

	const events = 10
	for c := int64(1); c <= events; c++ {
		appendTestEvent(t, store, "a", c, "did")
	}

	for i, n := range runConcurrentProjectors(t, store, backend, 8, events) {
		if n != events {
			t.Errorf("projector %d applied %d events, want %d", i, n, events)
		}
	}
}

// TestProjector_SeparatePoolsReadOutsideTx covers the other path: a store and backend on separate pools do not share transactions,
// so events are read through the store's own pool, which cannot starve the backend's.
// Each pool has a single connection, so any overlap between the two would deadlock.
func TestProjector_SeparatePoolsReadOutsideTx(t *testing.T) {
	resetProjectorState(t)
	store := pgstore.New(newCappedPool(t, 1))
	backend := pgstore.NewProjectorBackend(newCappedPool(t, 1))
	if store.SharesTransactionsWith(backend) {
		t.Fatal("store and backend on separate pools should not share transactions")
	}

	const events = 5
	for c := int64(1); c <= events; c++ {
		appendTestEvent(t, store, "a", c, "did")
	}

	for i, n := range runConcurrentProjectors(t, store, backend, 4, events) {
		if n != events {
			t.Errorf("projector %d applied %d events, want %d", i, n, events)
		}
	}
}

func TestStore_SharesTransactionsWith(t *testing.T) {
	store := pgstore.New(sharedPool)
	cases := []struct {
		name    string
		backend any
		want    bool
	}{
		{"same pool", pgstore.NewProjectorBackend(sharedPool), true},
		{"different pool on the same database", pgstore.NewProjectorBackend(newCappedPool(t, 1)), false},
		{"non-Postgres backend", monotonic.NewInMemoryProjection[int](), false},
		{"nil", nil, false},
	}
	for _, c := range cases {
		if got := store.SharesTransactionsWith(c.backend); got != c.want {
			t.Errorf("%s: SharesTransactionsWith = %v, want %v", c.name, got, c.want)
		}
	}
}
