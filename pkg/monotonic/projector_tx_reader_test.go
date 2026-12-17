package monotonic_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/jaksonkallio/monotonic/pkg/monotonic"
)

// txSliceLogReader is a sliceLogReader that can also read through the projector's transaction, counting which path each load took.
type txSliceLogReader struct {
	*sliceLogReader
	poolLoads, txLoads atomic.Int64
}

func (r *txSliceLogReader) LoadEvents(ctx context.Context, afterCounter int64, limit int) ([]gameEvent, error) {
	r.poolLoads.Add(1)
	return r.sliceLogReader.LoadEvents(ctx, afterCounter, limit)
}

func (r *txSliceLogReader) LoadEventsTx(ctx context.Context, tx scoreTx, afterCounter int64, limit int) ([]gameEvent, error) {
	r.txLoads.Add(1)
	// A write through tx only reaches the committed projection if tx is the projector's own transaction.
	tx.Set("reader-saw-tx", 1)
	return r.sliceLogReader.LoadEvents(ctx, afterCounter, limit)
}

func TestStreamProjector_ReadsThroughTxWhenReaderCan(t *testing.T) {
	ctx := context.Background()
	reader := &txSliceLogReader{sliceLogReader: &sliceLogReader{}}
	reader.add(
		gameEvent{OccurredAtMillis: 100, Player: "ana", Kind: "scored", Points: 3},
		gameEvent{OccurredAtMillis: 200, Player: "ben", Kind: "scored", Points: 5},
	)
	projection := monotonic.NewInMemoryProjection[int]()

	projector, err := monotonic.NewStreamProjector[scoreTx, gameEvent]("tx-reads", reader, scoreRouter(), projection, 0)
	if err != nil {
		t.Fatalf("NewStreamProjector: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	assertScore(t, projection, "ana", 3)
	assertScore(t, projection, "ben", 5)
	if reader.txLoads.Load() == 0 || reader.poolLoads.Load() != 0 {
		t.Errorf("loads through tx = %d, outside it = %d; want every load through the projector's transaction", reader.txLoads.Load(), reader.poolLoads.Load())
	}
	if _, ok := projection.Get("reader-saw-tx"); !ok {
		t.Error("the reader's write through tx was not committed, so it was not handed the projector's transaction")
	}
}

// txLoaderStore is an InMemoryStore that implements TxGlobalEventLoader for the in-memory projection's transaction, with a switchable answer to SharesTransactionsWith.
type txLoaderStore struct {
	*monotonic.InMemoryStore
	shares             bool
	poolLoads, txLoads atomic.Int64
}

func (s *txLoaderStore) SharesTransactionsWith(any) bool { return s.shares }

func (s *txLoaderStore) LoadGlobalEvents(ctx context.Context, filters []monotonic.EventFilter, after int64, limit int) ([]monotonic.AggregateEvent, error) {
	s.poolLoads.Add(1)
	return s.InMemoryStore.LoadGlobalEvents(ctx, filters, after, limit)
}

func (s *txLoaderStore) LoadGlobalEventsTx(ctx context.Context, _ scoreTx, filters []monotonic.EventFilter, after int64, limit int) ([]monotonic.AggregateEvent, error) {
	s.txLoads.Add(1)
	return s.InMemoryStore.LoadGlobalEvents(ctx, filters, after, limit)
}

// TestNewProjector_ReadsThroughTxOnlyWhenStoreSharesTransactions covers NewProjector's choice of path:
// through the projector's transaction when the store says it shares transactions with the backend, and outside it otherwise.
func TestNewProjector_ReadsThroughTxOnlyWhenStoreSharesTransactions(t *testing.T) {
	for _, shares := range []bool{true, false} {
		t.Run(map[bool]string{true: "shares", false: "does not share"}[shares], func(t *testing.T) {
			ctx := context.Background()
			store := &txLoaderStore{InMemoryStore: monotonic.NewInMemoryStore(), shares: shares}
			if _, err := store.AppendNext(ctx,
				monotonic.PendingEvent{AggregateType: "player", AggregateID: "ana", Event: monotonic.NewEvent("scored", map[string]int{"points": 3})},
			); err != nil {
				t.Fatalf("AppendNext: %v", err)
			}

			projection := monotonic.NewInMemoryProjection[int]()
			dispatch := monotonic.NewDispatch[scoreTx]().On("player", "scored", func(_ context.Context, tx scoreTx, e monotonic.AggregateEvent) error {
				tx.Set(e.AggregateID, 1)
				return nil
			})
			projector, err := monotonic.NewProjector("tx-choice", monotonic.Store(store), dispatch, projection, 0)
			if err != nil {
				t.Fatalf("NewProjector: %v", err)
			}
			if err := projector.Drain(ctx); err != nil {
				t.Fatalf("Drain: %v", err)
			}
			if _, ok := projection.Get("ana"); !ok {
				t.Fatal("event was not projected")
			}

			tx, pool := store.txLoads.Load(), store.poolLoads.Load()
			if shares && (tx == 0 || pool != 0) {
				t.Errorf("loads through tx = %d, outside it = %d; want every load through the transaction", tx, pool)
			}
			if !shares && (tx != 0 || pool == 0) {
				t.Errorf("loads through tx = %d, outside it = %d; want every load outside the transaction", tx, pool)
			}
		})
	}
}
