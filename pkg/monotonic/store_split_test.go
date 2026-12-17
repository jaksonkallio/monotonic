package monotonic_test

import (
	"context"
	"testing"

	"github.com/jaksonkallio/monotonic/pkg/monotonic"
)

// readOnlyLog exposes only a store's GlobalLog methods, the way a read replica or a reader-only connection might.
type readOnlyLog struct{ monotonic.GlobalLog }

// TestNewProjector_NeedsOnlyGlobalLog shows a projector runs against the read side alone: nothing about it can append.
func TestNewProjector_NeedsOnlyGlobalLog(t *testing.T) {
	ctx := context.Background()
	store := monotonic.NewInMemoryStore()
	if _, err := store.AppendNext(ctx,
		monotonic.PendingEvent{AggregateType: "player", AggregateID: "ana", Event: monotonic.NewEvent("scored", map[string]int{"points": 3})},
	); err != nil {
		t.Fatalf("AppendNext: %v", err)
	}

	projection := monotonic.NewInMemoryProjection[int]()
	dispatch := monotonic.NewDispatch[*monotonic.InMemoryProjectionTx[int]]().On("player", "scored", func(_ context.Context, tx *monotonic.InMemoryProjectionTx[int], e monotonic.AggregateEvent) error {
		tx.Set(e.AggregateID, 1)
		return nil
	})
	projector, err := monotonic.NewProjector("read-only", readOnlyLog{store}, dispatch, projection, 0)
	if err != nil {
		t.Fatalf("NewProjector: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if _, ok := projection.Get("ana"); !ok {
		t.Error("event was not projected from a read-only GlobalLog")
	}
}
