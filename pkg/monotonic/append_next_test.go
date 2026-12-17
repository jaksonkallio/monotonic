package monotonic

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestAppendNext_AssignsConsecutiveCountersPerAggregate(t *testing.T) {
	ctx := context.Background()
	store := NewInMemoryStore()

	stored, err := store.AppendNext(ctx,
		PendingEvent{AggregateType: "counter", AggregateID: "a", Event: NewEvent(eventIncremented, incrementedPayload{Amount: 1})},
		PendingEvent{AggregateType: "counter", AggregateID: "b", Event: NewEvent(eventIncremented, incrementedPayload{Amount: 10})},
		PendingEvent{AggregateType: "counter", AggregateID: "a", Event: NewEvent(eventIncremented, incrementedPayload{Amount: 2})},
	)
	if err != nil {
		t.Fatalf("AppendNext: %v", err)
	}

	// Returned in the order given, each with its aggregate counter and a global counter.
	want := []struct {
		id                     string
		counter, globalCounter int64
	}{{"a", 1, 1}, {"b", 1, 2}, {"a", 2, 3}}
	if len(stored) != len(want) {
		t.Fatalf("got %d stored events, want %d", len(stored), len(want))
	}
	for i, w := range want {
		got := stored[i]
		if got.AggregateID != w.id || got.Event.Counter != w.counter || got.Event.GlobalCounter != w.globalCounter {
			t.Errorf("stored[%d] = %s counter %d global %d, want %s counter %d global %d",
				i, got.AggregateID, got.Event.Counter, got.Event.GlobalCounter, w.id, w.counter, w.globalCounter)
		}
		if got.Event.AcceptedAt.IsZero() {
			t.Errorf("stored[%d] has no AcceptedAt", i)
		}
	}

	// The events are ordinary aggregate history: hydrating replays them.
	a, err := loadCounter(ctx, store, "a")
	if err != nil {
		t.Fatalf("load a: %v", err)
	}
	if a.Value != 3 || a.Counter() != 2 {
		t.Errorf("a = value %d counter %d, want value 3 counter 2", a.Value, a.Counter())
	}
}

func TestAppendNext_Empty(t *testing.T) {
	stored, err := NewInMemoryStore().AppendNext(context.Background())
	if err != nil || stored != nil {
		t.Errorf("AppendNext() = %v, %v; want nil, nil", stored, err)
	}
}

// TestAppendNext_InterleavesWithAggregate covers an aggregate with invariants sharing a partition with a pure appender.
// AppendNext continues the aggregate's counters, and the aggregate catches up on the appended event before checking its next invariant.
func TestAppendNext_InterleavesWithAggregate(t *testing.T) {
	ctx := context.Background()
	store := NewInMemoryStore()

	c, _ := loadCounter(ctx, store, "shared")
	if err := c.AcceptThenApply(ctx, NewEvent(eventIncremented, incrementedPayload{Amount: 1})); err != nil {
		t.Fatalf("aggregate append: %v", err)
	}

	stored, err := store.AppendNext(ctx, PendingEvent{AggregateType: "counter", AggregateID: "shared", Event: NewEvent(eventIncremented, incrementedPayload{Amount: 5})})
	if err != nil {
		t.Fatalf("AppendNext: %v", err)
	}
	if got := stored[0].Event.Counter; got != 2 {
		t.Errorf("AppendNext counter = %d, want 2, continuing the aggregate's history", got)
	}

	// The in-hand aggregate has only seen its own event (value 1), but Accept catches up first, so its invariant sees the appended 5.
	// Decrementing 7 would take the caught-up value below zero and is rejected; decrementing 6 is allowed only because of the appended event.
	err = c.AcceptThenApply(ctx, NewEvent(eventDecremented, incrementedPayload{Amount: 7}))
	if err == nil || errors.Is(err, ErrCounterConflict) {
		t.Fatalf("decrement 7 err = %v, want the aggregate's invariant to reject it", err)
	}
	if err := c.AcceptThenApply(ctx, NewEvent(eventDecremented, incrementedPayload{Amount: 6})); err != nil {
		t.Fatalf("decrement 6: %v", err)
	}
	if c.Value != 0 || c.Counter() != 3 {
		t.Errorf("aggregate = value %d counter %d, want value 0 counter 3", c.Value, c.Counter())
	}
}

func TestAppendNext_ConcurrentWritersNeverConflict(t *testing.T) {
	ctx := context.Background()
	store := NewInMemoryStore()

	const writers = 50
	const batchSize = 3
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			batch := make([]PendingEvent, batchSize)
			for i := range batch {
				batch[i] = PendingEvent{AggregateType: "counter", AggregateID: "hot", Event: NewEvent(eventIncremented, incrementedPayload{Amount: 1})}
			}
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

	events, err := store.LoadAggregateEvents(ctx, "counter", "hot", 0)
	if err != nil {
		t.Fatalf("LoadAggregateEvents: %v", err)
	}
	if len(events) != writers*batchSize {
		t.Fatalf("got %d events, want %d", len(events), writers*batchSize)
	}
	for i, e := range events {
		if e.Counter != int64(i+1) {
			t.Fatalf("event %d has counter %d, want %d; counters must be dense and unique", i, e.Counter, i+1)
		}
	}
}

// TestAppendNext_ProjectsLikeAnyOtherEvent covers the read side: appended events reach a projector through the global log.
func TestAppendNext_ProjectsLikeAnyOtherEvent(t *testing.T) {
	ctx := context.Background()
	store := NewInMemoryStore()

	if _, err := store.AppendNext(ctx,
		PendingEvent{AggregateType: "counter", AggregateID: "a", Event: NewEvent(eventIncremented, incrementedPayload{Amount: 2})},
		PendingEvent{AggregateType: "counter", AggregateID: "b", Event: NewEvent(eventIncremented, incrementedPayload{Amount: 3})},
	); err != nil {
		t.Fatalf("AppendNext: %v", err)
	}

	totals := NewInMemoryProjection[int]()
	dispatch := NewDispatch[*InMemoryProjectionTx[int]]().On("counter", eventIncremented, func(_ context.Context, tx *InMemoryProjectionTx[int], e AggregateEvent) error {
		p, err := ParsePayload[incrementedPayload](e.Event)
		if err != nil {
			return err
		}
		total, _ := tx.Get(e.AggregateID)
		tx.Set(e.AggregateID, total+p.Amount)
		return nil
	})
	projector, err := NewProjector("totals", store, dispatch, totals, 0)
	if err != nil {
		t.Fatalf("NewProjector: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	for id, want := range map[string]int{"a": 2, "b": 3} {
		if got, _ := totals.Get(id); got != want {
			t.Errorf("total for %s = %d, want %d", id, got, want)
		}
	}
}
