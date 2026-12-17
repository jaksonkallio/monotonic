package monotonic

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Store is the interface for event persistence: the write side and per-aggregate reads in AggregateStore, plus the read side projectors consume in GlobalLog.
// Code that needs only one side should depend on that side, so its dependency says what it actually does.
type Store interface {
	AggregateStore
	GlobalLog
}

// AggregateStore is the per-aggregate side of a Store: reading an aggregate's history and appending to aggregates' histories.
// Hydrate and AggregateBase depend on it.
type AggregateStore interface {
	// LoadAggregateEvents returns events for an aggregate in counter order; only events with counter > afterCounter are returned (pass 0 for all).
	LoadAggregateEvents(ctx context.Context, aggregateType, aggregateID string, afterCounter int64) ([]AcceptedEvent, error)

	// Append atomically adds events to one or more aggregates' histories; either all are appended or none.
	// Each event's Counter must be exactly the next counter for its aggregate, or Append fails with ErrCounterConflict.
	Append(ctx context.Context, events ...AggregateEvent) error

	// AppendNext atomically adds events to one or more aggregates' histories, assigning each event the next counter for its aggregate itself.
	// Events for the same aggregate get consecutive counters in the order given. Either all are appended or none.
	// Concurrent writers cannot make it fail with ErrCounterConflict, because there is no caller-supplied counter to conflict with.
	// Nothing deduplicates: calling it twice with the same events appends them twice.
	// It returns the events as stored, in the order given, with Counter, GlobalCounter, and AcceptedAt filled in.
	AppendNext(ctx context.Context, events ...PendingEvent) ([]AggregateEvent, error)
}

// GlobalLog is the read side of a Store: every aggregate's events in one stream, ordered by global counter.
// NewProjector depends on it, since a projector only ever reads.
type GlobalLog interface {
	// LoadGlobalEvents returns events matching any of the EventFilters with global counter > afterGlobalCounter, ordered by global counter; an empty filter list returns no events. Limit caps the number of returned events; 0 means no limit.
	LoadGlobalEvents(ctx context.Context, filters []EventFilter, afterGlobalCounter int64, limit int) ([]AggregateEvent, error)

	// MaxGlobalCounter returns the global counter of the most recently appended event, or 0 if the store is empty.
	MaxGlobalCounter(ctx context.Context) (int64, error)
}

// PendingEvent is an event bound for an aggregate's history, before the store has assigned its counters.
type PendingEvent struct {
	AggregateType string
	AggregateID   string
	Event         Event
}

// ErrCounterConflict is returned when an event's counter conflicts with an existing event.
var ErrCounterConflict = fmt.Errorf("event counter conflict")

// inMemoryStoredAggregate is the in-memory backing for one aggregate's event log.
type inMemoryStoredAggregate struct {
	events []AcceptedEvent
}

// InMemoryStore is an in-memory implementation of Store, useful for tests and development.
type InMemoryStore struct {
	// mu protects all maps and slices below.
	mu sync.Mutex
	// aggregates holds the per-aggregate event logs.
	aggregates map[AggregateID]*inMemoryStoredAggregate
	// globalEvents records every appended event in global order for projection reads.
	globalEvents []AggregateEvent
	// globalCounter is the next global counter to assign on append.
	globalCounter int64
}

// NewInMemoryStore creates an empty InMemoryStore.
func NewInMemoryStore() *InMemoryStore {
	return &InMemoryStore{
		aggregates:    make(map[AggregateID]*inMemoryStoredAggregate),
		globalEvents:  []AggregateEvent{},
		globalCounter: 1,
	}
}

func (s *InMemoryStore) LoadAggregateEvents(ctx context.Context, aggregateType, aggregateID string, afterCounter int64) ([]AcceptedEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	id := NewAggregateID(aggregateType, aggregateID)
	agg, exists := s.aggregates[id]
	if !exists {
		return nil, nil
	}

	// Counter is 1-indexed, slice is 0-indexed.
	if afterCounter >= int64(len(agg.events)) {
		return nil, nil
	}
	return agg.events[afterCounter:], nil
}

func (s *InMemoryStore) Append(ctx context.Context, events ...AggregateEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Track per-aggregate counters within this batch so multiple events for the same aggregate validate sequentially.
	eventsInBatch := make(map[AggregateID]int64)

	for _, ae := range events {
		id := NewAggregateID(ae.AggregateType, ae.AggregateID)
		agg := s.aggregates[id]

		var expectedCounter int64 = 1
		if agg != nil {
			expectedCounter = int64(len(agg.events)) + 1
		}
		expectedCounter += eventsInBatch[id]

		if ae.Event.Counter != expectedCounter {
			return fmt.Errorf(
				"%w for %s/%s: expected %d, got %d",
				ErrCounterConflict, ae.AggregateType, ae.AggregateID, expectedCounter, ae.Event.Counter,
			)
		}

		eventsInBatch[id]++
	}

	s.insertLocked(events)
	return nil
}

// AppendNext appends events, assigning each the next counter for its aggregate.
// The store mutex makes reading the current counter and inserting one step, so concurrent calls cannot be handed the same counter.
func (s *InMemoryStore) AppendNext(_ context.Context, pending ...PendingEvent) ([]AggregateEvent, error) {
	if len(pending) == 0 {
		return nil, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	acceptedAt := time.Now()
	events := make([]AggregateEvent, len(pending))
	eventsInBatch := make(map[AggregateID]int64)
	for i, pe := range pending {
		id := NewAggregateID(pe.AggregateType, pe.AggregateID)
		var current int64
		if agg := s.aggregates[id]; agg != nil {
			current = int64(len(agg.events))
		}
		eventsInBatch[id]++
		events[i] = AggregateEvent{
			AggregateType: pe.AggregateType,
			AggregateID:   pe.AggregateID,
			Event: AcceptedEvent{
				Event:      pe.Event,
				AcceptedAt: acceptedAt,
				Counter:    current + eventsInBatch[id],
			},
		}
	}

	return s.insertLocked(events), nil
}

// insertLocked stores events whose counters are already valid, assigning global counters, and returns them as stored.
// The caller must hold s.mu.
func (s *InMemoryStore) insertLocked(events []AggregateEvent) []AggregateEvent {
	stored := make([]AggregateEvent, len(events))
	for i, ae := range events {
		ae.Event.GlobalCounter = s.globalCounter
		s.globalCounter++

		id := NewAggregateID(ae.AggregateType, ae.AggregateID)
		agg, exists := s.aggregates[id]
		if !exists {
			agg = &inMemoryStoredAggregate{}
			s.aggregates[id] = agg
		}
		agg.events = append(agg.events, ae.Event)

		// Mirror into the global log for projection reads.
		s.globalEvents = append(s.globalEvents, ae)
		stored[i] = ae
	}
	return stored
}

// MaxGlobalCounter returns the global counter of the most recently appended event, or 0 if nothing has been appended.
func (s *InMemoryStore) MaxGlobalCounter(_ context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.globalEvents) == 0 {
		return 0, nil
	}
	return s.globalEvents[len(s.globalEvents)-1].Event.GlobalCounter, nil
}

func (s *InMemoryStore) LoadGlobalEvents(ctx context.Context, filters []EventFilter, afterGlobalCounter int64, limit int) ([]AggregateEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var result []AggregateEvent
	for _, ae := range s.globalEvents {
		if ae.Event.GlobalCounter <= afterGlobalCounter {
			continue
		}
		for _, f := range filters {
			if f.AggregateType != "" && ae.AggregateType != f.AggregateType {
				continue
			}
			if f.AggregateID != "" && ae.AggregateID != f.AggregateID {
				continue
			}
			if f.EventType != "" && ae.Event.Type != f.EventType {
				continue
			}
			result = append(result, ae)
			break
		}
		if limit > 0 && len(result) >= limit {
			break
		}
	}
	return result, nil
}
