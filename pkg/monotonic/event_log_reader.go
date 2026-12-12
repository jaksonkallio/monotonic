package monotonic

import (
	"context"
)

// Counted is what a projector needs to know about an event.
// The counter is the projector's resume cursor, so it must be unique within the stream and strictly increasing in the order LoadEvents returns events.
type Counted interface {
	ProjectorCounter() int64
}

// EventLogReader is the read side of an event stream, which is everything a projector needs to consume it.
// The stream does not have to be written by Monotonic: anything that can hand back events in counter order works, such as a plain table with an increasing integer column.
type EventLogReader[E Counted] interface {
	// LoadEvents returns events with counter > afterCounter in ascending counter order.
	// Event order must match visibility order: if an event becomes visible after a subsequent event was already read, the newly visible event is permanently missed.
	// Limit caps the number of returned events; 0 means no limit.
	LoadEvents(ctx context.Context, afterCounter int64, limit int) ([]E, error)
}

// HeadReader is optionally implemented by an EventLogReader that can report the counter of its newest event.
// It is needed only by projectors configured with WithInitialCounterForward; NewStreamProjector rejects that option for a reader that does not implement it.
type HeadReader interface {
	// MaxCounter returns the counter of the newest event in the stream, or 0 if the stream is empty.
	MaxCounter(ctx context.Context) (int64, error)
}

// Router applies events of type E to a projection inside the backend's modification transaction Tx.
// *Dispatch[Tx] is the Router for Monotonic aggregate events; FuncRouter adapts plain functions for any other event type.
type Router[Tx ModificationTx, E any] interface {
	// Apply applies one event.
	// Returning an error rolls back the whole batch.
	Apply(ctx context.Context, tx Tx, event E) error
	// Truncate clears the projection so it can be rebuilt, returning ErrNoTruncateHandler if the router cannot.
	Truncate(ctx context.Context, tx Tx) error
	// HasTruncateHandler reports whether Truncate can succeed, so a truncate request can be rejected before it is enqueued.
	HasTruncateHandler() bool
}

// FuncRouter is a Router built from a single apply function, for event streams that need no per-type routing table.
type FuncRouter[Tx ModificationTx, E any] struct {
	apply    func(ctx context.Context, tx Tx, event E) error
	truncate TruncateHandler[Tx]
}

// NewFuncRouter creates a Router that hands every event to apply.
func NewFuncRouter[Tx ModificationTx, E any](apply func(ctx context.Context, tx Tx, event E) error) *FuncRouter[Tx, E] {
	return &FuncRouter[Tx, E]{apply: apply}
}

// OnTruncate registers the handler that clears the projection; see Dispatch.OnTruncate for why a projector cannot be truncated without one.
func (r *FuncRouter[Tx, E]) OnTruncate(handler TruncateHandler[Tx]) *FuncRouter[Tx, E] {
	r.truncate = handler
	return r
}

// Apply hands the event to the apply function.
func (r *FuncRouter[Tx, E]) Apply(ctx context.Context, tx Tx, event E) error {
	return r.apply(ctx, tx, event)
}

// Truncate runs the registered truncate handler, or returns ErrNoTruncateHandler if there is none.
func (r *FuncRouter[Tx, E]) Truncate(ctx context.Context, tx Tx) error {
	if r.truncate == nil {
		return ErrNoTruncateHandler
	}
	return r.truncate(ctx, tx)
}

// HasTruncateHandler reports whether a truncate handler is registered.
func (r *FuncRouter[Tx, E]) HasTruncateHandler() bool {
	return r.truncate != nil
}

// ProjectorCounter makes AggregateEvent a Counted event, with the global counter as its cursor.
func (e AggregateEvent) ProjectorCounter() int64 {
	return e.Event.GlobalCounter
}

// storeLogReader adapts an aggregate Store to an EventLogReader, reading only the events the dispatch has handlers for.
// The filters are read from the dispatch on every load rather than captured once, so handlers registered after the projector is built are still subscribed.
type storeLogReader[Tx ModificationTx] struct {
	store    Store
	dispatch *Dispatch[Tx]
}

// LoadEvents loads the dispatch's subscribed events from the store's global stream.
func (s storeLogReader[Tx]) LoadEvents(ctx context.Context, afterCounter int64, limit int) ([]AggregateEvent, error) {
	return s.store.LoadGlobalEvents(ctx, s.dispatch.EventFilters(), afterCounter, limit)
}

// MaxCounter reports the store's newest global counter.
func (s storeLogReader[Tx]) MaxCounter(ctx context.Context) (int64, error) {
	return s.store.MaxGlobalCounter(ctx)
}

var (
	_ Router[*InMemoryProjectionTx[struct{}], AggregateEvent] = (*Dispatch[*InMemoryProjectionTx[struct{}]])(nil)
	_ Router[*InMemoryProjectionTx[struct{}], AggregateEvent] = (*FuncRouter[*InMemoryProjectionTx[struct{}], AggregateEvent])(nil)
	_ EventLogReader[AggregateEvent]                          = storeLogReader[*InMemoryProjectionTx[struct{}]]{}
	_ HeadReader                                              = storeLogReader[*InMemoryProjectionTx[struct{}]]{}
)
