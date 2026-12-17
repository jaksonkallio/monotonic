package monotonic

import (
	"context"
)

// Counted is what a projector needs to know about an event.
// The counter is the projector's resume cursor, so it must be non-negative, unique within the stream, and strictly increasing in the order LoadEvents returns events.
// Counters may start at 0 or 1; a new projector starts at BeforeFirstCounter, below both.
type Counted interface {
	ProjectorCounter() int64
}

// EventLogReader is the read side of an event stream, which is everything a projector needs to consume it.
// The stream does not have to be written by Monotonic: anything that can hand back events in counter order works, such as a plain table with an increasing integer column.
type EventLogReader[E Counted] interface {
	// LoadEvents returns events with counter > afterCounter in ascending counter order.
	// afterCounter is BeforeFirstCounter (-1) for a projector that has applied nothing yet, so the query must not assume it is non-negative.
	// Event order must match visibility order: if an event becomes visible after a subsequent event was already read, the newly visible event is permanently missed.
	// Limit caps the number of returned events; 0 means no limit.
	LoadEvents(ctx context.Context, afterCounter int64, limit int) ([]E, error)
}

// TxEventLogReader is optionally implemented by an EventLogReader that can read through the projector's modification transaction.
// When a reader implements it, Update loads events with LoadEventsTx inside the transaction it already holds, instead of calling LoadEvents.
//
// Implement it when the reader and the ProjectorBackend take connections from the same pool.
// Update holds one pooled connection for its transaction while it loads events, so a reader that takes a second connection from the same pool deadlocks
// once as many projectors are updating at the same time as the pool has connections; DriveProjectors, with one goroutine per projector, readily gets there.
// Reading through tx is only correct when tx is connected to the database the events live in.
type TxEventLogReader[Tx ModificationTx, E Counted] interface {
	// LoadEventsTx is LoadEvents run inside tx, with the same contract.
	LoadEventsTx(ctx context.Context, tx Tx, afterCounter int64, limit int) ([]E, error)
}

// TxGlobalEventLoader is optionally implemented by a Store whose global stream can be read inside a ProjectorBackend's transactions.
// NewProjector reads through the projector's transaction when the store implements it and SharesTransactionsWith reports true for the projector's backend,
// which avoids the deadlock TxEventLogReader describes.
type TxGlobalEventLoader[Tx ModificationTx] interface {
	// SharesTransactionsWith reports whether backend's transactions are guaranteed to be connected to this store's database, for example because they share a connection pool.
	// It must return false when that cannot be known, since reading through a transaction on another database would read the wrong events table or none.
	SharesTransactionsWith(backend any) bool
	// LoadGlobalEventsTx is LoadGlobalEvents run inside tx.
	LoadGlobalEventsTx(ctx context.Context, tx Tx, filters []EventFilter, afterGlobalCounter int64, limit int) ([]AggregateEvent, error)
}

// HeadReader is optionally implemented by an EventLogReader that can report the counter of its newest event.
// It is needed only by projectors configured with WithInitialCounterForward; NewStreamProjector rejects that option for a reader that does not implement it.
type HeadReader interface {
	// MaxCounter returns the counter of the newest event in the stream.
	// For an empty stream it returns BeforeFirstCounter, or any value below the stream's first counter: a log whose counters start at 1 may return 0, but a zero-based log must return BeforeFirstCounter, or its first event would be skipped.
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

// MaxCounter reports the store's newest global counter, or 0 when it is empty, which is below the store's first global counter of 1.
func (s storeLogReader[Tx]) MaxCounter(ctx context.Context) (int64, error) {
	return s.store.MaxGlobalCounter(ctx)
}

// txStoreLogReader is a storeLogReader that reads through the projector's transaction, for a store that shares transactions with the projector's backend.
type txStoreLogReader[Tx ModificationTx] struct {
	storeLogReader[Tx]
	loader TxGlobalEventLoader[Tx]
}

// LoadEventsTx loads the dispatch's subscribed events from the store's global stream inside tx.
func (s txStoreLogReader[Tx]) LoadEventsTx(ctx context.Context, tx Tx, afterCounter int64, limit int) ([]AggregateEvent, error) {
	return s.loader.LoadGlobalEventsTx(ctx, tx, s.dispatch.EventFilters(), afterCounter, limit)
}

var (
	_ TxEventLogReader[*InMemoryProjectionTx[struct{}], AggregateEvent] = txStoreLogReader[*InMemoryProjectionTx[struct{}]]{}
	_ Router[*InMemoryProjectionTx[struct{}], AggregateEvent]           = (*Dispatch[*InMemoryProjectionTx[struct{}]])(nil)
	_ Router[*InMemoryProjectionTx[struct{}], AggregateEvent]           = (*FuncRouter[*InMemoryProjectionTx[struct{}], AggregateEvent])(nil)
	_ EventLogReader[AggregateEvent]                                    = storeLogReader[*InMemoryProjectionTx[struct{}]]{}
	_ HeadReader                                                        = storeLogReader[*InMemoryProjectionTx[struct{}]]{}
)
