package monotonic

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// DefaultUpdateBatchSize is a sensible default maximum number of events loaded per Update call.
const DefaultUpdateBatchSize = 100

// BeforeFirstCounter is the cursor of a projector that has applied nothing yet.
// It sits below every valid event counter, so a projector starting here reads an event log from its very first event even when that event's counter is 0.
const BeforeFirstCounter int64 = -1

// ProjectorStateSnapshot is a projector's persisted state as of the moment its modification lock was taken.
type ProjectorStateSnapshot struct {
	// Cursor is the counter of the last event applied, in the event log's own numbering, or BeforeFirstCounter if none has been.
	Cursor            int64
	TruncateRequested bool
}

// ProjectionTx constrains the store-specific handle a ProjectionStore hands to handlers (e.g. a Postgres pgx.Tx, a pipeline, a producer).
type ProjectionTx interface {
	Rollback(ctx context.Context) error
}

// ProjectionStore stores projections and each projector's state (its cursor and truncate request).
// It runs every batch of handler writes in one transaction together with the cursor advance, so a projection and its cursor always agree.
type ProjectionStore[Tx ProjectionTx] interface {
	LockStateForModification(ctx context.Context, projectorName string, initialCursor int64) (Tx, ProjectorStateSnapshot, error)
	CommitTruncatedStateFromModification(ctx context.Context, tx Tx, name string, resetToCursor int64) error
	CommitAdvancedStateFromModification(ctx context.Context, tx Tx, name string, advancedToCursor int64) error
	EnqueueTruncate(ctx context.Context, name string) error
}

// InitialCounterMode selects where a projector's cursor starts the very first time its state row is created.
// It has no effect afterwards: once a projector has persisted state, that state is the resume position and this setting is never consulted again.
// Nothing about the choice is stored, so it lives entirely in the code that constructs the projector and changes by redeploying.
type InitialCounterMode int

const (
	// InitialCounterStart starts at BeforeFirstCounter, the beginning of the event log, replaying everything. It is the default.
	InitialCounterStart InitialCounterMode = iota
	// InitialCounterForward starts at the log head as of the projector's first Update, so everything already written is skipped.
	// It suits a projector deployed into a system whose history it has no interest in rebuilding, and is the one mode that cannot be truncated.
	InitialCounterForward
	// InitialCounterExplicit starts at a literal counter supplied by the caller.
	InitialCounterExplicit
)

// ErrInitialCounterNotReproducible reports that a truncate was requested for a projector whose starting point cannot be reproduced.
var ErrInitialCounterNotReproducible = errors.New("projector initial counter is not reproducible")

// ProjectorOption configures optional Projector behavior.
type ProjectorOption func(*projectorConfig)

// projectorConfig collects option values; its zero value is the default configuration.
type projectorConfig struct {
	initialCounterMode  InitialCounterMode
	initialCounterValue int64
}

// WithInitialCounterForward makes a projector with no persisted state start at the head of the log rather than replaying it.
// Truncation is unavailable to such a projector, because the head it started from was a moment in time that cannot be rewound to; see ErrInitialCounterNotReproducible.
func WithInitialCounterForward() ProjectorOption {
	return func(c *projectorConfig) {
		c.initialCounterMode = InitialCounterForward
	}
}

// WithInitialCounterAt makes a projector with no persisted state start at counter, processing only events above it.
// The constructor rejects a counter below BeforeFirstCounter, since no event log position lies before it.
// Truncation stays available and rewinds to counter rather than to the start of the log, so a rebuild replays exactly the events the projector was configured to care about.
func WithInitialCounterAt(counter int64) ProjectorOption {
	return func(c *projectorConfig) {
		c.initialCounterMode = InitialCounterExplicit
		c.initialCounterValue = counter
	}
}

// Projector is a LogProjector over a Monotonic aggregate Store, routing events with a Dispatch.
type Projector[Tx ProjectionTx] = LogProjector[Tx, AggregateEvent]

// LogProjector reads events of type E from an EventLogReader and applies them to the projected state via a Router.
// The log need not be written by Monotonic; see EventLogReader for the ordering contract a reader must keep.
type LogProjector[Tx ProjectionTx, E Counted] struct {
	// name identifies this projector in the projection store.
	name string
	// reader is the event log the projector reads from.
	reader EventLogReader[Tx, E]
	// head reports the log head for InitialCounterForward, nil when the reader cannot.
	head HeadReader
	// router applies each event to the projection.
	router Router[Tx, E]
	// projectionStore runs each batch atomically with the cursor advance.
	projectionStore ProjectionStore[Tx]
	// updateBatchSize caps the number of events loaded per Update call.
	updateBatchSize int
	// initialCounterMode decides the cursor the projection store creates this projector's state with.
	initialCounterMode InitialCounterMode
	// initialCounterValue is the starting counter when initialCounterMode is InitialCounterExplicit.
	initialCounterValue int64

	// resolveInitialCounterMu guards the memoized InitialCounterForward lookup and is held across it, so concurrent Updates resolve the head once rather than racing to read it.
	resolveInitialCounterMu sync.Mutex

	// initialCounterResolved records that resolvedInitialCounter holds a real answer.
	initialCounterResolved bool

	// resolvedInitialCounter is the log head as of the first successful lookup.
	resolvedInitialCounter int64

	// metrics are this projector's Prometheus series, bound to its name at construction.
	metrics projectorMetrics
}

// NewProjector builds a projector over a Monotonic store's GlobalLog, which any Store satisfies.
// It reads only the events dispatch has handlers registered for.
// Convenience wrapper around the more general `NewLogProjector` function for Monotonic aggregate Stores.
func NewProjector[Tx ProjectionTx](
	name string,
	store GlobalLog,
	dispatch *Dispatch[Tx],
	projectionStore ProjectionStore[Tx],
	updateBatchSize int,
	opts ...ProjectorOption,
) (*Projector[Tx], error) {
	if store == nil {
		return nil, fmt.Errorf("NewProjector: store must be non-nil")
	}
	if dispatch == nil {
		return nil, fmt.Errorf("NewProjector: dispatch must be non-nil")
	}

	base := storeLogReader[Tx]{store: store, dispatch: dispatch}
	var reader EventLogReader[Tx, AggregateEvent] = base
	// Reading through the projector's transaction keeps Update to one pooled connection; see EventLogReader.
	if loader, ok := store.(TxGlobalEventLoader[Tx]); ok {
		reader = txStoreLogReader[Tx]{storeLogReader: base, loader: loader}
	}

	return NewLogProjector(
		name,
		reader,
		Router[Tx, AggregateEvent](dispatch),
		projectionStore,
		updateBatchSize,
		opts...,
	)
}

// NewLogProjector builds a projector over any EventLogReader, including logs not written by Monotonic.
// WithInitialCounterForward requires the reader to also implement HeadReader, and is rejected here otherwise.
func NewLogProjector[Tx ProjectionTx, E Counted](
	name string,
	reader EventLogReader[Tx, E],
	router Router[Tx, E],
	projectionStore ProjectionStore[Tx],
	updateBatchSize int,
	opts ...ProjectorOption,
) (*LogProjector[Tx, E], error) {
	if name == "" {
		return nil, fmt.Errorf("name must be non-empty")
	}
	if reader == nil {
		return nil, fmt.Errorf("reader must be non-nil")
	}
	if router == nil {
		return nil, fmt.Errorf("router must be non-nil")
	}
	if updateBatchSize <= 0 {
		updateBatchSize = DefaultUpdateBatchSize
	}
	var config projectorConfig
	for _, opt := range opts {
		opt(&config)
	}

	if config.initialCounterMode == InitialCounterExplicit && config.initialCounterValue < BeforeFirstCounter {
		return nil, fmt.Errorf("initial counter %d is below BeforeFirstCounter (%d)", config.initialCounterValue, BeforeFirstCounter)
	}

	head, _ := reader.(HeadReader)
	if config.initialCounterMode == InitialCounterForward && head == nil {
		return nil, ErrHeadReaderRequired
	}

	return &LogProjector[Tx, E]{
		name:                name,
		reader:              reader,
		head:                head,
		router:              router,
		projectionStore:     projectionStore,
		updateBatchSize:     updateBatchSize,
		initialCounterMode:  config.initialCounterMode,
		initialCounterValue: config.initialCounterValue,
		metrics:             newProjectorMetrics(name),
	}, nil
}

// ErrHeadReaderRequired reports that WithInitialCounterForward was used with an EventLogReader that does not implement HeadReader, so there is no way to find the log head to start from.
var ErrHeadReaderRequired = errors.New("WithInitialCounterForward requires an EventLogReader that implements HeadReader")

// initialCursor resolves the counter the projection store should create this projector's state with.
func (p *LogProjector[Tx, E]) initialCursor(ctx context.Context) (int64, error) {
	switch p.initialCounterMode {
	case InitialCounterExplicit:
		return p.initialCounterValue, nil
	case InitialCounterForward:
		p.resolveInitialCounterMu.Lock()
		defer p.resolveInitialCounterMu.Unlock()

		if p.initialCounterResolved {
			return p.resolvedInitialCounter, nil
		}

		head, err := p.head.MaxCounter(ctx)
		if err != nil {
			return 0, fmt.Errorf("read log head for projector %q: %w", p.name, err)
		}

		if head < BeforeFirstCounter {
			return 0, fmt.Errorf("log head for projector %q is %d, below BeforeFirstCounter (%d)", p.name, head, BeforeFirstCounter)
		}

		p.resolvedInitialCounter = head
		p.initialCounterResolved = true
		return p.resolvedInitialCounter, nil
	default:
		return BeforeFirstCounter, nil
	}
}

// ProjectorUpdateResult reports what a single Update call did.
type ProjectorUpdateResult struct {
	// AppliedEvents is how many events this call dispatched to handlers.
	AppliedEvents uint64

	// Truncated reports whether this call serviced a truncate request instead of applying events.
	Truncated bool

	// AdvancedToCursor is the resume position after this call: the counter of the last event applied, or the projector's starting counter after a truncate.
	AdvancedToCursor int64
}

// Updated reports whether this call did any meaningful work.
func (p ProjectorUpdateResult) Updated() bool {
	return p.AppliedEvents > 0 || p.Truncated
}

// Update runs one unit of projector work under a single modification transaction.
func (p *LogProjector[Tx, E]) Update(ctx context.Context) (ProjectorUpdateResult, error) {
	result, err := p.update(ctx)
	p.metrics.observeUpdate(result, err)
	return result, err
}

// update is Update without the metrics bookkeeping.
func (p *LogProjector[Tx, E]) update(ctx context.Context) (ProjectorUpdateResult, error) {
	initialCursor, err := p.initialCursor(ctx)
	if err != nil {
		return ProjectorUpdateResult{}, err
	}

	tx, snapshot, err := p.projectionStore.LockStateForModification(ctx, p.name, initialCursor)
	if err != nil {
		return ProjectorUpdateResult{}, fmt.Errorf("lock state for modification: %w", err)
	}
	defer tx.Rollback(ctx)

	if snapshot.TruncateRequested {
		return p.truncate(ctx, tx, initialCursor)
	}
	return p.advance(ctx, tx, snapshot)
}

func (p *LogProjector[Tx, E]) advance(ctx context.Context, tx Tx, snapshot ProjectorStateSnapshot) (ProjectorUpdateResult, error) {
	// Get all events since lock snapshot global counter, handing the reader the held transaction so it need not take a second connection.
	events, err := p.reader.LoadEvents(ctx, tx, snapshot.Cursor, p.updateBatchSize)
	if err != nil {
		return ProjectorUpdateResult{}, fmt.Errorf("load events: %w", err)
	}

	advancedToCursor := snapshot.Cursor
	appliedEvents := 0
	for _, event := range events {
		counter := event.ProjectorCounter()
		if counter < 0 || counter <= advancedToCursor {
			// This should never happen if the reader keeps the Counted and EventLogReader contracts.
			return ProjectorUpdateResult{}, fmt.Errorf("event counter %d out of order, at or below advancement to counter %d", counter, advancedToCursor)
		}

		// Apply this one event via the router.
		err := p.router.Apply(ctx, tx, event)
		if err != nil {
			return ProjectorUpdateResult{}, fmt.Errorf("apply event %d: %w", counter, err)
		}

		// Bump counters.
		appliedEvents++
		advancedToCursor = counter
	}

	if appliedEvents == 0 {
		// Nothing to commit.
		return ProjectorUpdateResult{AdvancedToCursor: advancedToCursor}, nil
	}

	if err := p.projectionStore.CommitAdvancedStateFromModification(ctx, tx, p.name, advancedToCursor); err != nil {
		return ProjectorUpdateResult{}, fmt.Errorf("commit advanced state: %w", err)
	}

	return ProjectorUpdateResult{
		AppliedEvents:    uint64(appliedEvents),
		AdvancedToCursor: advancedToCursor,
	}, nil
}

// truncate services a pending truncate request: it clears the projection and rewinds the cursor to the start of the log, in one transaction.
//
// A projector with no truncate handler wedges here rather than rewinding, and that is deliberate.
// Rewinding without clearing would replay the whole log over the existing projection, which is silent corruption for any handler that accumulates.
// The request is left set so the wedge survives a restart: the only ways out are to register a handler or to clear the flag by hand, both of which are deliberate acts.
func (p *LogProjector[Tx, E]) truncate(ctx context.Context, tx Tx, resetToCursor int64) (ProjectorUpdateResult, error) {
	// Checked here as well as in RequestTruncate because the flag can also be set straight on the projection store or by hand in the database.
	if p.initialCounterMode == InitialCounterForward {
		return ProjectorUpdateResult{}, fmt.Errorf("truncate requested but %w", ErrInitialCounterNotReproducible)
	}

	// Checked before dispatching so the error can name the condition; Router.Truncate reports the same sentinel for anyone calling it directly.
	if !p.router.HasTruncateHandler() {
		return ProjectorUpdateResult{}, fmt.Errorf("truncate requested but %w", ErrNoTruncateHandler)
	}

	// Call the router's truncate handler for executing the actual projection truncation.
	if err := p.router.Truncate(ctx, tx); err != nil {
		return ProjectorUpdateResult{}, fmt.Errorf("truncate: %w", err)
	}

	// Rewound to where this projector starts rather than always to BeforeFirstCounter, so an InitialCounterExplicit projector replays exactly the events it was configured to care about.
	if err := p.projectionStore.CommitTruncatedStateFromModification(ctx, tx, p.name, resetToCursor); err != nil {
		return ProjectorUpdateResult{}, fmt.Errorf("commit truncated state: %w", err)
	}

	return ProjectorUpdateResult{
		Truncated:        true,
		AdvancedToCursor: resetToCursor,
	}, nil
}

// Drain calls Update until the projector is caught up, then returns nil.
// It never sleeps and never waits for new events, so it terminates: it is for tests, backfills, CLI tools, and priming a read model before serving traffic.
// Use Drive for a long-running process that should keep polling.
func (p *LogProjector[Tx, E]) Drain(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		result, err := p.Update(ctx)
		if err != nil {
			return fmt.Errorf("drain projector %q: %w", p.name, err)
		}

		if !result.Updated() {
			return nil
		}
	}
}

// DefaultDriveErrorBackoff is the error backoff Drive uses when the caller supplies none.
// It plateaus at roughly a minute between retries, which keeps a projector that is broken for a long time from dominating the logs while still recovering promptly once the cause clears.
func DefaultDriveErrorBackoff() *Retry {
	return NewRetry(10, ExponentialBackoff(100*time.Millisecond))
}

// Drive drives Update in a loop, sleeping pollInterval between catch-up polls, and keeps going until ctx ends.
// Unlike Drain it logs update errors rather than returning them, so one failing projector does not stop a long-running process; the only thing that stops it is ctx ending, whose error it returns.
//
// Consecutive failures back off using errorBackoff, and a single success resets that.
// Pass nil for DefaultDriveErrorBackoff.
// Waiting goes through Retry.WaitForNextAttemptIndefinitely, so the backoff's MaxAttempts bounds how far the wait grows rather than how many attempts are allowed; see Retry.PlateauedBackoff.
// A BackoffFn returning zero means retry immediately, matching the BackoffFn contract, so pairing one with Drive gives a busy loop on a persistent error.
func (p *LogProjector[Tx, E]) Drive(ctx context.Context, pollInterval time.Duration, errorBackoff *Retry) error {
	if errorBackoff == nil || errorBackoff.Backoff == nil {
		errorBackoff = DefaultDriveErrorBackoff()
	}
	consecutiveFailures := 0
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		result, err := p.Update(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}

			consecutiveFailures++
			slog.Error(
				"projector update failed",
				"projector", p.name,
				"consecutive_failures", consecutiveFailures,
				"retry_in", errorBackoff.PlateauedBackoff(consecutiveFailures),
				"err", err,
			)

			// Indefinitely, so the only thing this reports is the context ending.
			if waitErr := errorBackoff.WaitForNextAttemptIndefinitely(ctx, consecutiveFailures); waitErr != nil {
				return fmt.Errorf("wait for next attempt: %w", waitErr)
			}

			continue
		}

		if consecutiveFailures > 0 {
			slog.Info("projector recovered", "projector", p.name, "after_failures", consecutiveFailures)
			consecutiveFailures = 0
		}

		if result.Updated() {
			// Some meaningful work was performed, continue without sleeping because there's likely more work to do imminently.
			continue
		}

		select {
		case <-time.After(pollInterval):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// RequestTruncate asks this projector to clear its projection and rebuild from the start of the log on its next Update.
func (p *LogProjector[Tx, E]) RequestTruncate(ctx context.Context) error {
	if p.initialCounterMode == InitialCounterForward {
		return fmt.Errorf("cannot request truncate because %w; reconfigure it with a fixed starting counter to make truncation available", ErrInitialCounterNotReproducible)
	}

	if !p.router.HasTruncateHandler() {
		return fmt.Errorf("cannot request truncate because %w; register one with OnTruncate", ErrNoTruncateHandler)
	}

	if err := p.projectionStore.EnqueueTruncate(ctx, p.name); err != nil {
		return fmt.Errorf("request truncate for projector %q: %w", p.name, err)
	}

	return nil
}

// Name returns the projector name, which keys its state in the projection store.
func (p *LogProjector[Tx, E]) Name() string {
	return p.name
}

// ProjectorDrainer is implemented by any projector that can be caught up by DrainProjectors.
// *LogProjector[Tx, E] satisfies this interface for any Tx and E, so DrainProjectors can catch up projectors with different transaction and event types together.
type ProjectorDrainer interface {
	Drain(ctx context.Context) error
}

// ProjectorDriver is implemented by any projector that can be driven by DriveProjectors.
type ProjectorDriver interface {
	Drive(ctx context.Context, pollInterval time.Duration, errorBackoff *Retry) error
}

// DrainProjectors catches up each projector concurrently in its own goroutine and returns nil once every one is caught up.
// The first projector to fail cancels the shared context, so the others stop early rather than finishing work that is about to be discarded, and DrainProjectors returns that first error.
// Pair it with DriveProjectors rather than choosing between them: drain once at startup to prime the read models, then drive for the life of the process.
func DrainProjectors(ctx context.Context, projectors ...ProjectorDrainer) error {
	g, ctx := errgroup.WithContext(ctx)
	for _, p := range projectors {
		g.Go(func() error {
			return p.Drain(ctx)
		})
	}
	return g.Wait()
}

// DriveProjectors drives each projector concurrently in its own goroutine and returns once every one has stopped, which only happens when ctx ends.
// Update errors are logged and retried by each projector rather than propagated, so unlike DrainProjectors one failing projector never stops the others.
// Pass nil for errorBackoff to use DefaultDriveErrorBackoff.
// Returns ctx.Err(), which is what stopped every projector.
func DriveProjectors(ctx context.Context, pollInterval time.Duration, errorBackoff *Retry, projectors ...ProjectorDriver) error {
	var projectorsDone sync.WaitGroup
	for _, p := range projectors {
		projectorsDone.Add(1)

		go func() {
			defer projectorsDone.Done()
			if err := p.Drive(ctx, pollInterval, errorBackoff); err != nil && ctx.Err() == nil {
				slog.Error("projector drive stopped", "err", err)
			}
		}()
	}

	projectorsDone.Wait()

	return ctx.Err()
}
