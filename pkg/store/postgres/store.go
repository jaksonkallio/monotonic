// Package postgres provides a Postgres-backed implementation of the monotonic.Store interface.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jaksonkallio/monotonic/pkg/monotonic"
)

// Advisory lock keys used to serialize global_counter assignment; see Append.
// The two-int4 form of pg_advisory_xact_lock occupies a lock space distinct from the single-bigint form, so these keys cannot collide with an application's own advisory locks in the same database.
// globalOrderLockClass spells "MONO" in ASCII, which makes the lock recognizable in pg_locks.
const (
	globalOrderLockClass = 0x4D4F4E4F
	globalOrderLockKey   = 1
)

// Store is a Postgres-backed implementation of monotonic.Store.
type Store struct {
	pool *pgxpool.Pool
}

// New creates a new Postgres store using the provided connection pool; the caller owns the pool's lifecycle.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Migrate creates the events table and supporting indexes if they do not already exist.
func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS events (
			aggregate_type TEXT NOT NULL,
			aggregate_id   TEXT NOT NULL,
			counter        BIGINT NOT NULL,
			global_counter BIGSERIAL PRIMARY KEY,
			event_type     TEXT NOT NULL,
			payload        JSONB,
			accepted_at    TIMESTAMPTZ NOT NULL,
			UNIQUE (aggregate_type, aggregate_id, counter)
		);

		CREATE INDEX IF NOT EXISTS idx_events_aggregate
			ON events (aggregate_type, aggregate_id, counter);

		CREATE INDEX IF NOT EXISTS idx_events_global
			ON events (aggregate_type, global_counter);
	`)
	return err
}

func (s *Store) LoadAggregateEvents(ctx context.Context, aggregateType, aggregateID string, afterCounter int64) ([]monotonic.AcceptedEvent, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT counter, global_counter, event_type, payload, accepted_at
		 FROM events
		 WHERE aggregate_type = $1 AND aggregate_id = $2 AND counter > $3
		 ORDER BY counter`,
		aggregateType, aggregateID, afterCounter,
	)
	if err != nil {
		return nil, fmt.Errorf("load aggregate events: %w", err)
	}
	defer rows.Close()

	var events []monotonic.AcceptedEvent
	for rows.Next() {
		var e monotonic.AcceptedEvent
		var payload []byte
		if err := rows.Scan(&e.Counter, &e.GlobalCounter, &e.Type, &payload, &e.AcceptedAt); err != nil {
			return nil, fmt.Errorf("scan aggregate event: %w", err)
		}
		if payload != nil {
			e.Payload = json.RawMessage(payload)
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

func (s *Store) Append(ctx context.Context, events ...monotonic.AggregateEvent) error {
	if len(events) == 0 {
		return nil
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	keys := make([]aggKey, len(events))
	for i, ae := range events {
		keys[i] = aggKey{ae.AggregateType, ae.AggregateID}
	}
	currentCounters, err := currentMaxCounters(ctx, tx, keys)
	if err != nil {
		return fmt.Errorf("get current counters: %w", err)
	}

	// Validate all event counters are sequential before inserting.
	eventsInBatch := make(map[aggKey]int64)
	for _, ae := range events {
		key := aggKey{ae.AggregateType, ae.AggregateID}
		expectedCounter := currentCounters[key] + 1 + eventsInBatch[key]
		if ae.Event.Counter != expectedCounter {
			return fmt.Errorf(
				"%w for %s/%s: expected %d, got %d",
				monotonic.ErrCounterConflict, ae.AggregateType, ae.AggregateID, expectedCounter, ae.Event.Counter,
			)
		}
		eventsInBatch[key]++
	}

	// Serialize global_counter assignment so that sequence order is commit order.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, globalOrderLockClass, globalOrderLockKey); err != nil {
		return fmt.Errorf("acquire global order lock: %w", err)
	}

	// One round trip for all inserts, since they run while holding the global ordering lock.
	// Append returns nothing to its caller, so the inserts return nothing either, rather than sending every payload back while other writers wait.
	batch := &pgx.Batch{}
	for _, ae := range events {
		batch.Queue(insertEventSQL,
			ae.AggregateType, ae.AggregateID,
			ae.Event.Counter, ae.Event.Type,
			payloadBytes(ae.Event.Payload), ae.Event.AcceptedAt,
		)
	}
	if err := execInsertBatch(ctx, tx, batch, events, nil, "concurrent write detected"); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// ErrNotReadCommitted is returned by AppendNextTx when the transaction it is given is not at READ COMMITTED isolation.
var ErrNotReadCommitted = errors.New("transaction isolation must be READ COMMITTED")

// AppendNext appends events in a transaction of its own, assigning each the next counter for its aggregate; see AppendNextTx.
func (s *Store) AppendNext(ctx context.Context, pending ...monotonic.PendingEvent) ([]monotonic.AggregateEvent, error) {
	if len(pending) == 0 {
		return nil, nil
	}

	// Pinned explicitly so AppendNext does not depend on how the pool's default isolation is configured.
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	events, err := s.AppendNextTx(ctx, tx, pending...)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	return events, nil
}

// AppendNextTx is AppendNext inside a transaction the caller owns, so events can be appended atomically with the caller's own writes in the same database.
// The events exist only once the caller commits: a rollback discards them, and projectors cannot see them before then.
//
// It cannot conflict with another writer because it reads each aggregate's current counter only after taking the global ordering lock that every Append and AppendNext holds until commit.
// That depends on READ COMMITTED isolation, where each statement sees everything committed before it started, so the counter read includes the previous lock holder's writes.
// Under REPEATABLE READ or SERIALIZABLE the snapshot could predate the lock, so tx must be READ COMMITTED or AppendNextTx returns ErrNotReadCommitted without appending anything.
//
// The lock is held until tx ends and blocks every other writer to the store, so call AppendNextTx as the last statement before committing.
// Taking row locks after it also risks deadlocking with a transaction that took those rows first and is waiting for the global lock.
// If it returns any other error the transaction is aborted, and the caller must roll it back.
func (s *Store) AppendNextTx(ctx context.Context, tx pgx.Tx, pending ...monotonic.PendingEvent) ([]monotonic.AggregateEvent, error) {
	if len(pending) == 0 {
		return nil, nil
	}

	// Checked before taking the lock, so this round trip does not lengthen the time other writers wait.
	var isolation string
	if err := tx.QueryRow(ctx, `SELECT current_setting('transaction_isolation')`).Scan(&isolation); err != nil {
		return nil, fmt.Errorf("read transaction isolation: %w", err)
	}
	if isolation != "read committed" {
		return nil, fmt.Errorf("%w, got %s", ErrNotReadCommitted, strings.ToUpper(isolation))
	}

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, globalOrderLockClass, globalOrderLockKey); err != nil {
		return nil, fmt.Errorf("acquire global order lock: %w", err)
	}

	// One round trip for every aggregate's counter, since this runs while holding the global ordering lock.
	keys := make([]aggKey, len(pending))
	for i, pe := range pending {
		keys[i] = aggKey{pe.AggregateType, pe.AggregateID}
	}
	lastCounters, err := currentMaxCounters(ctx, tx, keys)
	if err != nil {
		return nil, fmt.Errorf("get current counters: %w", err)
	}

	acceptedAt := time.Now()
	events := make([]monotonic.AggregateEvent, len(pending))
	for i, pe := range pending {
		// lastCounters advances as counters are assigned, so events for the same aggregate get consecutive counters in the order given.
		lastCounters[keys[i]]++
		next := lastCounters[keys[i]]

		events[i] = monotonic.AggregateEvent{
			AggregateType: pe.AggregateType,
			AggregateID:   pe.AggregateID,
			Event: monotonic.AcceptedEvent{
				Event:      pe.Event,
				AcceptedAt: acceptedAt,
				Counter:    next,
			},
		}
	}

	// One round trip for all inserts, since they run while holding the global ordering lock.
	// Batch results come back in queue order, so each row's global counter lands on the event that produced it.
	batch := &pgx.Batch{}
	for _, ae := range events {
		batch.Queue(insertEventReturningSQL,
			ae.AggregateType, ae.AggregateID,
			ae.Event.Counter, ae.Event.Type,
			payloadBytes(ae.Event.Payload), ae.Event.AcceptedAt,
		)
	}
	// A unique violation is only reachable if something writes to events without holding the global ordering lock.
	// The payload is read back too, because JSONB normalizes it (whitespace, key order, duplicate keys) and the returned event must match what later reads see.
	if err := execInsertBatch(ctx, tx, batch, events, func(i int, row pgx.Row) error {
		var payload []byte
		if err := row.Scan(&events[i].Event.GlobalCounter, &payload, &events[i].Event.AcceptedAt); err != nil {
			return err
		}
		events[i].Event.Payload = storedPayload(payload)
		return nil
	}, "events written without the global ordering lock?"); err != nil {
		return nil, err
	}

	return events, nil
}

// MaxGlobalCounter returns the global counter of the most recently appended event, or 0 if the table is empty.
func (s *Store) MaxGlobalCounter(ctx context.Context) (int64, error) {
	var maxGlobalCounter int64
	if err := s.pool.QueryRow(ctx, `SELECT COALESCE(MAX(global_counter), 0) FROM events`).Scan(&maxGlobalCounter); err != nil {
		return 0, fmt.Errorf("read max global counter: %w", err)
	}
	return maxGlobalCounter, nil
}

func (s *Store) LoadGlobalEvents(ctx context.Context, filters []monotonic.EventFilter, afterGlobalCounter int64, limit int) ([]monotonic.AggregateEvent, error) {
	return loadGlobalEvents(ctx, s.pool, filters, afterGlobalCounter, limit)
}

// LoadGlobalEventsTx is LoadGlobalEvents run inside tx, which must be connected to this store's database.
// NewProjector uses it, through the projector's own transaction, when SharesTransactionsWith reports the backend shares this store's pool.
func (s *Store) LoadGlobalEventsTx(ctx context.Context, tx pgx.Tx, filters []monotonic.EventFilter, afterGlobalCounter int64, limit int) ([]monotonic.AggregateEvent, error) {
	return loadGlobalEvents(ctx, tx, filters, afterGlobalCounter, limit)
}

// SharesTransactionsWith reports whether backend is a ProjectorBackend on this store's connection pool.
// Sharing a pool guarantees the same database, so its transactions can read the events table; and it is exactly when reading outside the projector's transaction can exhaust the pool.
// Separate pools report false even if they reach the same database, which is safe: the projector's connection and the read's connection then come from different pools.
func (s *Store) SharesTransactionsWith(backend any) bool {
	b, ok := backend.(*ProjectorBackend)
	return ok && b.pool == s.pool
}

// querier is what loadGlobalEvents needs, satisfied by both *pgxpool.Pool and pgx.Tx.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// loadGlobalEvents runs LoadGlobalEvents' query on q.
func loadGlobalEvents(ctx context.Context, q querier, filters []monotonic.EventFilter, afterGlobalCounter int64, limit int) ([]monotonic.AggregateEvent, error) {
	// $1 is always afterGlobalCounter; each filter becomes one OR-ed clause built from its non-empty fields AND-ed together.
	args := []any{afterGlobalCounter}
	var conditions []string
	for _, f := range filters {
		var parts []string
		if f.AggregateType != "" {
			args = append(args, f.AggregateType)
			parts = append(parts, fmt.Sprintf("aggregate_type = $%d", len(args)))
		}
		if f.AggregateID != "" {
			args = append(args, f.AggregateID)
			parts = append(parts, fmt.Sprintf("aggregate_id = $%d", len(args)))
		}
		if f.EventType != "" {
			args = append(args, f.EventType)
			parts = append(parts, fmt.Sprintf("event_type = $%d", len(args)))
		}
		if len(parts) == 0 {
			// An empty EventFilter has no constraints, so it matches every event.
			conditions = append(conditions, "TRUE")
			continue
		}
		conditions = append(conditions, "("+strings.Join(parts, " AND ")+")")
	}

	filterClause := "FALSE"
	if len(conditions) > 0 {
		filterClause = strings.Join(conditions, " OR ")
	}

	limitClause := ""
	if limit > 0 {
		limitClause = fmt.Sprintf(" LIMIT %d", limit)
	}

	query := fmt.Sprintf(
		`SELECT aggregate_type, aggregate_id, counter, global_counter, event_type, payload, accepted_at
		 FROM events
		 WHERE (%s) AND global_counter > $1
		 ORDER BY global_counter%s`, filterClause, limitClause,
	)

	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("load global events: %w", err)
	}
	defer rows.Close()

	var result []monotonic.AggregateEvent
	for rows.Next() {
		var ae monotonic.AggregateEvent
		var payload []byte
		if err := rows.Scan(
			&ae.AggregateType, &ae.AggregateID,
			&ae.Event.Counter, &ae.Event.GlobalCounter,
			&ae.Event.Type, &payload, &ae.Event.AcceptedAt,
		); err != nil {
			return nil, fmt.Errorf("scan global event: %w", err)
		}
		if payload != nil {
			ae.Event.Payload = json.RawMessage(payload)
		}
		result = append(result, ae)
	}
	return result, rows.Err()
}

// insertEventSQL inserts one event.
const insertEventSQL = `INSERT INTO events (aggregate_type, aggregate_id, counter, event_type, payload, accepted_at)
	VALUES ($1, $2, $3, $4, $5, $6)`

// insertEventReturningSQL inserts one event and returns what the database assigned or stored for it.
const insertEventReturningSQL = insertEventSQL + `
	RETURNING global_counter, payload, accepted_at`

// execInsertBatch sends a batch of insert statements, one per event in the same order.
// With a scan function, the statements must be insertEventReturningSQL and each result row is passed to scan; with nil, they must be insertEventSQL.
// A unique violation becomes ErrCounterConflict naming the event that caused it, with conflictHint saying how it could have happened.
func execInsertBatch(ctx context.Context, tx pgx.Tx, batch *pgx.Batch, events []monotonic.AggregateEvent, scan func(i int, row pgx.Row) error, conflictHint string) error {
	results := tx.SendBatch(ctx, batch)
	for i, ae := range events {
		var err error
		if scan == nil {
			_, err = results.Exec()
		} else {
			err = scan(i, results.QueryRow())
		}
		if err != nil {
			// Close only to release the connection; err is what the caller needs, and Close would repeat it.
			_ = results.Close()
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return fmt.Errorf(
					"%w for %s/%s counter %d (%s)",
					monotonic.ErrCounterConflict, ae.AggregateType, ae.AggregateID, ae.Event.Counter, conflictHint,
				)
			}
			return fmt.Errorf("insert event: %w", err)
		}
	}
	// The transaction cannot be used again until the batch is closed.
	if err := results.Close(); err != nil {
		return fmt.Errorf("insert events: %w", err)
	}
	return nil
}

// aggKey identifies one aggregate's history in the events table.
type aggKey struct{ typ, id string }

// currentMaxCounters returns the current maximum counter of each distinct aggregate in keys, with 0 for one that has no events.
// The lookups go in one pgx.Batch, so they cost one round trip however many aggregates there are; AppendNextTx runs this while holding the global ordering lock.
func currentMaxCounters(ctx context.Context, tx pgx.Tx, keys []aggKey) (map[aggKey]int64, error) {
	var distinct []aggKey
	seen := make(map[aggKey]bool, len(keys))
	for _, k := range keys {
		if !seen[k] {
			seen[k] = true
			distinct = append(distinct, k)
		}
	}

	batch := &pgx.Batch{}
	for _, k := range distinct {
		batch.Queue(`SELECT COALESCE(MAX(counter), 0) FROM events WHERE aggregate_type = $1 AND aggregate_id = $2`, k.typ, k.id)
	}
	results := tx.SendBatch(ctx, batch)
	// The transaction cannot be used again until the batch is closed.
	defer results.Close()

	counters := make(map[aggKey]int64, len(distinct))
	for _, k := range distinct {
		var maxCounter int64
		if err := results.QueryRow().Scan(&maxCounter); err != nil {
			return nil, err
		}
		counters[k] = maxCounter
	}
	return counters, results.Close()
}

// storedPayload converts a payload read from the events table, keeping a NULL payload as nil.
func storedPayload(p []byte) json.RawMessage {
	if p == nil {
		return nil
	}
	return json.RawMessage(p)
}

// payloadBytes returns nil for empty/null payloads, otherwise the raw bytes.
func payloadBytes(p json.RawMessage) []byte {
	if len(p) == 0 {
		return nil
	}
	return []byte(p)
}

var (
	_ monotonic.Store                       = (*Store)(nil)
	_ monotonic.TxGlobalEventLoader[pgx.Tx] = (*Store)(nil)
)
