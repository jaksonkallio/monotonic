package postgres_integration_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jaksonkallio/monotonic/pkg/monotonic"
)

// gameEvent is a row from a table Monotonic did not write: a game's own feed of in-game events.
// The cursor is the unix-millis time the event happened, which the game guarantees is unique and only ever increases.
type gameEvent struct {
	OccurredAtMillis int64
	Player           string
	Kind             string
	Points           int
}

func (e gameEvent) ProjectorCounter() int64 { return e.OccurredAtMillis }

// gameEventLogReader reads the game_events table as an EventLogReader, and implements HeadReader so WithInitialCounterForward is available too.
type gameEventLogReader struct {
	pool *pgxpool.Pool
}

// LoadEvents reads through the projector's transaction, since game_events is in the same database as the projection; see EventLogReader.
func (s gameEventLogReader) LoadEvents(ctx context.Context, tx pgx.Tx, afterCounter int64, limit int) ([]gameEvent, error) {
	query := `SELECT occurred_at_ms, player, kind, points FROM game_events WHERE occurred_at_ms > $1 ORDER BY occurred_at_ms`
	args := []any{afterCounter}
	if limit > 0 {
		query += ` LIMIT $2`
		args = append(args, limit)
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query game_events: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (gameEvent, error) {
		var e gameEvent
		err := row.Scan(&e.OccurredAtMillis, &e.Player, &e.Kind, &e.Points)
		return e, err
	})
}

func (s gameEventLogReader) MaxCounter(ctx context.Context) (int64, error) {
	var head int64
	// An empty table reports BeforeFirstCounter rather than 0, since 0 is a valid counter.
	err := s.pool.QueryRow(ctx, `SELECT COALESCE(MAX(occurred_at_ms), $1) FROM game_events`, monotonic.BeforeFirstCounter).Scan(&head)
	return head, err
}

func resetGameEvents(tb testing.TB) {
	tb.Helper()
	ctx := context.Background()
	if _, err := sharedPool.Exec(ctx, `DROP TABLE IF EXISTS game_events`); err != nil {
		tb.Fatalf("drop game_events: %v", err)
	}
	if _, err := sharedPool.Exec(ctx, `CREATE TABLE game_events (
		occurred_at_ms BIGINT PRIMARY KEY,
		player         TEXT NOT NULL,
		kind           TEXT NOT NULL,
		points         INT NOT NULL DEFAULT 0
	)`); err != nil {
		tb.Fatalf("create game_events: %v", err)
	}
	tb.Cleanup(func() {
		sharedPool.Exec(context.Background(), `DROP TABLE IF EXISTS game_events`)
	})
}

func insertGameEvent(tb testing.TB, e gameEvent) {
	tb.Helper()
	if _, err := sharedPool.Exec(context.Background(),
		`INSERT INTO game_events (occurred_at_ms, player, kind, points) VALUES ($1, $2, $3, $4)`,
		e.OccurredAtMillis, e.Player, e.Kind, e.Points,
	); err != nil {
		tb.Fatalf("insert game event: %v", err)
	}
}

// TestStreamProjector_ForeignPostgresTable projects a plain Postgres table that Monotonic never wrote,
// using the Postgres ProjectorBackend so the projection and the resume counter commit together.
func TestStreamProjector_ForeignPostgresTable(t *testing.T) {
	ctx := context.Background()
	backend := resetProjectorState(t)
	resetGameEvents(t)
	resetProjectionTable(t, "player_scores")

	router := monotonic.NewFuncRouter(func(ctx context.Context, tx pgx.Tx, e gameEvent) error {
		if e.Kind != "scored" {
			return nil
		}
		_, err := tx.Exec(ctx,
			`INSERT INTO player_scores (k, n) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET n = player_scores.n + EXCLUDED.n`,
			e.Player, e.Points,
		)
		return err
	}).OnTruncate(func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `TRUNCATE player_scores`)
		return err
	})

	projector, err := monotonic.NewStreamProjector("player-scores", gameEventLogReader{sharedPool}, router, backend, 2)
	if err != nil {
		t.Fatalf("NewStreamProjector: %v", err)
	}

	insertGameEvent(t, gameEvent{OccurredAtMillis: 1_700_000_000_100, Player: "ana", Kind: "scored", Points: 3})
	insertGameEvent(t, gameEvent{OccurredAtMillis: 1_700_000_000_250, Player: "ben", Kind: "scored", Points: 5})
	insertGameEvent(t, gameEvent{OccurredAtMillis: 1_700_000_000_400, Player: "ana", Kind: "joined"})
	insertGameEvent(t, gameEvent{OccurredAtMillis: 1_700_000_000_900, Player: "ana", Kind: "scored", Points: 2})

	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if got := projectedTotal(t, "player_scores"); got != 10 {
		t.Errorf("projected total = %d, want 10", got)
	}
	if got := readProjectorState(t, "player-scores").GlobalCounter; got != 1_700_000_000_900 {
		t.Errorf("resume counter = %d, want 1700000000900", got)
	}

	// The projection is rebuildable: a truncate clears it and replays the whole table.
	if err := projector.RequestTruncate(ctx); err != nil {
		t.Fatalf("RequestTruncate: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain after truncate: %v", err)
	}
	if got := projectedTotal(t, "player_scores"); got != 10 {
		t.Errorf("projected total after rebuild = %d, want 10", got)
	}
}

// TestStreamProjector_ForeignPostgresTableForward covers WithInitialCounterForward over a reader that implements HeadReader.
func TestStreamProjector_ForeignPostgresTableForward(t *testing.T) {
	ctx := context.Background()
	backend := resetProjectorState(t)
	resetGameEvents(t)
	resetProjectionTable(t, "player_scores")

	router := monotonic.NewFuncRouter(func(ctx context.Context, tx pgx.Tx, e gameEvent) error {
		_, err := tx.Exec(ctx,
			`INSERT INTO player_scores (k, n) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET n = player_scores.n + EXCLUDED.n`,
			e.Player, e.Points,
		)
		return err
	})

	insertGameEvent(t, gameEvent{OccurredAtMillis: 100, Player: "ana", Kind: "scored", Points: 50})

	projector, err := monotonic.NewStreamProjector("player-scores", gameEventLogReader{sharedPool}, router, backend, 0,
		monotonic.WithInitialCounterForward(),
	)
	if err != nil {
		t.Fatalf("NewStreamProjector: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	insertGameEvent(t, gameEvent{OccurredAtMillis: 200, Player: "ana", Kind: "scored", Points: 1})
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain after new event: %v", err)
	}
	if got := projectedTotal(t, "player_scores"); got != 1 {
		t.Errorf("projected total = %d, want 1 (history before the head should be skipped)", got)
	}
}

// TestStreamProjector_ForeignPostgresTableZeroBased covers a table whose first counter is 0.
// The Postgres backend must store BeforeFirstCounter for a projector that has applied nothing, and then the table's own counters.
func TestStreamProjector_ForeignPostgresTableZeroBased(t *testing.T) {
	ctx := context.Background()
	backend := resetProjectorState(t)
	resetGameEvents(t)
	resetProjectionTable(t, "player_scores")

	router := monotonic.NewFuncRouter(func(ctx context.Context, tx pgx.Tx, e gameEvent) error {
		_, err := tx.Exec(ctx,
			`INSERT INTO player_scores (k, n) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET n = player_scores.n + EXCLUDED.n`,
			e.Player, e.Points,
		)
		return err
	}).OnTruncate(func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `TRUNCATE player_scores`)
		return err
	})

	projector, err := monotonic.NewStreamProjector("player-scores", gameEventLogReader{sharedPool}, router, backend, 0)
	if err != nil {
		t.Fatalf("NewStreamProjector: %v", err)
	}

	// An update against an empty table creates the state row without applying anything.
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain on empty table: %v", err)
	}
	if got := readProjectorState(t, "player-scores").GlobalCounter; got != monotonic.BeforeFirstCounter {
		t.Errorf("resume counter on empty table = %d, want BeforeFirstCounter", got)
	}

	insertGameEvent(t, gameEvent{OccurredAtMillis: 0, Player: "ana", Kind: "scored", Points: 3})
	insertGameEvent(t, gameEvent{OccurredAtMillis: 1, Player: "ana", Kind: "scored", Points: 4})
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if got := projectedTotal(t, "player_scores"); got != 7 {
		t.Errorf("projected total = %d, want 7 (the event at counter 0 must not be skipped)", got)
	}
	if got := readProjectorState(t, "player-scores").GlobalCounter; got != 1 {
		t.Errorf("resume counter = %d, want 1", got)
	}

	// A truncate enqueued for a projector that has never run must not start it past counter 0 either.
	if err := backend.EnqueueTruncate(ctx, "never-ran"); err != nil {
		t.Fatalf("EnqueueTruncate: %v", err)
	}
	if got := readProjectorState(t, "never-ran").GlobalCounter; got != monotonic.BeforeFirstCounter {
		t.Errorf("never-run projector counter after EnqueueTruncate = %d, want BeforeFirstCounter", got)
	}
}
