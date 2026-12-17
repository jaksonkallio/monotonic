package monotonic_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/jaksonkallio/monotonic/pkg/monotonic"
)

// gameEvent stands in for an event from a stream Monotonic did not write, such as a game's own event table.
// Its cursor is the unix-millis time the event happened, which the test keeps unique and increasing.
type gameEvent struct {
	OccurredAtMillis int64
	Player           string
	Kind             string
	Points           int
}

func (e gameEvent) ProjectorCounter() int64 { return e.OccurredAtMillis }

// sliceLogReader is an EventLogReader over an in-memory slice, kept sorted by counter. It deliberately has no MaxCounter method.
type sliceLogReader struct {
	mu     sync.Mutex
	events []gameEvent
}

func (s *sliceLogReader) add(events ...gameEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, events...)
}

// LoadEvents ignores the projector's transaction, since the slice is not in the projection's store.
func (s *sliceLogReader) LoadEvents(_ context.Context, _ scoreTx, afterCounter int64, limit int) ([]gameEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []gameEvent
	for _, e := range s.events {
		if e.OccurredAtMillis <= afterCounter {
			continue
		}
		out = append(out, e)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

// headSliceLogReader adds HeadReader to sliceLogReader, which is what WithInitialCounterForward needs.
type headSliceLogReader struct{ *sliceLogReader }

func (s headSliceLogReader) MaxCounter(context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.events) == 0 {
		// Below any counter, including a first counter of 0.
		return monotonic.BeforeFirstCounter, nil
	}
	return s.events[len(s.events)-1].OccurredAtMillis, nil
}

type scoreTx = *monotonic.InMemoryProjectionTx[int]

// scoreRouter totals points per player, counting only "scored" events.
func scoreRouter() *monotonic.FuncRouter[scoreTx, gameEvent] {
	return monotonic.NewFuncRouter(func(_ context.Context, tx scoreTx, e gameEvent) error {
		if e.Kind != "scored" {
			return nil
		}
		total, _ := tx.Get(e.Player)
		tx.Set(e.Player, total+e.Points)
		return nil
	}).OnTruncate(func(_ context.Context, tx scoreTx) error {
		tx.Clear()
		return nil
	})
}

func TestStreamProjector_ProjectsNonMonotonicStream(t *testing.T) {
	ctx := context.Background()
	reader := &sliceLogReader{}
	reader.add(
		gameEvent{OccurredAtMillis: 1_700_000_000_100, Player: "ana", Kind: "scored", Points: 3},
		gameEvent{OccurredAtMillis: 1_700_000_000_250, Player: "ben", Kind: "scored", Points: 5},
		gameEvent{OccurredAtMillis: 1_700_000_000_400, Player: "ana", Kind: "joined"},
		gameEvent{OccurredAtMillis: 1_700_000_000_900, Player: "ana", Kind: "scored", Points: 2},
	)
	projection := monotonic.NewInMemoryProjection[int]()

	// A batch size smaller than the stream makes Drain cross several Updates.
	projector, err := monotonic.NewStreamProjector("game-scores", reader, scoreRouter(), projection, 2)
	if err != nil {
		t.Fatalf("NewStreamProjector: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	assertScore(t, projection, "ana", 5)
	assertScore(t, projection, "ben", 5)
	if got := projection.State("game-scores").GlobalCounter; got != 1_700_000_000_900 {
		t.Errorf("resume counter = %d, want 1700000000900", got)
	}

	// New events are picked up from where the projector left off.
	reader.add(gameEvent{OccurredAtMillis: 1_700_000_001_000, Player: "ben", Kind: "scored", Points: 1})
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain after new event: %v", err)
	}
	assertScore(t, projection, "ben", 6)
}

func TestStreamProjector_TruncateRebuilds(t *testing.T) {
	ctx := context.Background()
	reader := &sliceLogReader{}
	reader.add(
		gameEvent{OccurredAtMillis: 10, Player: "ana", Kind: "scored", Points: 3},
		gameEvent{OccurredAtMillis: 20, Player: "ana", Kind: "scored", Points: 4},
	)
	projection := monotonic.NewInMemoryProjection[int]()
	projector, err := monotonic.NewStreamProjector("game-scores", reader, scoreRouter(), projection, 0)
	if err != nil {
		t.Fatalf("NewStreamProjector: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	if err := projector.RequestTruncate(ctx); err != nil {
		t.Fatalf("RequestTruncate: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain after truncate: %v", err)
	}

	// A rebuild that did not clear first would double-count to 14.
	assertScore(t, projection, "ana", 7)
}

func TestStreamProjector_ForwardRequiresHeadReader(t *testing.T) {
	_, err := monotonic.NewStreamProjector("game-scores", &sliceLogReader{}, scoreRouter(), monotonic.NewInMemoryProjection[int](), 0,
		monotonic.WithInitialCounterForward(),
	)
	if !errors.Is(err, monotonic.ErrHeadReaderRequired) {
		t.Fatalf("NewStreamProjector err = %v, want ErrHeadReaderRequired", err)
	}
}

func TestStreamProjector_ForwardWithHeadReaderSkipsHistory(t *testing.T) {
	ctx := context.Background()
	inner := &sliceLogReader{}
	inner.add(gameEvent{OccurredAtMillis: 10, Player: "ana", Kind: "scored", Points: 100})
	projection := monotonic.NewInMemoryProjection[int]()

	projector, err := monotonic.NewStreamProjector("game-scores", headSliceLogReader{inner}, scoreRouter(), projection, 0,
		monotonic.WithInitialCounterForward(),
	)
	if err != nil {
		t.Fatalf("NewStreamProjector: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	inner.add(gameEvent{OccurredAtMillis: 20, Player: "ana", Kind: "scored", Points: 1})
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain after new event: %v", err)
	}

	assertScore(t, projection, "ana", 1)
}

func TestStreamProjector_RejectsOutOfOrderReader(t *testing.T) {
	ctx := context.Background()
	reader := &sliceLogReader{}
	// A reader that breaks the ordering contract within one batch.
	reader.add(
		gameEvent{OccurredAtMillis: 20, Player: "ana", Kind: "scored", Points: 1},
		gameEvent{OccurredAtMillis: 15, Player: "ana", Kind: "scored", Points: 1},
	)
	projection := monotonic.NewInMemoryProjection[int]()
	projector, err := monotonic.NewStreamProjector("game-scores", reader, scoreRouter(), projection, 0)
	if err != nil {
		t.Fatalf("NewStreamProjector: %v", err)
	}

	_, err = projector.Update(ctx)
	if err == nil || !strings.Contains(err.Error(), "out of order") {
		t.Fatalf("Update err = %v, want out of order error", err)
	}
	// The batch rolled back, so nothing was applied and the cursor did not move.
	if _, ok := projection.Get("ana"); ok {
		t.Errorf("projection has a row after a rolled-back batch")
	}
	if got := projection.State("game-scores").GlobalCounter; got != monotonic.BeforeFirstCounter {
		t.Errorf("resume counter = %d, want BeforeFirstCounter", got)
	}
}

func TestStreamProjector_RejectsNilReaderAndRouter(t *testing.T) {
	projection := monotonic.NewInMemoryProjection[int]()
	if _, err := monotonic.NewStreamProjector[scoreTx, gameEvent]("p", nil, scoreRouter(), projection, 0); err == nil {
		t.Error("nil reader: want error")
	}
	if _, err := monotonic.NewStreamProjector[scoreTx, gameEvent]("p", &sliceLogReader{}, nil, projection, 0); err == nil {
		t.Error("nil router: want error")
	}
}

// TestStreamProjector_ZeroBasedLog covers a log whose first counter is 0, like a Kafka partition offset.
// The cursor must start below 0 so that first event is read, and must then hold the log's own offsets with no translation.
func TestStreamProjector_ZeroBasedLog(t *testing.T) {
	ctx := context.Background()
	reader := &sliceLogReader{}
	reader.add(
		gameEvent{OccurredAtMillis: 0, Player: "ana", Kind: "scored", Points: 3},
		gameEvent{OccurredAtMillis: 1, Player: "ana", Kind: "scored", Points: 4},
		gameEvent{OccurredAtMillis: 2, Player: "ben", Kind: "scored", Points: 5},
	)
	projection := monotonic.NewInMemoryProjection[int]()
	projector, err := monotonic.NewStreamProjector("game-scores", reader, scoreRouter(), projection, 0)
	if err != nil {
		t.Fatalf("NewStreamProjector: %v", err)
	}

	if got := projection.State("game-scores").GlobalCounter; got != monotonic.BeforeFirstCounter {
		t.Errorf("resume counter before any update = %d, want BeforeFirstCounter", got)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	assertScore(t, projection, "ana", 7)
	assertScore(t, projection, "ben", 5)
	if got := projection.State("game-scores").GlobalCounter; got != 2 {
		t.Errorf("resume counter = %d, want 2, the last offset in the log's own numbering", got)
	}

	// A rebuild rewinds below 0 again, so offset 0 is replayed rather than skipped.
	if err := projector.RequestTruncate(ctx); err != nil {
		t.Fatalf("RequestTruncate: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain after truncate: %v", err)
	}
	assertScore(t, projection, "ana", 7)
}

// TestStreamProjector_ForwardOnEmptyZeroBasedLog covers a head lookup on an empty zero-based log.
// The head must come back below 0, because reporting 0 would make the projector skip the first event when it arrives.
func TestStreamProjector_ForwardOnEmptyZeroBasedLog(t *testing.T) {
	ctx := context.Background()
	inner := &sliceLogReader{}
	projection := monotonic.NewInMemoryProjection[int]()
	projector, err := monotonic.NewStreamProjector("game-scores", headSliceLogReader{inner}, scoreRouter(), projection, 0,
		monotonic.WithInitialCounterForward(),
	)
	if err != nil {
		t.Fatalf("NewStreamProjector: %v", err)
	}
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	inner.add(gameEvent{OccurredAtMillis: 0, Player: "ana", Kind: "scored", Points: 1})
	if err := projector.Drain(ctx); err != nil {
		t.Fatalf("Drain after first event: %v", err)
	}
	assertScore(t, projection, "ana", 1)
}

// headLogReader reports a fixed head, to exercise the projector's validation of it.
type headLogReader struct {
	*sliceLogReader
	head int64
}

func (r headLogReader) MaxCounter(context.Context) (int64, error) { return r.head, nil }

func TestStreamProjector_RejectsHeadBelowStart(t *testing.T) {
	projector, err := monotonic.NewStreamProjector("game-scores", headLogReader{&sliceLogReader{}, monotonic.BeforeFirstCounter - 1}, scoreRouter(), monotonic.NewInMemoryProjection[int](), 0,
		monotonic.WithInitialCounterForward(),
	)
	if err != nil {
		t.Fatalf("NewStreamProjector: %v", err)
	}
	if _, err := projector.Update(context.Background()); err == nil {
		t.Error("Update with a head below BeforeFirstCounter returned no error, want one")
	}
}

func assertScore(t *testing.T, projection *monotonic.InMemoryProjection[int], player string, want int) {
	t.Helper()
	got, ok := projection.Get(player)
	if !ok {
		t.Fatalf("no score for %q", player)
	}
	if got != want {
		t.Errorf("score for %q = %d, want %d", player, got, want)
	}
}
