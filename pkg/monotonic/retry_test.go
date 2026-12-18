package monotonic

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestConstantBackoff(t *testing.T) {
	backoff := ConstantBackoff(50 * time.Millisecond)

	for i := 0; i < 5; i++ {
		d := backoff(i)
		if d != 50*time.Millisecond {
			t.Errorf("attempt %d: expected 50ms, got %v", i, d)
		}
	}
}

func TestLinearBackoff(t *testing.T) {
	backoff := LinearBackoff(10 * time.Millisecond)

	cases := []struct {
		attempt  int
		expected time.Duration
	}{
		{0, 0},
		{1, 10 * time.Millisecond},
		{2, 20 * time.Millisecond},
		{3, 30 * time.Millisecond},
	}

	for _, tc := range cases {
		d := backoff(tc.attempt)
		if d != tc.expected {
			t.Errorf("attempt %d: expected %v, got %v", tc.attempt, tc.expected, d)
		}
	}
}

func TestExponentialBackoff(t *testing.T) {
	backoff := ExponentialBackoff(10 * time.Millisecond)

	cases := []struct {
		attempt  int
		expected time.Duration
	}{
		{0, 0},                     // first attempt, no wait
		{1, 10 * time.Millisecond}, // 10 * 2^0
		{2, 20 * time.Millisecond}, // 10 * 2^1
		{3, 40 * time.Millisecond}, // 10 * 2^2
		{4, 80 * time.Millisecond}, // 10 * 2^3
	}

	for _, tc := range cases {
		d := backoff(tc.attempt)
		if d != tc.expected {
			t.Errorf("attempt %d: expected %v, got %v", tc.attempt, tc.expected, d)
		}
	}
}

func TestExponentialBackoffNegativeAttempt(t *testing.T) {
	backoff := ExponentialBackoff(10 * time.Millisecond)

	d := backoff(-1)
	if d != 0 {
		t.Errorf("negative attempt: expected 0, got %v", d)
	}
}

func TestRetryWaitForNextAttempt_MaxAttempts(t *testing.T) {
	ctx := context.Background()
	retry := NewRetry(3, ConstantBackoff(0))

	var attempts int
	for attempt := 0; retry.WaitForNextAttempt(ctx, attempt) == nil; attempt++ {
		attempts++
	}

	if attempts != 4 {
		t.Errorf("expected 4 attempts with MaxAttempts=3, got %d", attempts)
	}
}

func TestRetryWaitForNextAttempt_ZeroMaxAttempts(t *testing.T) {
	ctx := context.Background()
	retry := NewRetry(0, ConstantBackoff(0))

	var attempts int
	for attempt := 0; retry.WaitForNextAttempt(ctx, attempt) == nil; attempt++ {
		attempts++
	}

	if attempts != 1 {
		t.Errorf("expected 1 attempt with MaxAttempts=0, got %d", attempts)
	}
}

func TestRetryWaitForNextAttempt_OneMaxAttempt(t *testing.T) {
	ctx := context.Background()
	retry := NewRetry(1, ConstantBackoff(0))

	var attempts int
	for attempt := 0; retry.WaitForNextAttempt(ctx, attempt) == nil; attempt++ {
		attempts++
	}

	if attempts != 2 {
		t.Errorf("expected 2 attempts with MaxAttempts=1, got %d", attempts)
	}
}

func TestRetryWaitForNextAttempt_ReturnsErrMaxAttempts(t *testing.T) {
	ctx := context.Background()
	retry := NewRetry(2, ConstantBackoff(0))

	// Exhaust attempts
	for attempt := 0; retry.WaitForNextAttempt(ctx, attempt) == nil; attempt++ {
	}

	err := retry.WaitForNextAttempt(ctx, 3)
	if !errors.Is(err, ErrMaxAttemptsExceeded) {
		t.Errorf("expected ErrMaxAttemptsExceeded, got %v", err)
	}
}

func TestRetryWaitForNextAttempt_ContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	retry := NewRetry(5, ConstantBackoff(100*time.Millisecond))

	err := retry.WaitForNextAttempt(ctx, 1)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}
}

func TestRetryWaitForNextAttempt_ContextCancelledDuringWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	retry := NewRetry(5, ConstantBackoff(500*time.Millisecond))

	// Cancel after a short delay
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err := retry.WaitForNextAttempt(ctx, 1)
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}
	if elapsed >= 200*time.Millisecond {
		t.Errorf("expected early return on cancel, but waited %v", elapsed)
	}
}

func TestRetryWaitForNextAttempt_ZeroDelayChecksContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	retry := NewRetry(5, ConstantBackoff(0))

	// Even with zero delay, a cancelled context should return an error
	err := retry.WaitForNextAttempt(ctx, 0)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled for zero delay with cancelled ctx, got %v", err)
	}
}

func TestNewSensibleDefaultRetry(t *testing.T) {
	retry := NewSensibleDefaultRetry()

	if retry.MaxAttempts != 5 {
		t.Errorf("expected MaxAttempts=5, got %d", retry.MaxAttempts)
	}
	if retry.Backoff == nil {
		t.Error("expected Backoff to be set")
	}

	// First attempt should have zero delay
	d := retry.Backoff(0)
	if d != 0 {
		t.Errorf("expected 0 delay for attempt 0, got %v", d)
	}

	// Second attempt is the 100ms base, jittered into its upper half.
	d = retry.Backoff(1)
	if d < 50*time.Millisecond || d > 100*time.Millisecond {
		t.Errorf("expected 50ms-100ms for attempt 1, got %v", d)
	}
}

func TestRetry_OnAttemptFiresOncePerAttempt(t *testing.T) {
	ctx := context.Background()
	store := NewInMemoryStore()

	// Pre-seed counter=1 so a fresh aggregate's first append (counter=1) conflicts and forces a retry.
	if err := store.Append(ctx, AggregateEvent{
		AggregateType: "counter",
		AggregateID:   "retry-hook",
		Event:         AcceptedEvent{Event: NewEvent(eventIncremented, incrementedPayload{Amount: 1}), Counter: 1, AcceptedAt: time.Now()},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	c, err := loadCounter(ctx, store, "retry-hook")
	if err != nil {
		t.Fatalf("loadCounter: %v", err)
	}

	// Stale local view of the aggregate: c thinks counter=1, but store also has counter=1.
	// Force a stale state on a fresh aggregate by constructing a base bypassing Hydrate.
	staleBase := &AggregateBase{eventStream: eventStream{ID: c.ID, store: store}}
	stale := &counter{AggregateBase: staleBase}
	staleBase.self = stale

	var attempts []int
	var errsObserved []error
	retry := Retry{
		MaxAttempts: 5,
		Backoff:     ConstantBackoff(0),
		OnAttempt: func(attempt int, err error) {
			attempts = append(attempts, attempt)
			errsObserved = append(errsObserved, err)
		},
	}

	if err := stale.AcceptThenApplyRetryable(ctx, retry, NewEvent(eventIncremented, incrementedPayload{Amount: 1})); err != nil {
		t.Fatalf("AcceptThenApplyRetryable: %v", err)
	}

	if len(attempts) == 0 {
		t.Fatal("OnAttempt should fire at least once")
	}
	// Attempt indexes must be 0,1,2,... contiguously.
	for i, a := range attempts {
		if a != i {
			t.Errorf("attempts[%d] = %d, want %d (must be contiguous from 0)", i, a, i)
		}
	}
	// Last attempt observed must be a success (nil error); all preceding must be non-nil.
	if errsObserved[len(errsObserved)-1] != nil {
		t.Errorf("last OnAttempt err must be nil on success, got %v", errsObserved[len(errsObserved)-1])
	}
	for i := 0; i < len(errsObserved)-1; i++ {
		if errsObserved[i] == nil {
			t.Errorf("intermediate attempt %d should have a non-nil error, got nil", i)
		}
	}
}

func TestRetry_OnAttemptFiresOnceWhenNoRetryNeeded(t *testing.T) {
	ctx := context.Background()
	store := NewInMemoryStore()
	c, _ := loadCounter(ctx, store, "first-try")

	var calls int
	retry := Retry{
		MaxAttempts: 5,
		Backoff:     ConstantBackoff(0),
		OnAttempt:   func(attempt int, err error) { calls++ },
	}

	if err := c.AcceptThenApplyRetryable(ctx, retry, NewEvent(eventIncremented, incrementedPayload{Amount: 1})); err != nil {
		t.Fatalf("AcceptThenApplyRetryable: %v", err)
	}
	if calls != 1 {
		t.Errorf("OnAttempt should fire exactly once on first-try success, got %d", calls)
	}
}

func TestErrMaxAttemptsExceeded(t *testing.T) {
	err := ErrMaxAttemptsExceeded

	expected := "maximum retry attempts exceeded"
	if err.Error() != expected {
		t.Errorf("expected %q, got %q", expected, err.Error())
	}
}

func TestRetryPlateauedBackoff_ClampsAtMaxAttempts(t *testing.T) {
	r := NewRetry(3, LinearBackoff(10*time.Millisecond))

	cases := []struct {
		attempt  int
		expected time.Duration
	}{
		{1, 10 * time.Millisecond},
		{2, 20 * time.Millisecond},
		{3, 30 * time.Millisecond},
		// Past MaxAttempts the wait stops growing rather than climbing forever.
		{4, 30 * time.Millisecond},
		{100, 30 * time.Millisecond},
	}
	for _, tc := range cases {
		if got := r.PlateauedBackoff(tc.attempt); got != tc.expected {
			t.Errorf("PlateauedBackoff(%d) = %v, want %v", tc.attempt, got, tc.expected)
		}
	}
}

// TestRetryPlateauedBackoff_KeepsExponentialInRange is the reason the plateau exists: an unclamped
// exponential overflows the int64 behind a time.Duration and comes back negative, which a waiting
// caller would read as "do not wait" and turn into a busy loop.
func TestRetryPlateauedBackoff_KeepsExponentialInRange(t *testing.T) {
	backoff := ExponentialBackoff(100 * time.Millisecond)
	if raw := backoff(80); raw > 0 {
		t.Fatalf("expected an unclamped exponential at attempt 80 to overflow, got %v", raw)
	}

	r := NewRetry(10, backoff)
	got := r.PlateauedBackoff(80)
	if got <= 0 {
		t.Errorf("PlateauedBackoff(80) = %v, want a positive plateaued wait", got)
	}
	if want := r.PlateauedBackoff(10); got != want {
		t.Errorf("PlateauedBackoff(80) = %v, want the MaxAttempts wait %v", got, want)
	}
}

func TestRetryPlateauedBackoff_FloorsAtFirstAttempt(t *testing.T) {
	r := NewRetry(5, ExponentialBackoff(10*time.Millisecond))

	// ExponentialBackoff returns 0 for attempt <= 0 so a first try can run immediately. Inside a
	// retry loop that would mean no wait at all, so the counter floors at 1.
	for _, attempt := range []int{0, -1, -100} {
		if got := r.PlateauedBackoff(attempt); got != 10*time.Millisecond {
			t.Errorf("PlateauedBackoff(%d) = %v, want the first-step wait 10ms", attempt, got)
		}
	}
}

func TestRetryPlateauedBackoff_ZeroMaxAttemptsStillWaits(t *testing.T) {
	// A Retry built without MaxAttempts must not degenerate into a zero wait.
	r := &Retry{Backoff: ExponentialBackoff(10 * time.Millisecond)}
	if got := r.PlateauedBackoff(7); got != 10*time.Millisecond {
		t.Errorf("PlateauedBackoff(7) with MaxAttempts 0 = %v, want 10ms", got)
	}
}

func TestRetryWaitForNextAttemptIndefinitely_NeverExceedsMaxAttempts(t *testing.T) {
	r := NewRetry(2, ConstantBackoff(time.Millisecond))

	// WaitForNextAttempt gives up here; the indefinite variant must not.
	if err := r.WaitForNextAttempt(context.Background(), 5); !errors.Is(err, ErrMaxAttemptsExceeded) {
		t.Fatalf("WaitForNextAttempt(5) = %v, want ErrMaxAttemptsExceeded", err)
	}
	for _, attempt := range []int{1, 2, 5, 1000} {
		if err := r.WaitForNextAttemptIndefinitely(context.Background(), attempt); err != nil {
			t.Errorf("WaitForNextAttemptIndefinitely(%d) = %v, want nil", attempt, err)
		}
	}
}

func TestRetryWaitForNextAttemptIndefinitely_ContextCancelledDuringWait(t *testing.T) {
	r := NewRetry(3, ConstantBackoff(time.Hour))

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	if err := r.WaitForNextAttemptIndefinitely(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Errorf("WaitForNextAttemptIndefinitely = %v, want context.Canceled", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("waited %v after cancellation, should have returned promptly", elapsed)
	}
}

func TestRetryWaitForNextAttemptIndefinitely_ZeroDelayChecksContext(t *testing.T) {
	r := NewRetry(3, ConstantBackoff(0))

	if err := r.WaitForNextAttemptIndefinitely(context.Background(), 1); err != nil {
		t.Errorf("zero delay on a live context = %v, want nil", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.WaitForNextAttemptIndefinitely(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Errorf("zero delay on a cancelled context = %v, want context.Canceled", err)
	}
}

func TestWithJitter_StaysWithinUpperHalf(t *testing.T) {
	backoff := WithJitter(ExponentialBackoff(10 * time.Millisecond))

	for attempt := 1; attempt <= 8; attempt++ {
		full := ExponentialBackoff(10 * time.Millisecond)(attempt)
		for range 200 {
			got := backoff(attempt)
			if got < full-full/2 || got > full {
				t.Fatalf("attempt %d: jittered wait %v outside [%v, %v]", attempt, got, full-full/2, full)
			}
		}
	}
}

func TestWithJitter_Varies(t *testing.T) {
	backoff := WithJitter(ConstantBackoff(100 * time.Millisecond))

	// 100 draws from a 50ms-wide range all landing on the same nanosecond would mean no jitter is being applied.
	first := backoff(1)
	for range 100 {
		if backoff(1) != first {
			return
		}
	}
	t.Errorf("100 jittered waits were all %v, want them spread out", first)
}

func TestWithJitter_NonPositivePassesThrough(t *testing.T) {
	// ExponentialBackoff returns 0 for the first attempt so it runs immediately, and jitter must not delay it.
	if got := WithJitter(ExponentialBackoff(10 * time.Millisecond))(0); got != 0 {
		t.Errorf("first attempt wait = %v, want 0", got)
	}
	if got := WithJitter(ConstantBackoff(-time.Second))(1); got != -time.Second {
		t.Errorf("negative wait = %v, want it unchanged", got)
	}
	// One nanosecond has no room to jitter, and must not panic in the random draw.
	if got := WithJitter(ConstantBackoff(time.Nanosecond))(1); got != time.Nanosecond {
		t.Errorf("1ns wait = %v, want 1ns", got)
	}
}

func TestDefaultBackoffsAreJittered(t *testing.T) {
	for name, retry := range map[string]*Retry{
		"NewSensibleDefaultRetry":  NewSensibleDefaultRetry(),
		"DefaultDriveErrorBackoff": DefaultDriveErrorBackoff(),
	} {
		first := retry.Backoff(3)
		varied := false
		for range 100 {
			if retry.Backoff(3) != first {
				varied = true
				break
			}
		}
		if !varied {
			t.Errorf("%s: backoff returned %v every time, want jitter", name, first)
		}
	}
}
