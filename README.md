<p align="center">
  <img src="./docs/logo.png" alt="Monotonic" />
</p>

A lightweight event-sourcing framework for Go with aggregates and projections. It's designed for small-to-medium throughput projects that want the benefits of event sourcing without the complexity of dedicated orchestration components.

⚠️ Warning! This project is a deep work-in-progress currently. The interface is liable to change unexpectedly at any time and there are almost certainly bugs to fix!

Terms like stream, log, store, and cursor each have one specific meaning in Monotonic; see [CONTRIBUTING.md](CONTRIBUTING.md#terminology).

## Example
_Note: this entire README file is human-written! No AI._

First off, what is **event sourcing**? The quick answer is "a system that derives state from past events". In most traditional applications, you are storing the current state of the system, probably in some sort of database. If you were running a bank software, this might look like storing a table of current balances somewhere, with a column for the account number and another column for the current balance. As transactions occur, you might be incrementing or decrementing this value. The event sourcing approach flips this on its head, by instead just tracking the **historic immutable events** of what has already happened, and deriving the current state from that. An event sourced bank software would just store records of transactions, then at any time we can **project** the current balance from all of the deposits and withdrawals that occurred for an account. The "current balance" of an account becomes just a passive result of all of the events that have happened previously, rather than an explicit value our software increments or decrements.

An **aggregate** is a single compartmentalized entity within an event sourcing system that has the ability to enforce invariants within it. Monotonic uses an "aggregate type" + "aggregate ID" namespacing approach to make it easy to give specific aggregates a string key. Here's what an appended event for Alice's `account` aggregate might look like:

```json
{
	"AggregateType": "account",
	"AggregateID": "alice",
	"Event": {
		"Type": "funds-withdrawn",
		"Payload": {
			"Amount": 100
		},
		"AcceptedAt": "2026-05-11T08:39:00Z",
		"Counter": 12,
		"GlobalCounter": 1083
	}
}
```

Importantly, you'll notice that there is a `Counter` value on the event. Counters are critical to event sourcing systems, so important in fact that they're the reason this project is called "Monotonic"! All events are assigned a dense, strictly-increasing counter integer at append-time. This allows us to enforce business invariants using optimistic concurrency, we can assert that a new event may be appended based on its counter value within the aggregate. If two instances try to append an event with the same counter at the exact same time, exactly one will succeed and the other will fail. The solution is often just to immediately retry the business logic operation. As a user of the framework, you wouldn't have to worry about counters beyond what they provide to you: concurrent-safe business logic enforcement. Whether you have 1x or 200x running instances with Monotonic appending events, you don't have to worry about any distributed coordination because the framework handles it for you.

Aggregate implementations for your business logic are usually just plain Go structs with an embedded `AggregateBase`. Monotonic uses the approach of separating new-event invariant enforcement and applying historic immutable events as two different methods: `ShouldAccept` and `Apply`. You'll see more about this in the example.

Event sourcing is generally coupled to the idea of CQRS, which stands for **command query read separation**. This principle is that we should be modeling the "command" (write) side of our domain logic differently than our "read" side of the domain logic, where the read side is often inextricably tied to the presentation layer of the application. If you've ever built medium/high complexity software, you'll recognize this frustration of trying to make your domain logic layer also work as a good read layer (e.g. ORMs). CQRS is freeing because we can just admit that modifying domain objects and reading information about domain objects are totally different concerns right from the get-go.

A common pattern for event-sourced applications is to have a domain layer that exclusively handles the implementation of business logic **invariants** (invariants are business logic rules that would prevent new events from being appended), basically, the "command" side of CQRS. Then, completely separately, you can build out **projections** which are (often tabular) data structures that simply react to these events that have happened, building up the projected state that will be shown in the application's presentation-layer.

Now that we have some of the basics down, let's look at a practical code example! There are tons of event sourcing frameworks out there with varying degrees of complexity tradeoffs, but of course since this is the Monotonic framework repo, we'll be using that for our example.

```go
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	m "github.com/jaksonkallio/monotonic/pkg/monotonic"
)

func main() {
	// Store is where the actual events are stored, there's an in-memory store for testing/experimenting, and a Postgres one for production.
	// You can implement your own store, see the section below.
	store := m.NewInMemoryStore()
	ctx := context.TODO()

	// "Hydrate" function replays all events for an aggregate from the store into an in-memory representation needed to enforce invariants.
	// The implementer usually wraps `Hydrate` functions into simpler function of their own like `HydrateAccount`.
	// Your aggregate structs are just normal Go structs with an embedded `AggregateBase` provided by Monotonic.
	account, _ := m.Hydrate(ctx, store, "account", "alice", func(base *m.AggregateBase) *Account {
		return &Account{AggregateBase: base}
	})

	// Accept and apply some domain events.
	// These business operations are globally concurrent-safe, business logic invariants are enforced in a strict order.
	account.AcceptThenApply(ctx, m.NewEvent("account-opened", AccountOpened{HolderName: "Alice"}))
	account.AcceptThenApply(ctx, m.NewEvent("funds-deposited", FundsMoved{Amount: 100}))
	account.AcceptThenApply(ctx, m.NewEvent("funds-withdrawn", FundsMoved{Amount: 30}))
	fmt.Println(account.HolderName) // Alice
	fmt.Println(account.Balance)    // 70

	// Rehydrate account from the store, state is consistent after being replayed from all appended events.
	fresh, _ := m.Hydrate(ctx, store, "account", "alice", func(base *m.AggregateBase) *Account {
		return &Account{AggregateBase: base}
	})
	fmt.Println(fresh.HolderName) // Alice
	fmt.Println(fresh.Balance)    // 70

	// Close the account, this sets the closed flag and drains the balance to zero.
	fresh.AcceptThenApply(ctx, m.NewEvent[any]("account-closed", nil))
	fmt.Println(fresh.Balance) // 0
	fmt.Println(fresh.Closed)  // true

	// Open additional accounts to illustrate a projection with multiple rows.
	bob, _ := m.Hydrate(ctx, store, "account", "bob", func(base *m.AggregateBase) *Account {
		return &Account{AggregateBase: base}
	})
	bob.AcceptThenApply(ctx, m.NewEvent("account-opened", AccountOpened{HolderName: "Bob"}))
	bob.AcceptThenApply(ctx, m.NewEvent("funds-deposited", FundsMoved{Amount: 200}))
	carol, _ := m.Hydrate(ctx, store, "account", "carol", func(base *m.AggregateBase) *Account {
		return &Account{AggregateBase: base}
	})
	carol.AcceptThenApply(ctx, m.NewEvent("account-opened", AccountOpened{HolderName: "Carol"}))
	carol.AcceptThenApply(ctx, m.NewEvent("funds-deposited", FundsMoved{Amount: 50}))

	// `AcceptThenApply` is just a convenience method, you can also manually do `Accept` and `Apply` steps separately.
	// This allows you to accept+apply events atomically in a batch across multiple different aggregates.
	// Either both events in the batch succeed, or both events are rejected.
	transferWithdraw, _ := bob.Accept(ctx, m.NewEvent("funds-withdrawn", FundsMoved{Amount: 25, Memo: "transferred to carol" }))
	transferDeposit, _ := carol.Accept(ctx, m.NewEvent("funds-deposited", FundsMoved{Amount: 25, Memo: "transferred from bob" }))
	store.Append(ctx,
		m.AggregateEvent{AggregateType: bob.ID.Type, AggregateID: bob.ID.ID, Event: transferWithdraw[0]},
		m.AggregateEvent{AggregateType: carol.ID.Type, AggregateID: carol.ID.ID, Event: transferDeposit[0]},
	)

	// Build a per-account projection of holder and balance, then catch up on every event in the store.
	// Projections need a projection store... here we're using an in-memory projection, but production typically would use the Postgres projection store.
	summaries := m.NewInMemoryProjection[AccountSummary]()
	projector, _ := m.NewProjector("account-summary", store, NewAccountSummaryDispatch(), summaries, 0)
	projector.Update(ctx)

	// | key   | HolderName | Balance | Closed |
	// |-------|------------|---------|--------|
	// | alice | Alice      | 0       | true   |
	// | bob   | Bob        | 175     | false  |
	// | carol | Carol      | 75      | false  |
	for key, summary := range summaries.All() {
		fmt.Printf("%s: %+v\n", key, summary)
	}
}

// Account aggregate representing a bank account.
type Account struct {
	*m.AggregateBase
	HolderName string
	Balance    int64
	Opened     bool
	Closed     bool
}

// Apply replays a persisted event onto the aggregate's state.
func (a *Account) Apply(event m.AcceptedEvent) {
	switch event.Type {
	case "account-opened":
		if p, err := m.ParsePayload[AccountOpened](event); err == nil {
			a.HolderName = p.HolderName
			a.Opened = true
		}
	case "funds-deposited":
		if p, err := m.ParsePayload[FundsMoved](event); err == nil {
			a.Balance += p.Amount
		}
	case "funds-withdrawn":
		if p, err := m.ParsePayload[FundsMoved](event); err == nil {
			a.Balance -= p.Amount
		}
	case "account-closed":
		a.Balance = 0
		a.Closed = true
	}
}

// ShouldAccept enforces business invariants before an event is persisted.
func (a *Account) ShouldAccept(event m.Event) error {
	switch event.Type {
	case "account-opened":
		if a.Opened {
			return errors.New("account is already opened")
		}
		var p AccountOpened
		if err := json.Unmarshal(event.Payload, &p); err != nil {
			return err
		}
		if p.HolderName == "" {
			return errors.New("holder name is required")
		}
	case "funds-deposited", "funds-withdrawn":
		if !a.Opened {
			return errors.New("account is not opened")
		}
		if a.Closed {
			return errors.New("account is closed")
		}
		var p FundsMoved
		if err := json.Unmarshal(event.Payload, &p); err != nil {
			return err
		}
		if p.Amount <= 0 {
			return errors.New("amount must be positive")
		}
		if event.Type == "funds-withdrawn" && a.Balance < p.Amount {
			return errors.New("insufficient funds")
		}
	case "account-closed":
		if !a.Opened {
			return errors.New("account is not opened")
		}
		if a.Closed {
			return errors.New("account is already closed")
		}
	}
	return nil
}

type AccountOpened struct {
	HolderName string `json:"holderName"`
}

type FundsMoved struct {
	Amount int64  `json:"amount"`
	Memo   string `json:"memo"`
}

// AccountSummary is a per-account projection row exposing holder, balance, and closed state.
type AccountSummary struct {
	HolderName string
	Balance    int64
	Closed     bool
}

// NewAccountSummaryDispatch builds a dispatch that routes each account event type to a projection handler.
func NewAccountSummaryDispatch() *m.Dispatch[*m.InMemoryProjectionTx[AccountSummary]] {
	return m.NewDispatch[*m.InMemoryProjectionTx[AccountSummary]]().
		On("account", "account-opened", applyAccountOpened).
		On("account", "funds-deposited", applyFundsDeposited).
		On("account", "funds-withdrawn", applyFundsWithdrawn).
		On("account", "account-closed", applyAccountClosed)
}

func applyAccountOpened(ctx context.Context, tx *m.InMemoryProjectionTx[AccountSummary], event m.AggregateEvent) error {
	p, err := m.ParsePayload[AccountOpened](event.Event)
	if err != nil {
		return err
	}
	tx.Set(event.AggregateID, AccountSummary{HolderName: p.HolderName})
	return nil
}

func applyFundsDeposited(ctx context.Context, tx *m.InMemoryProjectionTx[AccountSummary], event m.AggregateEvent) error {
	p, err := m.ParsePayload[FundsMoved](event.Event)
	if err != nil {
		return err
	}
	summary, _ := tx.Get(event.AggregateID)
	summary.Balance += p.Amount
	tx.Set(event.AggregateID, summary)
	return nil
}

func applyFundsWithdrawn(ctx context.Context, tx *m.InMemoryProjectionTx[AccountSummary], event m.AggregateEvent) error {
	p, err := m.ParsePayload[FundsMoved](event.Event)
	if err != nil {
		return err
	}
	summary, _ := tx.Get(event.AggregateID)
	summary.Balance -= p.Amount
	tx.Set(event.AggregateID, summary)
	return nil
}

func applyAccountClosed(ctx context.Context, tx *m.InMemoryProjectionTx[AccountSummary], event m.AggregateEvent) error {
	summary, _ := tx.Get(event.AggregateID)
	summary.Balance = 0
	summary.Closed = true
	tx.Set(event.AggregateID, summary)
	return nil
}
```

## Store Implementations and Global Counters

The `Store` interface is made of two halves: `AggregateStore`, the per-aggregate reads and appends that aggregates use, and `GlobalLog`, the global log that projectors read. `Hydrate` takes an `AggregateStore` and `NewProjector` takes a `GlobalLog`, and any `Store` is both.

You can implement your own store as long as the store is capable of enforcing:
- Per-aggregate atomic read-then-insert of dense counters.
- Assigning the next per-aggregate counter itself for `AppendNext`, without ever handing two writers the same counter.
- Committing global counter values in an order that matches visibility order of the global counters. That is, once a reader can see counter N, nothing below N may become visible later.
- Global counters are strictly increasing (gaps are okay for global counters).

The reason for this is that projectors (or any event log reader) will need to be able to poll for new events from the event log via `global_counter > $n`. Visibility order must match actual global counter order. This strict visibility = actual order is a guarantee we provide to event log readers so that they can poll for new events with a cursor safely.

Gaps in the global counter are acceptable. Gaps can happen when event batches are rolled back due to optimistic concurrency rejections.

SQL database auto-increment implementations (such as Postgres BIGSERIAL, MySQL AUTO_INCREMENT, SQLite AUTOINCREMENT) typically do NOT satisfy these requirements on their own, because the value is determined at call time, but commit time is what determines visibility of the values. These auto-increment implementations can be used as long as the commit ordering is enforced by some other mechanism.

Without this, the failure case example would be:
1. Tx A adds event with global counter 100
2. Tx B adds event with global counter 101
3. Tx B commits
4. Event log reader polling from cursor `global_counter > 99` would only get back event with global counter 101.
5. Event log reader sets its new cursor to the latest event it saw, global counter 101.
6. Tx A commits
7. Event log readers permanently skipped event with global counter 100, never having been read.

## Appending Without an Aggregate

If you don't have any invariants to enforce and just want to use Monotonic as an append-only log store, that's possible by directly calling `AppendNext` (or `AppendNextTx` with Postgres store implementation) on the `Store`. This avoids the hydration step at the cost of invariant enforcement and optimistic concurrency controls. `AppendNext` batches are atomic and can span several aggregates. The events are ordinary Monotonic events.

```go
stored, err := store.AppendNext(ctx,
	m.PendingEvent{AggregateType: "match", AggregateID: "m1", Event: m.NewEvent("scored", Scored{Player: "ana", Points: 3})},
	m.PendingEvent{AggregateType: "match", AggregateID: "m2", Event: m.NewEvent("scored", Scored{Player: "ben", Points: 5})},
)
```

## Projecting Foreign Event Logs

The projector doesn't need a Monotonic `Store`. `NewLogProjector` takes any `EventLogReader[Tx, E]`, so you can use Monotonic only for its projector capability. Useful for projecting over an arbitrary event log, such as a Postgres table.

```go
// Your own event type. The only requirement is a cursor: non-negative, unique, and increasing in the order events are returned.
type GameEvent struct {
	OccurredAtMillis int64
	Player           string
	Points           int
}

func (e GameEvent) ProjectorCounter() int64 { return e.OccurredAtMillis }

// GameEventLogReader implements m.EventLogReader[pgx.Tx, GameEvent].
// tx is the projector's transaction; game_events is in the same database, so read through it.
func (s GameEventLogReader) LoadEvents(ctx context.Context, tx pgx.Tx, afterCounter int64, limit int) ([]GameEvent, error) {
	// tx.Query(ctx, `SELECT ... FROM game_events WHERE occurred_at_ms > $1 ORDER BY occurred_at_ms LIMIT $2`, afterCounter, limit)
}

// Router is what "handles" log events into projection changes.
router := m.NewFuncRouter(func(ctx context.Context, tx pgx.Tx, e GameEvent) error {
	_, err := tx.Exec(ctx, `INSERT INTO scores ... ON CONFLICT ... DO UPDATE ...`, e.Player, e.Points)
	return err
}).OnTruncate(func(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `TRUNCATE scores`)
	return err
})

projector, err := m.NewLogProjector("player-scores", GameEventLogReader{pool}, router, pgstore.NewProjectionStore(pool), 0)
```

Everything else works the same way: `Drain`, `Drive`, `RequestTruncate` to rebuild, and Prometheus metrics. A reader over a foreign log must keep the same visibility rule as a Monotonic store (see above): once an event with counter `N` can be read, no event with a lower counter may appear later. If an event with a lower counter did appear later, it would be permanently skipped by the projector unless it is truncated and replayed from scratch.

`LoadEvents` is handed the projector's open transaction. If your log is in the same database as your projection, read through `tx` like the example does. `Update` holds a connection for that transaction while it loads events, so a reader that takes a second connection from the same pool can deadlock once as many projectors are updating as the pool has connections. If your log lives somewhere else, such as Kafka, ignore `tx`. `NewProjector` reads through the transaction automatically with the Postgres store and projector projection store, which assumes they're on the same database.

Counters can start at 0 or 1, so a zero-based log like a Kafka partition needs no translation. A new projector starts at `BeforeFirstCounter` (-1), and its stored counter is always the last counter it applied, in the log's own numbering. If the reader implements `HeadReader` for `WithInitialCounterForward`, an empty zero-based log must report `BeforeFirstCounter` as its head rather than 0, or the first event will be skipped.

## Benchmarks

TL;DR about scalability of Monotonic: Under realistic load, projection lag stays in the single-digit-millisecond range and optimistic concurrency retries are cheap and bounded. A single Postgres instance handles low thousands of events per second, bounded primarily by global event ordering.

Two common concerns with scalability of event sourced systems is whether the optimistic concurrency will kill throughput under contention, and also the staleness of projections reacting to a high-volume event stream. Here are some benchmarks to test these scenarios and provide some real numbers. These were collected on a MacBook Pro M1 against an in-memory store to isolate just the frameworks itself, Postgres store figures would be higher (there are also Postgres benchmarks in `tests/postgres`). This is just the benchmark of one single machine, try running them yourself with `make bench`!

### Projection Lag Under Sustained Writes

In this benchmark, a rate-limited writer runs alongside a projector to measure two kinds of lag:
- **Wall**: is how long an individual event waited between being accepted in the store and being applied to the projection. This is the experience an end user would see in the application between "doing something" and the presentation layer updating with that new information.
- **Events Behind**: is the backlog size, essentially how many events have been accepted but not yet applied by the projector.

| Write rate   | Poll interval | p99 wall lag | p99 backlog |
|--------------|---------------|--------------|-------------|
| 1000 e/s     | 10ms          | 10ms         | 10 events   |
| 5000 e/s     | 10ms          | 10ms         | 49 events   |
| 5000 e/s     | 1ms           | 1ms          | 5 events    |
| 10000 e/s    | 1ms           | 1ms          | 9 events    |

### Optimistic Concurrency Under Realistic Contention

This benchmark distributes writes across a realistic distribution of aggregates (using Zipfian skew parameter). This distribution is realistic because it simulates contention for a handful of "hot" aggregates, and a long-tail of cold ones.

| Aggregates | Skew              | Concurrency | retries/op | p99 latency |
|------------|-------------------|-------------|------------|-------------|
| 100        | 1.05 (mild)       | 8           | 12%        | 172μs       |
| 100        | 1.20 (Pareto-ish) | 8           | 15%        | 181μs       |
| 100        | 1.50 (skewed)     | 8           | 24%        | 199μs       |
| 1000       | 1.20              | 8           | 13%        | 166μs       |
| 100        | 1.20              | 16          | 20%        | 650μs       |
| 100        | 1.20              | 32          | 22%        | 2.5ms       |

In a realistic-load row (100 aggregates, Pareto-ish skew, 8 concurrent writers), about 15% of writes hit a counter conflict and retry once with p99 latency under 200μs.

### Postgres-backed Event Store

The previous benchmarks were against an in-memory store to isolate performance of just the framework itself. In real applications, you'll likely be using a store backed by Postgres or some other mature database implementation. Here are some similar benchmarks running against a real Postgres 16 instance in a test container. You can run these yourself with `make bench-integration`, assuming you've got Docker running.

A single writer doing one event at a time lands at around 1.5ms per event, which is mostly the cost of the Postgres transaction itself (begin, counter validation select, advisory lock, insert, commit).

| Concurrency | Latency per op | Aggregate throughput |
|-------------|----------------|----------------------|
| 1           | 1.46ms         | 685 e/s              |
| 4           | 647μs          | 1,545 e/s            |
| 8           | 661μs          | 1,510 e/s            |

These numbers come from a Postgres 16 test container started with `fsync=off`, so treat them as an upper bound. On durable storage the absolute numbers drop and the relative cost of serialization rises.

Under worst-case optimistic concurrency with all writers contending for a single aggregate (significantly worse case than the Zipfian benchmark above), latency degrades gracefully:

| Concurrency on same aggregate | Latency per op |
|-------------------------------|----------------|
| 2                             | 1.29ms         |
| 4                             | 1.47ms         |
| 8                             | 1.86ms         |

Hydration time is the time required to load all events of an aggregate for replay. Monotonic does not offer a native snapshotting solution, but implementers can roll-forward their aggregates to improve hydration time where performance deems it necessary. Hydration time scales roughly linearly with number of events (~3μs per event of replay):

| Events on aggregate | Hydration time |
|---------------------|----------------|
| 10                  | 255μs          |
| 100                 | 552μs          |
| 1000                | 3.2ms          |

## Metrics

Projectors export Prometheus metrics, see [docs/metrics.md](./docs/metrics.md).

## Avoid Monotonic If...

**If you need more than a couple of thousand events per second of sustained write throughput**, because Monotonic funnels every event write through one global event log and serializes assignment of positions in it. That is what makes both the optimistic concurrency model and correct projection resumption possible, and it caps a single Postgres instance in the low thousands of events per second. Batching several events into one `Append` call amortizes the cost if your writes arrive in groups.

**If your aggregates individually accumulate 10,000+ events over their lifetime**, because Monotonic hydrates the full aggregate state by replaying all of its events. This time scales linearly (see above benchmark) but at a certain point it becomes user-perceptible. You can always roll-forward aggregates to prune history where performance is important, but this isn't a built-in feature of Monotonic (yet).

**If you need sub-millisecond projection freshness**, because if you do, you probably should use a framework that offers strict consistency. Monotonic operates on a CQRS-y, projections-catch-up model that _can_ be consistent very quickly (milliseconds), but does not offer perfectly strict consistency. This is a design decision to maintain a separation between reads and writes.

**If you don't need event sourcing in the first place**. Event sourcing solves complex domain logic elegantly, and provides unmatched auditability and testability. If your use case doesn't involve complex domain logic, then just skip event sourcing (and Monotonic) altogether.
