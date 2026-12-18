# Contributing

## Terminology

Monotonic uses a small set of terms, each with one meaning. Use them consistently in identifiers, doc comments, docs, and error messages.

| Term | Meaning | In the code |
|---|---|---|
| **Event** | A fact that happened, with a type and a payload. | `Event`, `AcceptedEvent`, `AggregateEvent` |
| **Aggregate** | A consistency boundary identified by a type and ID, whose rules decide which events it accepts. | `AggregateBase`, `Logic`, `Hydrate` |
| **Stream** | One aggregate's history: its events in order, with dense counters 1, 2, 3, and so on. | `AggregateStore.LoadAggregateEvents`; the internal `eventStream` |
| **Log** | One ordered sequence of events that readers consume with a cursor. Monotonic's global log is one; a foreign table or a Kafka partition is another. | `GlobalLog`, `EventLogReader`, `LogProjector` |
| **Store** | Durable, writable storage that enforces rules on write. | `Store` (the event store), `ProjectionStore` |
| **Event store** | Where events live. It has two halves: the per-aggregate streams (`AggregateStore`) and the global log (`GlobalLog`). | `Store`, `InMemoryStore`, `postgres.Store` |
| **Projector** | Reads a log and applies its events to a projection. | `LogProjector`, `Projector` |
| **Projection** | The read model a projector builds, such as a table of player scores. | your tables; `InMemoryProjection` |
| **Projection store** | Where projections and each projector's state live. It runs a batch of handler writes in one transaction together with the projector's cursor advance. | `ProjectionStore`, `postgres.ProjectionStore` |
| **Projection transaction** | The transaction handlers write a projection through. | `ProjectionTx` |
| **Counter** | An event's position. Within a stream it's the aggregate counter (dense, from 1). In Monotonic's global log it's the global counter (increasing, gaps allowed). In a foreign log it's whatever the reader reports. | `AcceptedEvent.Counter`, `AcceptedEvent.GlobalCounter`, `Counted.ProjectorCounter` |
| **Cursor** | A projector's position in a log: the counter of the last event it applied, or `BeforeFirstCounter`. | `ProjectorStateSnapshot.Cursor`, `ProjectorUpdateResult.AdvancedToCursor` |

Some distinctions that are easy to blur:

- **Stream vs. log.** A stream belongs to one aggregate. A log is what a projector reads. Don't say "event stream" when you mean the global log or a foreign log.
- **Store vs. log.** A store is written to and enforces rules, such as `Append` rejecting a stale counter. A log is read with a cursor. `AggregateStore` is a store, not a log, because it is many streams and its writes are checked.
- **Global counter vs. cursor.** "Global counter" refers only to Monotonic's own global log. A projector's position is its cursor, because a foreign log's counter may be a timestamp or an offset rather than anything global. The `projector_state.global_counter` column keeps its old name to avoid a migration.

## Development

- `make test` runs the unit tests, and `make test-race` runs them under the race detector.
- `make test-integration` runs the Postgres integration tests in `tests/postgres`, which start Postgres with testcontainers, so Docker must be running.
- `make test-ci` runs everything CI runs.
- `make fmt` formats the code.
