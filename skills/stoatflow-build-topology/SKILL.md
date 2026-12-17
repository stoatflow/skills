---
name: stoatflow-build-topology
description: Write or modify StoatFlow stream-processing code — topologies, KStream/KTable, aggregations, windows, joins, the Processor API, serdes, state stores, DLQ/error handling, and scheduled sources. Use for StoatFlow application code; for writing tests use stoatflow-test, and for migrating existing Kafka Streams code use stoatflow-port-from-ks.
license: Apache-2.0
---

# Build a StoatFlow topology

Read `references/stoatflow-primer.md` first — the identity rules (import root `io.stoatflow.core.*`,
`kafka-clients` only, single-instance, `EXACTLY_ONCE` default) apply to every line you write.

The DSL is **Kafka Streams 4.4-shaped** under `io.stoatflow.core.*`: `StreamsBuilder`, `KStream`, `KTable`,
`GlobalKTable`, `Materialized`, `Stores`, `Consumed`/`Produced`/`Grouped`, the `Processor` API — same names,
same shapes. Write it as you'd write Kafka Streams, then apply the StoatFlow-specific rules below.

## The shape of a topology

```kotlin
// Package the topology as a builder function; the runtime calls it.
fun buildTopology(builder: StreamsBuilder) {
    builder.stream<String, String>("input-topic", Consumed.with(Serdes.String(), Serdes.String()))
        .mapValues { v -> v.uppercase() }
        .filter { _, v -> v.length > 5 }
        .to("output-topic", Produced.with(Serdes.String(), Serdes.String()))
}

// Run it (batteries-included runtime):
StoatFlowRuntime.fromConfig(topologyBuilder = { buildTopology(it) }).start()
```

Without the runtime, start it as Kafka Streams does: `StoatFlow(builder.build(), props).start()` (Java
`new StoatFlow(topology, props)`; also `StreamsConfig`, ± a `KafkaClientSupplier`), for a DSL and a Processor API
`Topology` alike. Under the runtime the same built `Topology` goes to `StoatFlowRuntime.builder().topology(topology)`.
Prefer `.topology { builder -> defineTopology(builder) }`: that builder carries the YAML's build-time settings
(`dsl.store-format`, the store type, `fk-join.*`), which a plain `StreamsBuilder()` does not.

Sources: `builder.stream(topic|collection|Pattern, Consumed?)` → `KStream` (a `Pattern` subscribes every matching topic and picks new ones up within `metadata.max.age.ms`, 30 s default; N patterns OR-combine; a topic two patterns accept is rejected at assignment; StoatFlow does NOT exclude its own changelog/HA/DLQ topics — scope the pattern); `builder.table(...)` → `KTable`
(always materialized, store `{topic}-store`); `builder.globalTable(...)` → `GlobalKTable`;
`builder.scheduled(...)` → `KStream` (🆕 no KS equivalent — see `references/processor-api.md`). Sinks:
`stream.to(topic|TopicNameExtractor, Produced?)`, `forEach`, `print`. A static sink topic must exist before the
start: `start()` refuses with `MissingOutputTopicException` naming it (KSC-148) — StoatFlow never creates it.

## The one rule that isn't Kafka Streams: fan-out by REUSING the reference

To send one source down multiple branches, **reuse the same `KStream`/`KTable` reference**. Calling
`builder.stream()` (or `table`/`globalTable`) **twice on the same topic is rejected at `build()`** with
`TopologyValidationException` ("Multiple source nodes consuming the same topic are not supported").

```kotlin
val stream = builder.stream<String, String>("input")
stream.filter { _, v -> v.isNotEmpty() }.to("output-a")   // branch 1
stream.mapValues { v -> v.length }.to("output-b")          // branch 2
```

(`scheduled()` is not topic-backed, so repeated calls are fine.)

## What each area covers (depth in references/)

- **Operators + aggregations** → `references/dsl-cheatsheet.md`: stateless `KStream` transforms
  (`map`/`mapValues`/`filter`/`flatMap`/`selectKey`/`peek`/`merge`/`branch` via `split`), `KTable`
  (`mapValues`/`filter`/`toStream`/`toTable`), grouping (`groupByKey`/`groupBy`), and folds
  (`count`/`reduce`/`aggregate`, stream and table), with the `Consumed`/`Produced`/`Grouped`/`Materialized`
  config objects.
- **Windowing + joins** → `references/windowing-joins.md`: `TimeWindows`/`SlidingWindows`/`SessionWindows`,
  `emitStrategy`, `suppress`, stream-stream / stream-table / table-table / **foreign-key** / cogroup
  joins, and watermark alignment (`withWatermarkAlignment` — a dispatch hold; idleness required).
- **Processor API + scheduled sources** → `references/processor-api.md`: `process`/`processValues`,
  `Processor`/`FixedKeyProcessor`, `ProcessorContext`, punctuators, **timers** (🆕 Flink-style
  `onTimer`), and `builder.scheduled()`/`CronExpression`.
- **Serdes + state stores + DLQ** → `references/serdes-state-stores.md`: `Serdes`/`Serde`, custom + Avro,
  the `Stores` factory + `Materialized`, interactive queries (`store()` and IQv2 `query()`), and the three exception handlers (deser /
  processing / production) + DLQ.

## StoatFlow-specific rules (get these right)

- **Default guarantee is `EXACTLY_ONCE`** — output, changelog, and offsets commit atomically on the commit
  barrier. Don't assume at-least-once behavior. (Set `at_least_once` in config if you need it.)
- **A re-key does NOT create a sub-topology by itself** (ADR-138, default
  `stoatflow.topology.sub-topology-split: lazy`). StoatFlow opens an in-memory repartition boundary only where a
  re-keyed record reaches an operator that needs the new key's lane affinity — a grouped aggregation, any
  join, `toTable()` — or at an explicit `repartition()`. This matches Kafka Streams' rule for
  materialising a repartition topic. **Consequence for advice you give:** if a user relies on a re-key to
  spread work across lanes (skewed or low-cardinality source keys feeding an expensive operator), tell
  them to insert an explicit `repartition()` — the same idiom as in KS. Genuinely null keys are
  round-robined across lanes, so they are unaffected; an empty non-null key is not.
- **`process()` / `processValues()` do NOT get key affinity after a re-key** (since 1.0.0, default
  `stoatflow.topology.processor-api-key-affinity: off`). This matches Kafka Streams, which never repartitions
  before a Processor API node even when it has connected stores. **Consequence for advice you give:**
  after a **many-to-one** re-key (several old keys collapsing onto one new key), two records with the
  same new key can be processed concurrently on different lanes, so per-key state in that node is not
  serialized. A store read-modify-write in that shape can lose an update, and neither `compute()` nor a
  lock closes the window. StoatFlow **refuses to compile** the provable case — a **proven** re-key
  (`selectKey`/`map`/`groupBy`/…) feeding a Processor API node that connects a **writable** store —
  with the `papi-key-affinity-presumed` validation rule (read-only KIP-813 stores are excluded). Where
  the feeder is itself a Processor API node, the re-key is only *presumed* — `process()` and
  `addProcessor()` declare a key change unconditionally — so a plain `process(a).process(b + store)`
  chain **warns** via `papi-key-affinity-presumed-chain` rather than failing. Never tell a user that
  chained processors fail the build; they do not, and Kafka Streams runs them too. The three
  remedies, in order: insert `repartition()` before the node (in StoatFlow that is an **in-memory**
  boundary, not a Kafka topic — never advise avoiding it on cost grounds); set
  `stoatflow.topology.processor-api-key-affinity: presumed` to restore the boundary everywhere; or stop keying the
  store by the post-re-key key. An **injective** (1:1) re-key is safe with no boundary — StoatFlow lanes
  by the *old* key — and a node that declares a timer keeps its boundary regardless.
- **A store key the processor computes** (a region, a customer id, a fixed `"summary"` — not `record.key()`) is
  written from every lane, since state is global: a `get` then a `put` loses updates. Advise one atomic step —
  `compute` / `merge` / `putIfAbsent` on a key-value or **window** store (`compute(key, windowStart, fn)`), one shared
  `KeyLockManager` around read and write on a session or versioned store (they have no compound operation).
  `compute`/`merge` stay atomic across a commit barrier on a key-value or window store a Processor API node writes —
  their function may then run twice, so no side effects; a lock, and `putIfAbsent`, are exact across one under
  at-least-once only. An exact result under every interleaving needs a re-key onto the computed key and a DSL
  aggregation (`references/serdes-state-stores.md`).
- **A punctuator runs on its own instance** (KSC-160): every Processor API node has a dedicated punctuator
  instance, so a punctuator never sees fields `process()` sets. Never write a punctuator that flushes a buffer
  `process()` filled in a field, or a `process()` that cancels a `Cancellable` kept in a field — both fail silently;
  keep shared state in a store. Each processor's punctuators run on a thread of their own, concurrently with records,
  until a run first touches a connected store, a timer or a `KeyLockManager` lock; from there the run continues alone
  at the next commit barrier with the sub-topology's input paused (under load, the whole application's). Advise
  doing slow I/O before the first store access, keeping the store part short, and putting long or per-key
  time-driven work in **timers** (never pause) and record generation in **scheduled sources**. Details:
  `references/processor-api.md` → *Threading*.
- **Every `Long` but `Long.MIN_VALUE` is an event time** (Flink is the reference; Kafka Streams refuses
  negatives). Negative times flow through windows, joins, timers and sinks — a sink writes a negative-time record
  without a timestamp, so the producer or broker stamps the wall clock (`stoatflow.sink.records.negative.timestamp.total`).
  `Long.MIN_VALUE` means **no event time**: a source record carrying it from an extractor/assigner, or with Kafka's
  `-1` and no extractor/assigner, is skipped and counted (`stoatflow.dropped.records.total{reason=no_event_time}`);
  your code passing it as a time (`Record`, `forward(k, v, ts)`, a timer) throws `IllegalArgumentException`. Windows
  near 0 are floor-aligned, unlike Kafka Streams (`references/windowing-joins.md`). To refuse negative timestamps
  as Kafka Streams does, configure `FailOnInvalidTimestamp` or `LogAndSkipOnInvalidTimestamp`
  (`io.stoatflow.core.processor`) as `default.timestamp.extractor` or via `Consumed.withTimestampExtractor(...)`.
- **Scale with lanes, not partitions/replicas** — parallelism is `stoatflow.lanes.count` (default
  `max(2, CPU cores / 4)` per sub-topology, twice that up to the cores for a table-table join's merge chain, on
  `PLATFORM` threads; `withNumberOfLanes(n)` for one sub-topology), a
  virtual-partition count independent of the topic's Kafka partitions. Blocking I/O in a processor: many lanes
  with `lanes.thread-type: VIRTUAL` (in a `:core` `Properties`: `stoatflow.lanes.thread-type`, constant `StoatFlowConfigKeys.LANES_THREAD_TYPE`). Never suggest `replicas: N`.
- **Handle `null` values (tombstones)** — mappers/predicates/foreach receive `null` values on KTable
  changelog streams; StoatFlow does not filter them. A serde must round-trip `null` cleanly.
- **Aggregators must be pure** — build and return a **new** aggregate; never mutate the incoming one in
  place (it breaks changelog recovery).
- **Kotlin null-key lambdas:** over a topic that may carry null keys, declare the key param nullable
  (`map { _: K?, v -> … }`) — the compiler's `checkNotNullParameter` otherwise crashes on a non-null key
  param (this fires on Kafka Streams too). Aggregations and the stream–table INNER join already drop
  null-key records.
- **`Named` naming:** `Named.as("x")` (Kotlin: `` Named.`as`("x") ``, `as` is a soft keyword). Explicit
  naming is validated by default (`stoatflow.validation.ensure-explicit-naming`, on): a generated node or store
  name refuses the start. Each operator's own setting names it — `Consumed.as` a source (a table / global table /
  global or read-only store: source `<n>-source`, store-writing processor `<n>`, as KS), `Produced.as`, `Grouped.as`
  (a `groupBy`'s re-keying node too), `Repartitioned.as`, `Joined` / `StreamJoined` (node: `withName`; buffers: `as`
  or `withStoreName`, as KS) /
  `TableJoined`, `Branched.as`, `Printed.withName`, `Suppressed.withName`, `Materialized.as`; the refusal names each
  site's setting. Nodes no setting can name (an unnamed table's processor, a join's halves, `groupBy`'s change record)
  are not checked. `StreamsBuilder(TopologyConfig)` whose config sets the key checks at `build()`, as KS.

## See also

- `references/dsl-cheatsheet.md`, `references/windowing-joins.md`, `references/processor-api.md`,
  `references/serdes-state-stores.md`, `references/stoatflow-primer.md`
- Website: <https://stoatflow.io/docs/building> · Compat matrix:
  <https://stoatflow.io/docs/reference/ks-compatibility-matrix>
