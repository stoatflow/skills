---
name: stoatflow-port-from-ks
description: Port or migrate an existing Kafka Streams (or KSML) application to StoatFlow — code and state. Rewrite org.apache.kafka.streams imports to io.stoatflow.core, apply the known divergence fixes, triage post-swap compile errors, and carry existing state across with the stoatflow-migration-tool (translate KS changelog topics, seed input offsets) for a stateful cutover. Use for migrating existing Kafka Streams code; for writing new StoatFlow code use stoatflow-build-topology.
license: Apache-2.0
---

# Port a Kafka Streams app to StoatFlow

Read `references/stoatflow-primer.md` first — the identity rules there (never import
`org.apache.kafka.streams.*`, never depend on `kafka-streams`, EXACTLY_ONCE default, single-instance
scaling) are exactly what a Kafka-Streams-trained assistant gets wrong on a port.

StoatFlow reimplements the **Kafka Streams 4.4** DSL/API surface under `io.stoatflow.core.*` and depends
on **`kafka-clients` only**. A port is therefore mostly a **mechanical import rewrite** plus a short,
enumerated list of intentional divergences (the register). Binary compatibility (dropping in the real
`kafka-streams` jar) is **not** pursued and never will be.

A port has **two halves**:

1. **Code** — this skill: the import codemod (§1), the residual divergence fixes (§2), the do-not-change
   list (§3), compile-error triage.
2. **State** — carrying existing changelog/state across so the app resumes where KS stopped, instead of
   reprocessing. See **`references/data-migration.md`** (the `stoatflow-migration-tool`). Skip this for
   stateless apps or when reprocessing is acceptable.

## Runbook (code half)

1. **Automated port (recommended).** Run the OpenRewrite recipe `io.stoatflow:stoatflow-openrewrite-recipe`
   — it rewrites imports, the entry point, and the build across **Java and Kotlin** on a type-attributed
   tree (never touches string literals or look-alike names), and fixes the mis-routes a blind sweep
   introduces.
   - **Run it against a project that still compiles against Kafka Streams** — the rules match resolved
     types; a source that does not type-check is silently skipped (the recipe's `FlagUnparsedSources`
     reports any such file, so this fails loudly).
   - **Use JDK 17 to 25** to run the recipe — OpenRewrite has no parser for JDK 26 or 27 (it fails with
     `Unable to construct Java25Parser`). The *ported app* then requires **JDK 25 or newer**.
   - Configure the StoatFlow Maven repo + credentials first (see `stoatflow-project-setup`); for Maven,
     make it visible to `<pluginRepositories>` too.
   ```bash
   # Maven — writes target/rewrite/rewrite.patch, changes nothing on dryRun
   mvn org.openrewrite.maven:rewrite-maven-plugin:dryRun \
     -Drewrite.recipeArtifactCoordinates=io.stoatflow:stoatflow-openrewrite-recipe:<version> \
     -Drewrite.activeRecipes=io.stoatflow.rewrite.MigrateFromKafkaStreams
   mvn org.openrewrite.maven:rewrite-maven-plugin:run   # same flags, applies it

   # Gradle — copy rewrite.init.gradle.kts from https://stoatflow.io/docs/migration/automated-port
   ./gradlew --init-script rewrite.init.gradle.kts rewriteDryRun
   ./gradlew --init-script rewrite.init.gradle.kts rewriteRun
   ```
   The recipe version **is** the StoatFlow version you are adopting.

2. **Or the manual import sweep** (no-tooling fallback) — see the `references/divergences.md` §1 table.

3. **Build.** Remaining compile errors should map one-to-one onto the §2 rows in
   `references/divergences.md`. Anything else is a recipe bug.

4. **Test with the start's naming check on.** StoatFlow refuses to start a topology with an unnamed operator
   (KSC-157, below), but a `TopologyTestDriver` checks only when its config sets
   `ensure.explicit.internal.resource.naming` — so a ported test suite passes and the first start fails. Set the key
   in the driver tests as the application runs it — `true` unless you turned the check off:
   - a test ported with its `Properties`:
     `props.put(StreamsConfig.ENSURE_EXPLICIT_INTERNAL_RESOURCE_NAMING_CONFIG, true)` (the driver keeps the
     topology's built sub-topology settings);
   - a `StreamsConfig` test: one config,
     `StreamsConfig.builder(...).ensureExplicitNaming(true).build()` with the application's serde defaults, that
     the test's `StreamsBuilder(TopologyConfig(config))` is built from **and** `TopologyTestDriver(builder.build(),
     config)` gets — a config passed to the driver replaces the one the topology was built with;
   - a `StoatFlowTestDriver.fromConfig(...)` test: `stoatflow.validation.ensure-explicit-naming: true` in the test
     `application.yaml`, or `configOverrides = { ensureExplicitNaming(true) }` — left unset, it does not check either.

   Then name what the refusal lists, or turn the check off in the tests and the application
   (`stoatflow.validation.ensure-explicit-naming: false` in YAML).

5. **Carry state** (stateful apps) — `references/data-migration.md`.

## §1 — The import swap (the whole of step one)

Replace the package prefix and **collapse the KS sub-package**. `StreamsBuilder`, `KStream`,
`Materialized`, `Stores`, `Processor`, etc. keep their simple names.

| Kafka Streams prefix | StoatFlow prefix |
|---|---|
| `org.apache.kafka.streams.kstream.` | `io.stoatflow.core.topology.` |
| `org.apache.kafka.streams.state.` | `io.stoatflow.core.state.` |
| `org.apache.kafka.streams.processor.api.` | `io.stoatflow.core.processor.` |
| `org.apache.kafka.streams.processor.` | `io.stoatflow.core.processor.` |
| `org.apache.kafka.streams.errors.` | `io.stoatflow.core.exception.` |
| `org.apache.kafka.streams.StreamsBuilder` | `io.stoatflow.core.topology.StreamsBuilder` |
| `org.apache.kafka.streams.TopologyConfig` | `io.stoatflow.core.config.TopologyConfig` (rewrite **before** `Topology`) |
| `org.apache.kafka.streams.Topology` | `io.stoatflow.core.topology.Topology` |
| `org.apache.kafka.streams.KeyValue` | `io.stoatflow.core.state.KeyValue` |
| `org.apache.kafka.streams.KafkaStreams.State` | `io.stoatflow.core.KafkaStreamsState` |
| `org.apache.kafka.streams.CloseOptions` | `io.stoatflow.core.CloseOptions` (KS 4.4 shape incl. `GroupMembershipOperation.DEFAULT` — follows `leaveGroupOnClose`, KSC-112) |

`org.apache.kafka.common.*` and `org.apache.kafka.clients.*` (serdes, `Headers`, `ConsumerRecord`,
`ProducerRecord`, …) are **unchanged** — those are `kafka-clients` types StoatFlow uses directly.

A handful of `processor.*` types mis-route under the blind swap (they don't live under
`io.stoatflow.core.processor.`) — `StreamPartitioner`, `StateStore`, `TimestampExtractor`,
`TopicNameExtractor`, `RecordContext`, `TaskId`, `RocksDBConfigSetter` — and two KS `internals` types that
are public in StoatFlow: `processor.internals.NoOpProcessorWrapper` → `io.stoatflow.core.processor`, and
`state.internals.StateStoreProvider` (the first parameter of a custom `QueryableStoreType.create`) →
`io.stoatflow.core.state`. The recipe rewrites them; by hand, fix them per `references/divergences.md`.

## §2 — The residual fixes (full table in references/divergences.md)

The import swap gets you compiling except for a small set of **intentional divergences**. The ones a
typical port always hits:

- **Entry point:** `new KafkaStreams(topology, props)` → `new StoatFlow(topology, props)` — the import swap, nothing
  else: Kafka Streams' four constructors (`Properties` or `StreamsConfig`, ± `KafkaClientSupplier`), for a DSL and a
  Processor API topology alike. Only the three `Time` forms are not offered (KSC-86): drop the `Time`; a `MockTime`
  test moves to the `TopologyTestDriver`. Keep the rest of `main` as it
  is — the shutdown hook calling `close()`, `start()`, then return: the started instance keeps the JVM alive until
  it is closed or fails, as Kafka Streams does, so add no `awaitTermination()` or latch.
- **Moving to the runtime (optional):** `StoatFlowRuntime` takes no `Properties`. Each key moves to its YAML path in
  `application.yaml`: `application.id` → `stoatflow.application-id`; client keys → `stoatflow.kafka.{consumer,producer,
  admin,main-consumer,restoration-consumer}`; `default.timestamp.extractor` → `stoatflow.default-timestamp-extractor`,
  `default.client.supplier` → `stoatflow.default-client-supplier`, `processor.wrapper.class` →
  `stoatflow.processor-wrapper-class` (class names); `default.dsl.store` → `stoatflow.dsl.store-suppliers-class` with
  KS's built-in class name; the serdes' own and your custom keys (`basic.auth.user.info`, `auto.register.schemas`, …)
  → `stoatflow.app-configs`. A key StoatFlow ignores (`num.standby.replicas`, `client.id`, …) is dropped; left in the
  YAML's `stoatflow` section or a `STOATFLOW_…` variable it WARNs with the reason. Hand the finished topology over
  unchanged, `StoatFlowRuntime.builder().topology(buildTopology())`; where the YAML sets a build-time setting
  (`dsl.store-format`, the store type, `fk-join.*`), change the method to take the `StreamsBuilder` and pass
  `.topology(builder -> defineTopology(builder))`. Serdes, handlers and other objects go in `streamsConfigOverrides { … }`.
- **Punctuators (KSC-160):** a punctuator runs on a dedicated instance of its processor, never the one `process()`
  runs on — so it cannot see `process()`'s fields. Find and rewrite, because both compile and fail silently: a
  buffer filled in a field by `process()` and flushed by a punctuator (→ a key-value store: put in `process()`,
  iterate + delete in the punctuator), and a `Cancellable` kept in a field and cancelled from `process()` (→ cancel
  inside the punctuator, or keep the decision in a store). Different processors' punctuators run in parallel (KS: one
  after another per task) — make shared external objects thread-safe. A punctuator's store/timer work runs alone at the
  next commit barrier and pauses its sub-topology meanwhile; keep it short, do slow I/O before it.
- **KIP-1112 decorators (KSC-161):** a `ProcessorWrapper` decorator that forwards from `process()` of an
  `OnWindowClose` aggregation or an `untilWindowCloses` suppress is refused at runtime and the
  app stops; KS allows it. Decorating and observing are fine.
- **`processing.guarantee` default (KSC-84):** absent ⇒ StoatFlow runs **EXACTLY_ONCE** (KS: `at_least_once`).
  A ported app that relied on the KS default **silently changes semantics**. Set `at_least_once`
  explicitly if that's what you want.
- **`commit.interval.ms`:** usually remove it. The key maps to `stoatflow.commit-barrier.interval-ms`, the first
  barrier's delay (and the scheduler's retry wait when no commit has signalled it), capped at `max-interval-ms` (5 s) with a WARN, so a ported `60000` starts. After that the
  interval is `interval-factor` (1.5) × the measured commit time between `min-interval-ms` (150 ms) and
  `max-interval-ms` — near 150 ms unless commits are slow. To commit less often raise
  `stoatflow.commit-barrier.min-interval-ms`, with `max-interval-ms` at least as high (while commits are fast, raising
  `max-interval-ms` alone changes nothing). Keep both below `stoatflow.commit-barrier.timeout-ms` (60 s, also the producer's transaction
  timeout) and `max-interval-ms` below 10 s at the default commit-stall settings, or a WARN at start. Under
  exactly-once Kafka Streams refuses a `commit.interval.ms` above `transaction.timeout.ms`; StoatFlow WARNs about a
  `min-interval-ms` at or above the timeout.
- **Foreign-key join topics:** one internal topic per FK join, `<app>-<name>-subscription-store-changelog` — no
  `-subscription-registration-topic` / `-subscription-response-topic` (the join runs in memory). A join result with a store of
  its own keeps its own `-changelog`: one materialized with `Materialized` (in both), or one StoatFlow materializes
  because a later operation such as `groupBy` needs its old values (`stoatflow.fk-join.result-reads`). Drop those two from
  ACLs, pre-created topics and monitoring; name every FK join (`TableJoined.as(name)`) so the changelog keeps KS's name.
- **Output codec and lane count (defaults, not divergences):** StoatFlow's producer compresses with **zstd** by
  default (KS sets no codec), so a ported app's output, changelogs and dead letters change codec — every Kafka
  consumer since 2.1 reads it; `stoatflow.kafka.producer.compression.type` restores the old one. Parallelism
  starts at `max(2, CPU cores / 4)` `PLATFORM` lanes per sub-topology (KS: one stream thread); `num.stream.threads`
  maps to `lanes.count`. Blocking I/O in processors: raise `lanes.count` with `lanes.thread-type: VIRTUAL`
  (a `Properties` takes `stoatflow.lanes.thread-type=VIRTUAL`).
- **`StreamPartitioner` (KSC-34):** lives in `io.stoatflow.core.topology`, not `processor`. Multicast on
  `repartition()` throws (single-instance) — multicast only on sinks. KS 4.4 shape (KIP-1321): a class overriding
  the 5-arg `partitions(..., headers, numPartitions)` is called with the record's headers; 4-arg lambdas compile.
- **Header-aware serialisation (KSC-103):** keys and values are serialized with the record's headers at the sink,
  the in-memory repartition and `queryMetadataForKey` — as Kafka Streams serialises sinks, so a port's sink placement
  is unchanged. `queryMetadataForKey(..., partitioner)` throws on `Optional.empty()`/out-of-range and passes
  `value = null` (declare the partitioner's `V` nullable).
- **Exception handlers (KSC-01, KSC-171):** KS 4.4's shape, so a Java handler needs only the import swap — `handleError`
  → nested `Response`, the production handler's `handleSerializationError`, and the deprecated `handle(...)` forms. Not
  there: the deserialization `handle(ProcessorContext, ...)` → override `handleError`. A Kotlin handler declares
  nullable types (`record: Record<*, *>?`). `sourceRawKey()` / `sourceRawValue()` are filled as in KS, except for a
  result of `suppress(untilTimeLimit | untilWindowCloses)` (`null`). `Response.fail(deadLetters)` compiles but its dead
  letters are **not written** on a synchronous failure (offsets held, the record replays; WARN) — `resume(deadLetters)`
  writes them.
- **`suppress(untilTimeLimit)` (KSC-119):** KS semantics (every update buffered, released once the clock reaches the
  first update's timestamp + `limit`). A key's own update past its limit releases it at once, as in KS
  (`Duration.ZERO` emits every update at once); a key with no further update leaves when the **watermark** passes its
  limit — later than KS by the out-of-orderness bound, earlier only behind an idle input, a filter or a re-key. The
  `TopologyTestDriver` follows the same rule on its own watermark: a pipe to a topic that never reaches the suppress
  releases nothing while the table's own input lags — pipe that input or call `advanceWatermark`.
- **`TopologyTestDriver` event time (KSC-71, A2.54):** a pipe advances the driver's watermark to the **minimum** over
  the newest timestamps of the topics piped so far (the engine's watermark, without its bound), where KS's driver keeps
  one stream time per task. A ported test that pipes one input — or one side of a join — far ahead to close another's
  window pipes the lagging input past the close too, or calls `driver.advanceWatermark(ts)`. Moving the wall clock
  past that input's idleness timeout (`advanceWallClockTime`) releases it only with a pipe to the active input after
  it: with every input idle the watermark holds.
- **Negative timestamps (KSC-138):** KS's default `FailOnInvalidTimestamp` stops the app on a negative record
  timestamp; StoatFlow sets no default extractor and treats every time but `Long.MIN_VALUE` as valid (a raw `-1`, no
  timestamp, is skipped and counted). To keep KS's refusal, set `default.timestamp.extractor` to
  `FailOnInvalidTimestamp` or `LogAndSkipOnInvalidTimestamp` — KS's built-in extractors ship in
  `io.stoatflow.core.processor`. Windows near 0 differ: a test with timestamps below a window size sees windows that
  start before 0.

- **Output topics (KSC-148):** KS lets the first send create a sink or DLQ topic (broker auto-creation); StoatFlow
  refuses to start while one is missing (`MissingOutputTopicException`, naming it). Create them before the cutover,
  or set `stoatflow.validation.validate-output-topics=false` for a cluster that relies on auto-creation.
- **Explicit naming (KSC-157):** `ensure.explicit.internal.resource.naming` absent ⇒ **on** (KS: off), and it checks
  node names as well as stores — a ported app with any unnamed operator refuses to start (`TopologyValidationException`
  at `StoatFlow` construction, naming each site and the setting that names it: `Named`, `Consumed.as`, `Produced.as`,
  `Grouped.as`, `Materialized.as`, …). Name them, or set the key `false` (YAML
  `stoatflow.validation.ensure-explicit-naming: false`). A `TopologyTestDriver` checks only when its config sets the
  key, so set it in the driver tests as the application runs it — `true` unless you turned the check off (runbook
  step 4).

The **complete, register-ID-tagged** table (every `KSC-NN` / `D-N`, with the exact fix) is in
**`references/divergences.md`**. Work it against your build errors.

## §3 — What you do NOT change

The DSL itself, functional-interface lambdas, windowed `Materialized`, sliding windows, state-store
types, `Named`, IQ metadata — all source-compatible. Details + the exceptions in
`references/compat-notes.md`.

## Hard rules (from the primer)

- **NEVER** leave an `org.apache.kafka.streams.*` import — always `io.stoatflow.core.*`.
- **NEVER** add a `kafka-streams` dependency — swap it for `io.stoatflow:stoatflow-core`, and remove it once the port
  compiles: it brings `rocksdbjni` 10.x, and an app with a RocksDB store refuses to start on RocksDB older than 11.8.0.
- After porting, **assume EXACTLY_ONCE** unless the config sets `at_least_once`.
- The **migration tool is a separate CLI** (`io.stoatflow:stoatflow-migration-tool`) — teach only its
  four documented commands and config; never invent tool flags. See `references/data-migration.md`.

## See also

- `references/divergences.md` — the full §1 codemod + §2 residual table (KSC-tagged)
- `references/compat-notes.md` — the do-not-change list + compat-matrix pointers
- `references/data-migration.md` — carrying state across (the `stoatflow-migration-tool`, ADR-137)
- `references/stoatflow-primer.md` — shared identity + architecture
- Website: <https://stoatflow.io/docs/migration> · Compat matrix:
  <https://stoatflow.io/docs/reference/ks-compatibility-matrix>
