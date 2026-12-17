# Kafka Streams config → StoatFlow

StoatFlow keeps a **typed** config model (`StreamsConfig` data class + `Builder`) as canonical, plus a
**complete Kafka Streams adapter skin** so a KS-keyed `Properties`/`Map` carries over (ADR-124); the same adapter
takes every StoatFlow setting too.

## The adapter

- **Entry points:** `StreamsConfig.fromProperties(props).build()` / `StreamsConfig.fromMap(map).build()`.
  The KS-faithful ctors `new StreamsConfig(props)` / `new StreamsConfig(map)` (KSC-79) delegate to
  `fromMap(...).build()`. A missing `application.id` throws `IllegalArgumentException` (KS throws
  `ConfigException`). `application.server` is validated at construction (`host:port`, `protocol://host:port`,
  `[ipv6]:port` or blank) and a malformed value throws `IllegalArgumentException` — Kafka Streams 4.4 does
  the same (with `ConfigException`). `StreamsConfig.toProperties()` writes every setting back (a setting with a KS key under
  that key, every other under its `stoatflow.` path), so `fromProperties(config.toProperties())` rebuilds it — apart
  from the client maps' secrets (masked: a secret key name, under any prefix, and a value named with
  `Builder.addSensitiveValues(…)` — the runtime names every `${secret:…}` value; a URL's `user:password@` stripped), a class without a no-argument constructor, a RocksDB memory size that is not
  a whole MiB (left out) and `stoatflow.config.strict` (read only, never written); a duration comes back as the whole
  milliseconds the engine runs it with. It is not what the
  runtime's `/config` serves.
- **StoatFlow keys in `Properties`:** a setting's key is its full YAML path (`stoatflow.lanes.thread-type`);
  constants in `io.stoatflow.core.config.StoatFlowConfigKeys` (`LANES_THREAD_TYPE`: path after `stoatflow.`,
  `.`/`-` → `_`, upper case; `ALL` lists every key; `KAFKA_CONSUMER_PREFIX`, `KAFKA_PRODUCER_PREFIX`,
  `KAFKA_MAIN_CONSUMER_PREFIX`, `KAFKA_RESTORATION_CONSUMER_PREFIX`, `KAFKA_ADMIN_PREFIX`,
  `TOPOLOGY_VALIDATION_PREFIX` for the open families).
  `StreamsConfig.*_CONFIG` are the Kafka Streams keys only. Where a setting has both a KS key and a `stoatflow.`
  path (`state.dir` / `stoatflow.state.dir`, `application.id` / `stoatflow.application-id`) either works; both set
  must agree or `fromMap` throws `IllegalArgumentException` naming both. `stoatflow.kafka.consumer.X` =
  `consumer.X` (likewise `producer.`, `admin.`, `stoatflow.kafka.main-consumer.X` = `main.consumer.X`,
  `stoatflow.kafka.restoration-consumer.X` = `restore.consumer.X`);
  the same client key under both spellings must hold the same text. An unknown `stoatflow.` key WARNs naming the
  nearest known key and is never forwarded to the clients (throws under `stoatflow.config.strict=true`);
  `stoatflow.licence.*` is refused. An old bare spelling (`lanes.thread-type`, `topology.sub-topology-split`,
  `state.versioned.*`, `changelog.*`, `fk-join.result-reads`, …) is refused with "'<old>' was renamed to '<new>'":
  in `Properties` every StoatFlow key carries the `stoatflow.` prefix.
- **Coverage — the 79-key KS-4.4.0 overlap:** typed mappings, class-name pluggables (serdes, the three
  exception handlers, `default.timestamp.extractor`, `default.client.supplier`, `rocksdb.config.setter`), and client prefixes
  (`consumer.` / `main.consumer.` / `restore.consumer.` / `producer.` / `admin.`). The `StreamsConfig`
  constants of every key StoatFlow reads or passes to the clients ship with KS's values (`EXACTLY_ONCE_V2`,
  `SECURITY_PROTOCOL_CONFIG`, …), with the prefix helpers (`consumerPrefix(...)` … `adminClientPrefix(...)`) (KSC-80). The
  constants of a key StoatFlow ignores do not (`NUM_STANDBY_REPLICAS_CONFIG`, `TOPOLOGY_OPTIMIZATION_CONFIG` and `OPTIMIZE`,
  `STATESTORE_CACHE_MAX_BYTES_CONFIG`, `CLIENT_ID_CONFIG`, `UPGRADE_FROM_36`): delete the line (KSC-170).
  `TRANSACTIONAL_STATE_STORES_CONFIG` ships: `true` is what StoatFlow always does.
- **An ignored KS key outside code** — in the YAML's `stoatflow` section, a `STOATFLOW_…` variable, `-Dstoatflow.…` or
  `stoatflow.app-configs`, in any spelling — WARNs with the reason, or with the StoatFlow key or client section to use.
  `client.tag.*` and `global.consumer.*` in `Properties` WARN too and reach no Kafka client.
- **`topic.*`** (`TOPIC_PREFIX`, `topicPrefix(...)`) maps to the map `stoatflow.changelog.topic-configs`
  (`Builder.changelogTopicConfigs(...)`): topic configs for every changelog topic StoatFlow creates, the timer store's
  included, with KS's precedence (a store's `withLoggingEnabled(config)` wins; `topic.retention.ms` never reaches a
  window or session store). Applied at creation; an existing topic is left as it is with a WARN that lists the
  differences, unless `stoatflow.changelog.reconcile-topic-configs` is `true`.
- **`errors.dead.letter.queue.topic.name`** (`ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG`) maps to
  `stoatflow.dead-letter-queue-topic` (`Builder.deadLetterQueueTopic(...)`): the dead-letter topic StoatFlow's two
  log-and-continue handlers read, by name or passed in code — each dead-letters every record it skips; the log-and-fail
  handlers and `DefaultProductionExceptionHandler` write none (KSC-168; the production handler takes a `dlqTopic` in
  code). A handler instance keeps the topic of the first configuration built with it; one that would change it is
  refused. Refused under `stoatflow.app-configs`. Checked at start like every dead-letter topic.
- **Unprefixed (bare) client keys route like KS (KSC-92).** A bare key reaches every client whose own
  `configNames()` contains it — the validity filter KS uses, not a blanket copy. So a top-level
  `security.protocol` / `ssl.*` / `sasl.*` reaches the consumer, producer **and** admin; a top-level `acks`
  reaches only the producer; `max.poll.records` only the consumer. Precedence is KS's:
  `main.consumer.X` > `consumer.X` > `X` (`producer.X` > `X`, `admin.X` > `X` likewise), and StoatFlow's
  forced overrides still win over all of them. **Do not tell a user to add a prefix to make security work
  — the bare spelling is supported.** Note `main.consumer.` is a **scope**, not an alias for `consumer.`:
  it reaches the main consumer only, and is not inherited by the restoration consumer or by the
  producer/admin security passthrough. **Eight** client keys stay deliberate no-ops and are *not* routed:
  `client.id` (StoatFlow derives client ids from `application.id` — use `consumer.`/`producer.`/`admin.`
  `client.id`), `group.protocol` (membership is managed internally), `config.providers`, and the Kafka-client
  metrics family `metric.reporters` / `metrics.recording.level` / `metrics.sample.window.ms` /
  `metrics.num.samples` / `enable.metrics.push` (StoatFlow reports through Micrometer — a prefixed spelling
  routes normally if the user wants the clients' own metrics or KIP-714 telemetry push).
- **Unknown-key policy (3-tier):** *mapped* / *recognised-no-op* (single-instance / Micrometer-metrics keys
  WARN and are ignored) / *unknown* — a key that is not a Kafka client config either is forwarded to every
  client as a custom property (KS `getClientCustomProps` parity) **and to both default serdes** (KS hands them
  `originals()`). StoatFlow lists them in one startup WARN naming the declared spelling;
  each client additionally reports what it does not recognise as a single aggregate **INFO** line (that is
  kafka-clients' `logUnused`, and it does not run at all under `TopologyTestDriver`). Opt-in
  **`stoatflow.config.strict`** makes those truly-unknown keys **throw** instead — the documented opt-out
  from custom-prop forwarding. Recognised KS keys and client keys never throw. Default is lenient.
- **An application property** — a serde property (`basic.auth.user.info`, `auto.register.schemas`,
  `schema.registry.ssl.*`, …) or a key a processor or handler reads — written as **`stoatflow.app-configs.<key>`**
  reaches the default serdes, every class created by name that implements `Configurable` (the three handlers,
  `default.timestamp.extractor`, `default.client.supplier`, `processor.wrapper.class`, `dsl.store.suppliers.class`,
  each configured once when the config is built, the client supplier when it is created) and every context's `appConfigs()` — no client, no WARN, accepted
  under strict. A bare custom key joins the same map too (and, as on Kafka Streams, every client, with the WARN). It
  is the `Properties` spelling of YAML `stoatflow.app-configs` and of `Builder.appConfigs(map)`; `schema.registry.url`
  is refused there (it is `stoatflow.schema-registry-url`).
- **`topology.description.push.enabled`** (KS 4.4, KIP-1331) is a recognised no-op: the push needs the streams
  group protocol and StoatFlow is a classic consumer group. It WARNs once and is dropped (never forwarded, never
  throws under strict). The same topology description is a pull from `GET /topology/ks` (KSC-113).
- **The three KIP-892 keys** (KS 4.4): `statestore.uncommitted.max.bytes` maps to `stateStoreUncommittedMaxBytes`
  (YAML `stoatflow.state.uncommitted-max-bytes`), honoured as given — unset, it is derived from the heap (a quarter
  of the heap ceiling, 16–256 MiB, so a heap ≥ 1 GiB gets 256 MiB; KS: a fixed 64 MiB), the budget is
  application-wide, under exactly-once it also counts the output held back during a commit, and `-1` (KS
  "disable") is refused because the budget also caps the epoch size (KSC-105).
  `default.interactive.query.isolation.level` maps to `interactiveQueryIsolationLevel` (YAML
  `stoatflow.state.interactive-query-isolation-level`; `READ_UNCOMMITTED` default or `READ_COMMITTED`, case-insensitive;
  anything else throws) — `store()` applies it to every store, global stores included (KSC-144).
  `enable.transactional.statestores` is a recognised no-op: `true` is silent, `false` WARNs that it cannot be honoured
  — StoatFlow's DSL-selectable stores are always transactional (KSC-104). Constants on `StreamsConfig`:
  `TRANSACTIONAL_STATE_STORES_CONFIG`, `STATESTORE_UNCOMMITTED_MAX_BYTES_CONFIG`,
  `DEFAULT_INTERACTIVE_QUERY_ISOLATION_LEVEL_CONFIG`.
  `metadata.cluster.check.enable` (KS 4.4) is a client key and routes to all three clients like any bare key.

- **`processor.wrapper.class` (KIP-1112)** is supported (ADR-118 Batch-14): the named
  `io.stoatflow.core.processor.ProcessorWrapper` is instantiated when the config is built and configured once
  with the settings plus `stoatflow.app-configs` (on every path, the `StreamsConfig.Builder` included), then wraps **every** topology node at compile time. Either no-op FQCN — KS's
  `org.apache.kafka.streams.processor.internals.NoOpProcessorWrapper` or StoatFlow's
  `io.stoatflow.core.processor.NoOpProcessorWrapper` — counts as "unset". 🆕 Unlike KS, it is honoured even
  when set only on the runtime config (KS requires a `TopologyConfig` and silently ignores it otherwise); a
  `TopologyConfig`-provided wrapper wins on conflict, with a WARN when the classes differ. YAML
  `stoatflow.processor-wrapper-class`; typed equivalent:
  `Builder.processorWrapper(wrapper)` (an instance, used as is) or `Builder.processorWrapperClassName(className)`
  (configured by `build()`; a separately named method so the Java call `processorWrapper(null)` stays
  unambiguous). Caveats live in the `stoatflow-build-topology` processor-API reference.
- **`default.timestamp.extractor`** is supported: a global fallback `TimestampExtractor` for sources whose
  `Consumed` carries no watermark strategy (a `Class` or a class name; KS's built-ins are
  `io.stoatflow.core.processor.{FailOnInvalidTimestamp, LogAndSkipOnInvalidTimestamp,
  UsePartitionTimeOnInvalidTimestamp, WallclockTimestampExtractor}`, and their KS names
  `org.apache.kafka.streams.processor.*` — string or `Class` — load those). **Unset by default** — the Kafka record
  timestamp is used and a negative one is a valid event time, where KS defaults to `FailOnInvalidTimestamp` and
  refuses it (KSC-138). Set it to `FailOnInvalidTimestamp` or `LogAndSkipOnInvalidTimestamp` to keep KS's refusal.
  YAML `stoatflow.default-timestamp-extractor` (the class name); typed equivalent:
  `Builder.defaultTimestampExtractor(extractor | className)`.
- **`default.client.supplier`** is supported: the class name of a `KafkaClientSupplier` with a public no-arg
  constructor. YAML `stoatflow.default-client-supplier`; typed equivalent `Builder.kafkaClientSupplier(supplier |
  className)`; a supplier built in code also goes to `new StoatFlow(topology, props, supplier)`. A supplier passed in code
  replaces the named one, which is then never created (as on KS); with none passed, a class that cannot be created fails
  `new StoatFlow(...)`. The `TopologyTestDriver` creates none.
- **`num.stream.threads`** maps to the lane count (`numLanes`; default `max(2, CPU cores / 4)` per sub-topology).
  The lanes run on `PLATFORM` threads by default; the StoatFlow-only key **`stoatflow.lanes.thread-type`** (`PLATFORM` |
  `VIRTUAL`, case-insensitive; `StoatFlowConfigKeys.LANES_THREAD_TYPE`, `Builder.laneThreadType(...)`) selects
  `VIRTUAL` for many lanes doing blocking I/O. Kafka Streams has no such key — its stream threads are OS threads.
- **`commit.interval.ms`** maps to `barrierIntervalMs` (`stoatflow.commit-barrier.interval-ms`): the **first**
  barrier's delay, and the scheduler's wait before it tries again when no commit has signalled it — the interval then adapts to `interval-factor` (1.5) × the measured commit time between
  `min-interval-ms` (150) and `max-interval-ms` (5000), so near 150 ms unless commits are slow. A value above
  `max-interval-ms` is capped there with a WARN at start, so a ported `60000` starts (KS: every 30 s by default, 100 ms
  under exactly-once). Usually remove the key. To commit less often raise `stoatflow.commit-barrier.min-interval-ms`,
  with `max-interval-ms` at least as high (while commits are fast, raising `max-interval-ms` alone changes nothing); keep both below
  `stoatflow.commit-barrier.timeout-ms` (60000, also the producer's `transaction.timeout.ms`, capped by the
  broker's `transaction.max.timeout.ms`) and `max-interval-ms` below 10 s at the default commit-stall settings, or
  a WARN at start (under exactly-once a `min-interval-ms` at or above the timeout WARNs where Kafka Streams refuses
  a `commit.interval.ms` above `transaction.timeout.ms`). Only an interval still at or above the timeout after the cap is refused, naming the keys to change.

So a ported KS `Properties` usually needs **no change**; for StoatFlow-only engine knobs add their
`stoatflow.` keys to it, or use the typed `Builder` or `application.yaml`.

## Kafka client config — the layered merge

`stoatflow.kafka.consumer` is **Layer 3** of the consumer's 5-layer merge (each layer overrides the
previous):

1. Kafka client defaults → 2. StoatFlow framework defaults → 3. **your** `stoatflow.kafka.consumer`
   → 4. `stoatflow.kafka.main-consumer` (`main.consumer.` in `Properties`) → 5. forced overrides (cannot be overridden).

The **producer** is a 5-layer variant: 1. Kafka client defaults → 2. StoatFlow framework defaults →
3. the consumer's `security.*` / `ssl.*` / `sasl.*` subset → 4. **your** `stoatflow.kafka.producer` →
5. forced overrides. Layer 4 overrides Layer 3 **per key**, so a producer block that shadows a security
family only partially inherits the rest and can fail producer construction — shadow a family completely or
not at all. The admin and restoration-consumer blocks inherit the same way; StoatFlow warns when it sees a
partial shadow in any of the three.

The **main consumer** is likewise 5 layers: the `stoatflow.kafka.main-consumer` (`main.consumer.`) overrides sit
between `stoatflow.kafka.consumer` and the forced layer, and are scoped to that client alone.

The **restoration consumer** is also 5 layers (inherits `stoatflow.kafka.consumer` as a baseline, then
restoration framework defaults, then `stoatflow.kafka.restoration-consumer`, then forced overrides).
**Caveat:** its Layer-3 defaults sit above the inherited baseline, so `max.poll.records`,
`fetch.max.bytes` and `max.partition.fetch.bytes` set on the processing consumer do **not** reach it —
set those under `restoration-consumer` too. Security and everything else inherit normally.

The **admin client** merges `bootstrap.servers` → per-site defaults (timeouts) → the consumer's security
subset → `stoatflow.kafka.admin` (which wins).

```yaml
stoatflow:
  kafka:
    consumer:
      max.poll.records: 1000
      fetch.min.bytes: 65536
    producer:
      batch.size: 524288
      linger.ms: 50
      compression.type: lz4
    restoration-consumer:
      max.poll.records: 5000
    admin:
      # only when the admin principal differs from the consumer's
      request.timeout.ms: 30000
```

**StoatFlow framework defaults (overridable — Layer 2):**

- Consumer: `max.poll.records` 500, `fetch.max.bytes` 50 MiB, `max.partition.fetch.bytes` 10 MiB (Kafka 1
  MiB; with the heap plan on, the default, both are sized from the heap instead, below every user layer),
  `auto.offset.reset` `earliest` (matches KS; while a source has its own `Consumed` reset policy — a
  `globalTable` always — the consumer runs `none` and StoatFlow resets a partition it cannot position, no committed
  offset or one out of range, by the source's policy, else this value, as KS's `StreamThread` does; a log truncated by
  an unclean leader election resumes at the divergence point, never reset),
  `max.poll.interval.ms` 10 min (Kafka 5 min),
  `partition.assignment.strategy` `CooperativeStickyAssignor` (Kafka's default list runs eager Range; under it
  a topic newly matching a pattern source or a partition-count increase terminated the single instance —
  ADR-143; overriding to an eager assignor logs a startup WARN). Conditional: a topology with a pattern
  source — `stream(Pattern)` or Processor-API `addSource(…, Pattern)` — sets `metadata.max.age.ms` 30 s (Kafka
  5 min) unless you set it; `/config` shows the effective value.
- Producer: `batch.size` 256 KiB, `linger.ms` 20, `retry.backoff.ms` 50, `buffer.memory` 256 MiB (the heap plan sizes
  `batch.size` and `buffer.memory` from the heap instead, below every user layer),
  `enable.idempotence` true, `acks` all, `max.in.flight.requests.per.connection` 5, `compression.type` zstd
  (KS sets no codec; outputs, changelogs and dead letters all go through this producer).

**Forced overrides (the last layer — you cannot change these):**

- Consumer: `bootstrap.servers`, `group.id` = applicationId, `group.instance.id` = applicationId (KIP-345;
  **omitted under HA** `assign()`), `enable.auto.commit=false`, `allow.auto.create.topics=false`, `bootstrap.resolve.timeout.ms=0`; **EOS only:** `isolation.level=read_committed`
  (KSC-93 — an EOS app must not ingest a transactional upstream's aborted batches; under ALO the key is
  user-settable).
- Producer (always): `bootstrap.servers`, `retries=Integer.MAX_VALUE`, `max.block.ms` = barrier timeout,
  `delivery.timeout.ms` = the barrier timeout under at-least-once; under exactly-once 5 s below
  `stoatflow.commit-stall.threshold-ms` (45 s by default, so 40 s), at most the barrier timeout (the barrier timeout with the
  stall check at `0`), never below `linger.ms + request.timeout.ms`,
  `bootstrap.resolve.timeout.ms=0`.
- Admin client: `bootstrap.resolve.timeout.ms=0`. On every client this pins synchronous bootstrap DNS
  resolution (Kafka Streams 4.4 forces the same, KAFKA-20939): an asynchronously resolving client whose
  resolution fails stays broken until rebuilt.
- Producer (**EOS only**): `transactional.id` = `{applicationId}-producer`, `transaction.timeout.ms` =
  barrier timeout, `enable.idempotence` true, `acks` all, `max.in.flight.requests.per.connection` 5. (Under
  ALO these last three revert to the overridable framework defaults.)
- Restoration consumer: `group.id` = `{applicationId}-restoration-{timestamp}`, `enable.auto.commit=false`, `allow.auto.create.topics=false`,
  `bootstrap.resolve.timeout.ms=0`, `auto.offset.reset=none` (as Kafka Streams' restore consumer), `isolation.level` =
  `read_committed` under EOS only (under ALO the `consumer.` / `restore.consumer.` value, default `read_uncommitted`;
  a `main.consumer.` key does not reach it — Kafka Streams parity).

**Security: set it once, on the consumer.** `security.*` / `ssl.*` / `sasl.*` under
`stoatflow.kafka.consumer` propagate to **every** other client StoatFlow builds — the producer (KSC-92),
the internal admin clients, the restoration consumers and the HA coordination-topic clients. Only repeat them
on another client's own map when that client authenticates as a different principal; that map always wins. The
HA coordination-topic clients follow the same maps (producer → `producer`, admin → `admin`, consumer →
`restoration-consumer`, as it reads the topic like a restoration consumer), each with its counterpart's
`client.dns.lookup` too.

A ported KS `Properties` that spells security **unprefixed** works too — see the bare-key routing bullet
above. YAML has no unprefixed form (the nesting *is* the prefix), which is exactly why the producer
inherits the consumer's subset.
