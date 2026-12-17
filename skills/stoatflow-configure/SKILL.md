---
name: stoatflow-configure
description: Configure a StoatFlow application — application.yaml (stoatflow.* / runtime.* keys), environment-variable and -D overrides, overlays, ${secret:…} placeholders, the application's own configuration sections (Configuration.bind), the typed StreamsConfig builder, or a Kafka Streams Properties/StreamsConfig adapter. Processing guarantee, lanes, commit barriers, state/memory/RocksDB, changelog, watermarks, HA, licence, the Kafka client config merge, and the runtime HTTP/metrics/health surface. Use for StoatFlow configuration; for build/dependency setup use stoatflow-project-setup.
license: Apache-2.0
---

# Configure a StoatFlow application

Read `references/stoatflow-primer.md` first. **Do not invent config keys** — every accepted key is in
`references/config-reference.md` (generated from the published JSON schema
`https://stoatflow.io/schemas/stoatflow-config-schema.json`). An unknown key WARNs, or throws under
`stoatflow.config.strict`.

## Two configuration surfaces

1. **`application.yaml`** (with `:stoatflow-runtime`) — three top-level groups: **`stoatflow:`** (engine),
   **`runtime:`** (HTTP/metrics/health wrapper), **`logging:`** (per-logger levels), next to any sections of the
   application's own. Every key can be overridden by an environment variable or a `-D` system property, and
   placeholders (`${VAR:-default}`, `${secret:name}`) are resolved at load — see below. Only
   `stoatflow.application-id` is required.
2. **Typed `StreamsConfig.Builder`** (with `:core`) — `StreamsConfig.builder(applicationId, bootstrapServers)`
   + fluent setters, or `streamsConfigOverrides { … }` in the runtime builder (applied over the YAML on every path;
   `StoatFlowRuntime.builder().streamsConfig(config)` reads no YAML, and its `build()` refuses an override block
   or a `configuration(...)` beside it). A Kafka Streams
   `Properties`/`Map` adapts in via `StreamsConfig.fromProperties(props).build()` / `fromMap(map).build()`
   — see `references/ks-config-mapping.md`. It takes the Kafka Streams keys **and every StoatFlow setting by its
   full YAML path**: `stoatflow.commit-barrier.capped-growth-factor: 2.0` is
   `props.put("stoatflow.commit-barrier.capped-growth-factor", "2.0")` (constants in
   `io.stoatflow.core.config.StoatFlowConfigKeys`: `COMMIT_BARRIER_CAPPED_GROWTH_FACTOR`; path after `stoatflow.`,
   `.`/`-` → `_`, upper case). Licence keys are refused there (use `STOATFLOW_LICENCE_*` / `-Dstoatflow.licence.*`).
   The timer backend (`timerBackend(TimerBackend.TwoTier | RocksDB | InMemory)`, YAML `stoatflow.timer-backend`)
   is `stoatflow.timer-backend.type` etc. in `Properties`; in `streamsConfigOverrides` it replaces the whole YAML
   `timer-backend` block.

```yaml
stoatflow:
  application-id: order-processor          # REQUIRED
  bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}
  processing-guarantee: EXACTLY_ONCE       # EXACTLY_ONCE (default) | AT_LEAST_ONCE
  lanes:
    count: 4                               # default: max(2, CPU cores / 4) per sub-topology
  state:
    dir: /var/lib/stoatflow/state
  # rocks-db:
  #   memory-mb: 2048                      # optional: pin the RocksDB pool; unset = the memory plan sizes it
  licence:
    key: ${secret:licence}                 # the file "licence" in /run/secrets (or set STOATFLOW_LICENCE_KEY)
runtime:
  http: { enabled: true, port: ${HTTP_PORT:-8080} }
  metrics: { enabled: true }
```

## The config areas (full keys in references/config-reference.md)

- **`stoatflow.processing-guarantee`** — `EXACTLY_ONCE` (default; atomic output+changelog+offsets) or
  `AT_LEAST_ONCE` (non-transactional, lower latency, duplicates possible on crash). This is the KSC-84
  divergence — KS defaults to at-least-once.
- **`stoatflow.lanes`** — `count` (virtual-partition parallelism per sub-topology, default `max(2, CPU cores / 4)`;
  **not** Kafka partitions; raise it when a CPU-bound sub-topology lags while the CPU is idle), `queue-capacity`
  (unset: the heap plan sizes it — up to 4096 records per queue with a byte bound; set: that many records, no byte
  bound; 300 with the heap plan off), `thread-type` (`PLATFORM` default | `VIRTUAL` — many lanes for blocking I/O;
  engine-wide, a WARN at startup for more `PLATFORM` lanes than cores).
- **`stoatflow.commit-barrier`** — self-tuning barrier cadence: `interval-ms` (500 seed — the first barrier's delay and the
  scheduler's retry wait when no commit has signalled it, capped at `max-interval-ms` with a WARN; Kafka Streams' `commit.interval.ms` maps here),
  `min-interval-ms`/`max-interval-ms` (150/5000 — the interval is `interval-factor` × the commit time within them, so
  it sits near `min-interval-ms` unless commits are slow: raise `min-interval-ms` to commit less often),
  `timeout-ms` (60000; **must be > the capped seed**; cascades
  to producer `transaction.timeout.ms`/`max.block.ms` and bounds `delivery.timeout.ms`: this value under at-least-once;
  under exactly-once it ends 5 s before `stoatflow.commit-stall.threshold-ms` — 40 s by default). Plus EMA/epoch-sizing
  knobs.
- **`stoatflow.state`** + **`stoatflow.rocks-db`** — `state.dir`, `state.uncommitted-max-bytes` (unset: derived from
  the heap — a quarter of the heap ceiling, 16–256 MiB, so every heap ≥ 1 GiB gets 256 MiB; an explicit value always
  wins; KS's default is a fixed 64 MiB), `state.interactive-query-isolation-level`
  (`READ_UNCOMMITTED` default / `READ_COMMITTED` — what `store()` reads, KIP-892), `rocks-db.memory-mb` (optional,
  ≥ 32: pins the RocksDB pool — see **Memory** below), `rocks-db.simulated-cache.enabled` (`false`; opt-in hit-ratio
  points at ½×/1×/2×/4× the cache size), `rocks-db.backend` (`AUTO`/`FFM`/`JNI`),
  `rocks-db.metrics`, `state.format-downgrade` (`refuse` default | `wipe-and-restore` — see below). Per-store
  options go through a `RocksDBConfigSetter` (`rocks-db-config-setter`); one that raises `writeBufferSize` or
  `maxWriteBufferNumber` raises the plan's memtable bound Σ with it. A few apply on FFM only — on JNI (`AUTO` in a
  native image) `db.walCompression`, `cf.maxWriteBufferSizeToMaintain`, `read.autoReadaheadSize` and
  `table.prepopulateBlockCache` (block-cache prefill) are not applied, and set to a non-default value each logs one
  WARN; `table.useRibbonFilter` falls back to Bloom.
- **Memory — the memory plan.** RocksDB memory is not a YAML choice: the container's memory limit is the one
  input. The image's entrypoint sizes the heap from it through a **memory profile** — `balanced` (default),
  `state-heavy` (smaller heap, larger RocksDB pool), `heap-heavy` (in-memory stores, large suppress buffers), `lean`
  (small, low-throughput apps: a quarter of the first GiB for the heap; 256 MiB pods stateless, 512 MiB stateful,
  half that in a native image) — and the engine gives RocksDB what the JVM (`max(160 MiB, min(limit/4, 512 MiB))`;
  native image `max(32 MiB, min(limit/8, 256 MiB))`), the heap (brackets floored at 64 MiB, native 48) and a headroom
  (`max(32 MiB, 5 %)`) leave: one block cache shared by every store, every store's memtables accounted inside it,
  plus a native reserve (`uncommitted-max-bytes` for the epoch batches, 4 MiB per database, 32 MiB per background
  job) and a 10 % allocator slack. The profile and a fixed heap are **image settings, not YAML keys**: env
  `STOATFLOW_MEMORY_PROFILE` / `STOATFLOW_HEAP_MB`, set at build time by the plugins' `memoryProfile` / `heapMb`
  (see `stoatflow-project-setup`). In YAML, only `rocks-db.memory-mb` pins the pool; in code
  `RocksDBConfig(memory = RocksDbMemory.absolute(bytes))` (Java: `new RocksDBConfig().withMemory(RocksDbMemory.absoluteMb(mb))`);
  `RocksDBConfig.maxBackgroundJobs` / `maxOpenFiles` are nullable — `null` = from the plan (jobs: on a small pod
  stepped down to the largest count that keeps the cache at its 32 MiB floor; a pinned value is never changed). No container limit:
  one 256 MiB cache. Sizing the container (the memory report, `GET /memory`, the what-if) is in `stoatflow-operate`.
  Inside the heap, **the heap plan** (`stoatflow.memory.heap-plan.enabled`, default `true`) sizes StoatFlow's own
  pools from the heap ceiling after claiming `state.uncommitted-max-bytes`: consumer `fetch.max.bytes` /
  `max.partition.fetch.bytes`, the partition buffers' byte threshold (`processing.buffered-bytes-per-partition`
  unset), the lane queues, producer `buffer.memory` / `batch.size`, `timer-backend.max-cached-timers` (never above
  100000; a set 100000 counts as unset), `caching.max-estimated-bytes` (follows the epoch) and
  `state.restoration-pool-size` (lowered on a small heap). Any key you set wins and is claimed first; `false` keeps
  the fixed defaults. The start-up `Heap plan: …` line shows its choices and the catch-up minimum.
- **`stoatflow.dsl`** — `store-format` (`DEFAULT` | `HEADERS`): the global default for whether DSL-materialized
  stores (tables, `KTable` operators, table-table and FK join results, aggregations) persist the processing record's `Headers`
  (KIP-1271/1285). Per-store
  `Materialized.withRecordHeaders()` / `withoutRecordHeaders()` always wins. Turning headers **on** is a
  free lazy in-place upgrade; turning them **off** over a store that already carries them is a *declared
  format change* — startup refuses with an actionable message unless you set
  `state.format-downgrade: wipe-and-restore` (which rebuilds that store from its changelog: one full
  restore). An empty headers keyspace is dropped in place for free; a store with no recovery source
  (`withLoggingDisabled()`, or the changelog globally off) is refused regardless. A downgrade sheds
  persisted headers, and re-enabling headers does **not** bring them back. `store-format`, `store-suppliers-class`
  and `fk-join.*` are **build-time** settings: they reach a topology only through
  `StreamsBuilder(TopologyConfig(config))` (the runtime's `topology(builder -> …)` does
  that; a store a builder without a store type of its own builds still follows `store-suppliers-class`); a `StoatFlow` or `TopologyTestDriver` whose configuration sets one to another value than the topology was
  built with WARNs once per setting and runs the topology as built.
- **`stoatflow.changelog`** — `enabled`, `replication-factor` (-1 = broker default), `num-partitions` (3;
  per-store override via `Materialized.withChangelogNumPartitions(n)` and its siblings — prefer small
  counts, and note the count is create-time immutable), `timer-num-partitions` (-1 = inherit),
  `topic-configs` (a map of topic configs for every changelog StoatFlow creates, the timer store's included —
  Kafka Streams' `topic.*`, e.g. `min.insync.replicas: 2`; a store's `withLoggingEnabled(config)` wins, and
  `retention.ms` here never reaches a window or session store), `reconcile-topic-configs` (default `false`: an
  existing topic is never changed, one WARN lists the differences; `true` applies every configured setting that
  differs, but skips with a WARN one that could let the broker delete records a store still needs, such as a
  shorter `retention.ms`, and never replaces a compaction setting the topic has a value of its own for with
  StoatFlow's default, except a `min.`/`max.compaction.lag.ms` that conflicts with the other one you configure; needs `DescribeConfigs` / `AlterConfigs` on the topics). With
  `create-topics-if-not-exist: false`, pre-create the engine's own changelogs too — `describe()` does not list
  them: `<app>-stoatflow-watermark-changelog` (1 partition; any windowed aggregation, time-based `suppress` or
  stream-stream join), `<app>-<store>-emitfrontier-changelog` per `onWindowClose()` aggregation,
  `<app>-timer-store-changelog` when a processor declares timer types (`declaredTimerTypes()`) on a persistent timer
  backend with its changelog on.
- **`stoatflow.watermark`** — `max-out-of-orderness-ms` (10000), `idleness-timeout-ms`, `auto-interval-ms`.
  `idleness-timeout-ms` is the **default** for sources that set no `WatermarkStrategy.withIdleness(...)` of
  their own; a per-source timeout wins for that source's partitions. `0` disables idleness only for the
  sources that inherit the default, and the start-up WARN names those sources.
- **`stoatflow.ha`** — `mode` (`off` default | `active-standby`), `acceptable-recovery-lag`,
  `desired-standbys`/`max-standbys`, `failover-priority`, coordination/heartbeat knobs (see
  `stoatflow-operate`).
- **`stoatflow.kafka.{consumer,producer,main-consumer,restoration-consumer,admin}`** — freeform client passthrough
  (the user-override layer of each client's merge; `main-consumer` is Kafka Streams' `main.consumer.`, the processing
  consumer alone, over `consumer`; see `references/ks-config-mapping.md` for the per-client layers). Keys
  are dotted, exactly as Kafka spells them (`group.id`, `max.poll.records`) — they reach the client as written.
- **`stoatflow.app-configs`** — freeform map of the application's own properties (dotted; Kafka Streams'
  `originals()` beside the settings), handed with the settings to both default serdes and to every class created by
  name that implements `Configurable` (handlers, timestamp extractor, client supplier, processor wrapper, store type —
  once, when the config is built; the client supplier when it is created), returned by every context's `appConfigs()`, never to a client: a Schema Registry login (`basic.auth.*`,
  `bearer.auth.*`), `auto.register.schemas`, a subject name strategy, `schema.registry.ssl.*` (over https add
  `schema.registry.ssl.endpoint.identification.algorithm: https`, or Confluent's client skips the hostname check),
  `proxy.host` / `proxy.port`. Values from `${secret:…}`; `/config` and `StreamsConfig.toString()` mask secret-named
  keys. Not `schema.registry.url` (that is `schema-registry-url`). The Schema Registry readiness check sends the same
  login, TLS and proxy settings. `appConfigs()` hands values to user code unmasked. `Properties`:
  `stoatflow.app-configs.<key>`; code: `Builder.appConfigs(map)`. Details in `stoatflow-build-topology`.
- **`stoatflow.licence`** — `key`/`file`/`environment`/`environment-class`/`service`/`verbose-banner`, plus `source`
  (`configured` default | `registry`: adopt the one licence applied to the registry topic when the app configures
  none; env `STOATFLOW_LICENCE_SOURCE`) and `registry.topic` (default `__stoatflow_licence`, instances topic `<topic>_instances`, history topic
  `<topic>_history`; env `STOATFLOW_LICENCE_REGISTRY_TOPIC`) and `reporting.enabled` (daily usage report to
  `licensing.stoatflow.io`; unset = on for a trial, off otherwise; env `STOATFLOW_LICENCE_REPORTING_ENABLED`) (see
  `stoatflow-project-setup` for how the licence is supplied).
- **`runtime.*`** — `http` (port 8080, `debug`), `metrics` (`prefix` `stoatflow`, `naming`
  `stoatflow|kafka-streams|both`, `common-tags`), `endpoints.info` (per-field toggles), `health`
  (broker/schema-registry timeouts). A runtime builder setter (`httpConfig(...)`, `metricsConfig(...)`,
  `infoConfig(...)`, `configConfig(...)`, `healthConfig(...)`) replaces its section, in any call order.
- **Kafka Streams' class keys** — `stoatflow.default-timestamp-extractor` (`default.timestamp.extractor`),
  `stoatflow.default-client-supplier` (`default.client.supplier`), `stoatflow.processor-wrapper-class`
  (`processor.wrapper.class`): class names with a no-arg constructor, configured with the app's settings +
  `app-configs` when `Configurable`. Either spelling in `Properties`; both set to different values is refused.
- **`logging.level`** — a map of logger → `TRACE|DEBUG|INFO|WARN|ERROR|OFF`; logger names as written
  (`org.apache.kafka`), `root` for the root logger.

## Where values come from (highest first)

1. **Environment variables**
2. **`-D` system properties**
3. **`STOATFLOW_CONFIG_FILES` overlays** — comma-separated paths, **YAML only** (a `.properties` file fails the start:
   `only YAML is supported: <file> (STOATFLOW_CONFIG_FILES)`); later files win; every file must exist
4. **The bundled `application.yml`, then `application.yaml`** (`.yml` wins over `.yaml`)
5. **The defaults**

Maps merge key by key across files; a list is replaced whole by a later file. In code, `streamsConfigOverrides { … }`
is applied last, over all of these.

## Environment variables and `-D` system properties

**The rule:** a key's variable is its YAML path with every `.` and `-` replaced by `_`, upper-cased:

| Key | Variable |
|---|---|
| `stoatflow.lanes.count` | `STOATFLOW_LANES_COUNT` |
| `stoatflow.commit-barrier.interval-ms` | `STOATFLOW_COMMIT_BARRIER_INTERVAL_MS` |
| `stoatflow.bootstrap-servers` · `stoatflow.application-id` | `STOATFLOW_BOOTSTRAP_SERVERS` · `STOATFLOW_APPLICATION_ID` |
| `stoatflow.state.dir` · `stoatflow.ha.mode` | `STOATFLOW_STATE_DIR` · `STOATFLOW_HA_MODE` |
| `runtime.http.port` | `RUNTIME_HTTP_PORT` |
| `stoatflow.licence.key` (every `stoatflow.licence.*` key alike) | `STOATFLOW_LICENCE_KEY` |

StoatFlow knows every key, so it works out where each segment ends — nothing to escape.

**Pass-through maps** take the rest of the name as the entry's key, in the map's style:

| Map | One `_` in the entry is | Example variable → entry |
|---|---|---|
| `stoatflow.kafka.{consumer,producer,main-consumer,restoration-consumer,admin}` | `.` | `STOATFLOW_KAFKA_CONSUMER_MAX_POLL_RECORDS` → `max.poll.records` |
| `logging.level` | `.` | `LOGGING_LEVEL_ORG_APACHE_KAFKA_CLIENTS` → `org.apache.kafka.clients`; `LOGGING_LEVEL_ROOT` |
| `stoatflow.topology.validation` | `-` | `STOATFLOW_TOPOLOGY_VALIDATION_PRESUMED_CROSS_LANE_READ` → `presumed-cross-lane-read` |
| `runtime.metrics.common-tags` | `_` | `RUNTIME_METRICS_COMMON_TAGS_CLUSTER_NAME` → `cluster_name` |

Inside a map entry, whatever the style, `__` is a literal `_` and `___` a literal `-`:
`STOATFLOW_KAFKA_PRODUCER_APICURIO_REGISTRY_AUTO___REGISTER` → `apicurio.registry.auto-register`. Four or more
underscores in a row make the name unresolvable (it WARNs). Entries from variables are lower-cased: a key with
capitals (a class-level logger such as `io.stoatflow.core.SomeClass`) goes in YAML or a `-D` property.

**`-D<yaml.path>`** sets a key by its path as written: `-Dstoatflow.lanes.count=8`, `-Druntime.http.port=9090`, map
entries verbatim (`-Dstoatflow.kafka.producer.linger.ms=5`, `-Dlogging.level.io.stoatflow.core.SomeClass=DEBUG`), a
list index as a segment (`-Dpayments-db.hosts.1=db-2`). The JVM's own namespaces (`java.`, `user.`, `file.`,
`http.`, `os.`, `org.apache.kafka.`, …) are never read as configuration.

**Unknown names WARN once at start:** a variable under `STOATFLOW_`, `RUNTIME_` or `LOGGING_` (or the prefix of one
of the application's sections) that names no key, with the closest valid name —
`STOATFLOW_LANSE_COUNT … did you mean STOATFLOW_LANES_COUNT?` (`STOATFLOW_LICENSE_KEY` suggests
`STOATFLOW_LICENCE_KEY`). A few `STOATFLOW_*` variables are settings of the loader and the images, not keys:
`STOATFLOW_CONFIG_FILES`, `STOATFLOW_SECRETS_DIR`, `STOATFLOW_PORT`, `STOATFLOW_MEMORY_PROFILE`,
`STOATFLOW_HEAP_MB`.

## Placeholders and secrets

In a string value: `${VAR}` (a system property, then an environment variable), `${VAR:-default}`, `${env:NAME}`,
`${sys:name}`, and **`${secret:name}`** — the file `name` in the secrets directory, `STOATFLOW_SECRETS_DIR`, default
`/run/secrets` (Docker's secrets mount; in Kubernetes mount a Secret volume there, and each key becomes a file — with
`automountServiceAccountToken: false`, since on Debian/Ubuntu images `/var/run` is `/run` and the token's mount would
land inside the read-only volume; StoatFlow does not call the Kubernetes API):

```yaml
stoatflow:
  licence:
    key: ${secret:licence}
  kafka:
    producer:
      sasl.jaas.config: ${secret:jaas}
```

- File names only (`/`, `\` and `..` are refused). The content is read as UTF-8 with one trailing newline removed,
  nothing else trimmed. Read once at start: a rotated secret takes effect at the next restart.
- A missing or unreadable file fails the start naming the path, never the value — but only where a bound value uses
  it; an unresolved `${VAR}` likewise. A `${prefix:…}` whose prefix nobody registered is left verbatim.
- Values from `${secret:…}` are masked in `/config`, logs and error messages; the licence key always is.
- `STOATFLOW_SECRETS_DIR` is a variable, not a YAML key (placeholders need it before the YAML is read). One
  directory: mount the other secrets into it.
- Kafka's own config providers (`${file:…}`, `${dir:…}`) are not StoatFlow placeholders: they reach the client
  verbatim and work only when the client map names the provider (`config.providers: dir`,
  `config.providers.dir.class: org.apache.kafka.common.config.provider.DirectoryConfigProvider`,
  `config.providers.dir.param.allowed.paths`). A JVM started with `-Dorg.apache.kafka.automatic.config.providers=…`
  allows only the listed provider classes. `${secret:…}` works in every value with no per-client setup — prefer it.

## Typos and strict mode

- A key under `stoatflow`, `runtime` or `logging` that nothing reads WARNs once with the closest key
  (`stoatflow.lanse: … did you mean stoatflow.lanes?`). A Kafka Streams key there, as a `STOATFLOW_…` variable or as
  `-Dstoatflow.…` WARNs with what it is in StoatFlow: ignored and why (`num.standby.replicas`, `client.id`), the
  StoatFlow key to set (`num.stream.threads is stoatflow.lanes.count here`), or the client section it belongs under. One
  under `stoatflow.app-configs` WARNs too: it reaches the serdes and `appConfigs()` and sets nothing in StoatFlow. A misspelt top-level section that nothing binds WARNs at
  start: a near-miss of `stoatflow` (`stoatflw:`) as soon as the plugins and topology code have run (its keys are
  ignored, the bootstrap servers among them), one of `runtime` or `logging` once the application has started (a
  section bound during the start counts); `log-ging:` binds as `logging`. The application's own sections are left
  alone.
- A dashed Kafka client key whose dotted form is a real client config (`group-id`) WARNs
  `stoatflow.kafka.consumer.group-id: did you mean group.id?` — and still reaches the client as `group-id`, where it
  does nothing. Dashed keys that are not client configs (Apicurio's `apicurio.registry.auto-register`) pass
  silently.
- **`stoatflow.config.strict: true`** (default `false`; or `STOATFLOW_CONFIG_STRICT=true`) fails the start on an
  unread key or a dashed Kafka client key instead of WARNing; a variable and an `app-configs` key only WARN.

## The application's own configuration

An application's own top-level sections (`payments-db:`, `llm:`) live in the same files and take the same sources,
variables, `-D`, placeholders and error reporting. Bind them to a Kotlin data class or a Java record with
`io.stoatflow:stoatflow-config` (package `io.stoatflow.config`; `stoatflow-runtime` brings it in), and hand the same
`Configuration` to the runtime:

```kotlin
data class PaymentsDb(val url: String, val user: String, val password: Secret, val maxPoolSize: Int = 10)

val configuration = Configuration.load()                        // StoatFlow's standard sources
val db = configuration.bind<PaymentsDb>("payments-db")
StoatFlowRuntime.fromConfig(configuration, topologyBuilder = { builder -> buildTopology(builder, db) }).start()
```

`PAYMENTS_DB_MAX_POOL_SIZE=20` or `-Dpayments-db.max-pool-size=20` overrides a key; a bind reports every problem at
once, each with its path and origin. Java records, maps from variables (`@ConfigMapKeys`), types, validation, custom
sources and resolvers, plugins and tests: `references/app-configuration.md`.

## Rules

- **Never invent a key** — validate against the schema / `references/config-reference.md`.
- `commit-barrier.timeout-ms` **must be greater than** `commit-barrier.interval-ms` capped at `max-interval-ms` (a
  seed above `max-interval-ms` is capped with a WARN, so a ported `commit.interval.ms: 60000` starts). To commit less
  often raise `min-interval-ms`, with `max-interval-ms` at least as high — `max-interval-ms` alone changes nothing
  while commits are fast. Keep both below `timeout-ms` (the producer's transaction timeout, capped by the broker's
  `transaction.max.timeout.ms`, 15 min by default), and `commit-stall.threshold-ms` +
  `commit-stall.poll-interval-ms` + `max-interval-ms` below it (`max-interval-ms` under 10 s at the defaults), or a
  WARN at start, under either guarantee; under exactly-once a `min-interval-ms` at or above `timeout-ms` WARNs too
  (every transaction outlives `transaction.timeout.ms`). `max-interval-ms` must be positive.
- Precedence (highest first): environment variables → `-D` system properties → `STOATFLOW_CONFIG_FILES` overlays
  (YAML only) → the bundled `application.yml` → `application.yaml` → defaults; code `streamsConfigOverrides` wins
  last.
- A variable is the key's path with `.` and `-` as `_`, upper-cased (`STOATFLOW_LANES_COUNT`) — never invent another
  separator.
- Kafka client keys are dotted (`group.id`), never dashed.
- The website reference page is curated (not exhaustive); the **schema is authoritative** — so is
  `references/config-reference.md`.

## See also

- `references/config-reference.md` — the complete generated key list (type / default / description)
- `references/ks-config-mapping.md` — Kafka Streams `Properties`/`StreamsConfig` → StoatFlow adapter
- `references/app-configuration.md` — binding the application's own sections (Kotlin + Java), the builder, plugins
- `references/stoatflow-primer.md`
- Website: <https://stoatflow.io/docs/configuration> · <https://stoatflow.io/docs/configuration/runtime-config> ·
  <https://stoatflow.io/docs/runtime/custom-configuration> ·
  <https://stoatflow.io/docs/reference/configuration-reference>
