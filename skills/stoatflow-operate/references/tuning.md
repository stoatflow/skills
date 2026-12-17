# Tuning levers

Most of StoatFlow self-tunes; touch these when a symptom demands it. Every key can also be set by an environment
variable — its YAML path with every `.` and `-` as `_`, upper-cased (`stoatflow.lanes.count` →
`STOATFLOW_LANES_COUNT`, `stoatflow.commit-barrier.min-interval-ms` → `STOATFLOW_COMMIT_BARRIER_MIN_INTERVAL_MS`,
producer `linger.ms` → `STOATFLOW_KAFKA_PRODUCER_LINGER_MS`) — or a `-D` system property with the path as written
(`-Dstoatflow.lanes.count=8`).

## Goal recipes

Measured on StoatFlow's benchmark apps on 8-core pods, against the defaults (2 `PLATFORM` lanes per
sub-topology, zstd output, the self-tuning barrier, `linger.ms` 20). Keys go under `stoatflow:`; the producer
recipes go in the `kafka.producer` map (`linger.ms: 50`, `compression.type: lz4`).

| Goal | Recipe | Measured trade-off |
|---|---|---|
| Low latency, stateless or exactly-once | `commit-barrier.interval-ms: 250`, `min-interval-ms: 130`, `interval-factor: 1.2` | P99 −8…−17 % on the stateless apps (EOS), same CPU; more commits per second |
| Low latency, stateful, eager emission | `lanes.count` = cores / 2 (4 on 8 cores) | P99 −10…−14 %, CPU +23…+49 % (word-count) |
| High throughput, CPU-bound stateful | raise `lanes.count` toward the cores (or `withNumberOfLanes(n)`) when lag grows with the CPU idle; signal: `stoatflow.lane.queue.size` near `stoatflow.lane.queue.capacity`, rising `stoatflow.lane.queue.full.total` | 2 lanes topped out word-count at ~15,000–20,700 lines/s on 8 cores; each lane costs CPU per record; KS runs 1 stream thread by default |
| Consistent, cheap aggregations | `emit.mode: on-barrier` + `commit-barrier.min-interval-ms: 250` — one update per key per commit (semantics) | word-count −42 % CPU, −57 % P99 against the defaults at 25 % load |
| Resource saver, high-volume stateless | producer `linger.ms: 50` | −14…−17 % CPU, +11…+34 % P99; not for word-count (−6 %, noise) |
| Resource saver, high-volume at-least-once output | producer `compression.type: lz4` | −30 % CPU, 1.8–2.1× bytes, +23 % P99, ~+1 GB memory; not under EOS (P99 ×2.3); **JVM only** (no lz4 in native images) |
| Resource saver, small pod, stateless | `lanes.count: 1` | −3…−34 % CPU; P99 doubles near one lane's capacity |
| Blocking I/O in user code | many lanes + `lanes.thread-type: VIRTUAL` (engine-wide) | throughput ≈ lanes ÷ call latency |
| At-least-once, stateless | `processing.dispatch-mode: DIRECT`, `processing.direct-dispatch-threads: 2` — **experimental**; `AUTO` picks it for an eligible topology | 0.80 vs 1.06 cores on LANE at 7,000 msg/s; refused under EOS |
| Large state, RocksDB-heavy | a larger block cache: memory profile `state-heavy` (env `STOATFLOW_MEMORY_PROFILE`, or the build's `memoryProfile`) or a larger container limit — check the `block-cache` verdict first | a 4× larger cache measured −17 % CPU on the join chain at the same latency, the cache full at both sizes |
| Resource saver, small low-rate app | memory profile `lean` in a small pod — 256 MiB stateless / 512 MiB stateful (a few stores) on the JVM — or the native image at 128 / 256 MiB (see Small pods) | at ~50 records/s: JVM 160–215 MiB resident, native 16–55 MiB; higher rates not measured at these sizes |

## Lanes (parallelism)

`stoatflow.lanes.count` — default `max(2, CPU cores / 4)` per sub-topology (2 up to 11 cores, 3 at 12, 4 at
16); a table-table join's merge chain gets twice the count, at most the cores and never fewer (it decides every result
of the join, which its two input sides once shared — the startup `Record lanes:` line lists them), unless an input of
the join sets its own count with `withNumberOfLanes` (`Consumed`, `Grouped`, `Repartitioned`): then the merge chain
takes the largest such count, as set;
`stoatflow.lanes.thread-type` — default `PLATFORM`. Two lanes measured the cheapest from 1.5 to 8 cores.
Raise the count toward the cores when a CPU-bound stateful sub-topology lags while the CPU is idle; for
**I/O-bound** work (blocking calls) go **4×–8× cores with `thread-type: VIRTUAL`**. The thread type is
engine-wide; punctuation lanes are always virtual; a sub-topology with more `PLATFORM` lanes than cores logs a
WARN at startup, and the `Record lanes: …` INFO line shows each count, the thread type and their source.
Skewed keys won't benefit (per-key ordering pins a key to one lane). Fixed at startup — changing it needs a
restart. `stoatflow.lanes.queue-capacity` is the backpressure buffer per lane: unset, the heap plan sizes it — up to
4096 records per queue, bounded in bytes by the queue's share of the lane budget (an empty queue always takes one
record); set, that many records and no byte bound (300 with the heap plan off). A record crossing into another
sub-topology after a re-key is priced by its own value — exact for `byte[]` / primitives, a `String` at its length
times the crossing's sampled bytes per char, the size it was read with when forwarded unchanged, else a sample serialized with the value serde Kafka Streams would write the
repartition topic with (`Grouped`, `Repartitioned`, `StreamJoined`, `Joined` or `Materialized`, else the stream's, else
`default.value.serde`): the first 16 records, then at most 1 in 64 and ten a second per crossing, one sample at a time
(a lane that finds one running prices at the mean rather than wait; the sampling lane runs the serde inline, so a
schema registry that does not answer stalls it until it answers, as at a source or a sink) — a few ns a record,
never a serialize per record; unchanged values are sampled too, so one grown in place is repriced. A schema-registry
serde looks up or registers each crossing's value subject (the serdes reference lists them). No serde can write the
value (a typed value under the unset `ByteArray` default, a serde refusing the type, a subject missing under
`auto.register.schemas=false`): one WARN naming the crossing, the subject and the fix (`Grouped.with` /
`Repartitioned.with` / `default.value.serde`, or register the subject), priced at the input topic's mean value size until
the next start. The serde fails transiently (registry or network outage): the crossing keeps its sampled
mean and retries with a back-off; before it has one, a lane forwarding those records waits once the queue holds 285
(the pre-heap-plan depth). Lane count is
**decoupled from the input partition count**.

## Commit cadence (self-tuning)

The barrier cadence self-tunes between bounds you set — you don't set the exact interval:

```yaml
stoatflow:
  commit-barrier:
    interval-ms: 500        # seed
    min-interval-ms: 150
    max-interval-ms: 5000
    interval-factor: 1.5
    timeout-ms: 60000       # SAFETY bound, not a cadence knob (must be > interval-ms capped at max-interval-ms)
```

Lower the bounds for latency-sensitive work; raise them for throughput (fewer, larger transactions).
`timeout-ms` cascades to the producer's `transaction.timeout.ms` / `max.block.ms` and bounds its `delivery.timeout.ms`:
`timeout-ms` itself under at-least-once; under exactly-once it ends 5 s before `stoatflow.commit-stall.threshold-ms`
(40 s by default, never below `linger.ms` + `request.timeout.ms`, about 30 s), so a batch the commit waits for expires
before the stall watchdog stops the app, when the epoch's records left within about 3 s of its barrier (later, the
watchdog stops it first and the restart resolves it). Expired outputs under a production handler that routes
asynchronous failures (a custom one, or the default one with a dead-letter topic) then replay their epoch in place; an
expired changelog record, dead letter or output under any other handler stops the app with the offsets held. To ride out a longer broker outage raise the
threshold and `timeout-ms` together (the threshold must stay below it).
Epoch size (`commit-barrier.max-epoch-records`, default no cap) normally stays untouched.

## Memory & uncommitted state

- `stoatflow.state.uncommitted-max-bytes` — default unset: derived from the heap, a quarter of the heap ceiling, at
  least 16 MiB and at most 256 MiB (every heap ≥ 1 GiB gets 256 MiB; an explicit value — YAML, KS's
  `statestore.uncommitted.max.bytes`, the builder — always wins). A backstop: exceeding it fires an early
  `MEMORY_PRESSURE` commit barrier. **Lower it if you see OOMKills.** It counts twice: held on the heap, and reserved
  again beside RocksDB's block cache for the commit's native write batch (the plan's epoch-batch term). Defaults with
  the `balanced` profile: 1 GiB container (512 MiB heap) → 128 MiB, 2 GiB (819) → ~205 MiB, 4 GiB (1434) and up →
  256 MiB; `lean` 256 MiB (64 MiB heap) → 16 MiB, 512 MiB (128) → 32 MiB. The heap plan claims it from the heap before
  its other pools. Starting points for raising it, never benchmarked (in the 2026-12-06 lean-cluster runs — exactly-once,
  four benchmark apps, 512 MiB to 14 GiB — the default held every app's latency; raising it was not measured): 8 GiB (2048 MiB heap) → 256–512 MiB, 16 GiB (3277 MiB) → 512 MiB–1 GiB — raise it only while
  `MEMORY_PRESSURE` barriers end most epochs and the heap has room (`heap-heavy` or `STOATFLOW_HEAP_MB` for more heap;
  the heap plan WARNs when an explicit cap and the other keys you set claim more than the heap leaves; with the heap
  plan off, the memory plan WARNs instead when the heap ceiling is below the cap + 48 MiB). Timer writes count toward it too, on every timer backend,
  so a topology that registers many timers per record can fire these barriers even with no other state store.
  Under exactly-once the output held back while a commit runs counts too (a thread past the barrier keeps the next
  epoch's records until that commit is done), so high fan-out with large output records or slow commits can trip the
  cap with no state store at all; held output never fires a barrier — dispatch pauses until the commit completes
  (`stoatflow.dispatcher.stall.latency`).
  KS's `statestore.uncommitted.max.bytes` sets the same cap (its `-1`/disable is refused); KS's default is a fixed
  64 MiB, StoatFlow derives it from the heap — a committing epoch stays in memory until flushed while the next
  accumulates, and the cap also bounds the epoch size. Watch `stoatflow.barrier.epoch.uncommitted.bytes` (the state total the cap applies to, the persistent
  timer store included), `stoatflow.store.uncommitted.bytes{store_name}` (which store drives `MEMORY_PRESSURE` commits;
  the timer store's share is the total minus their sum) and, under exactly-once, `stoatflow.eos.send.buffer.bytes` (the
  output held during a commit, counted with the state total).
- `stoatflow.caching.{max-estimated-bytes (unset: follows `uncommitted-max-bytes`, 256 MiB with the heap plan off),
  max-entries (unbounded)}` — per-store cache caps → `CACHE_PRESSURE` early commit; a cap at or above
  `uncommitted-max-bytes` never binds.
- RocksDB memory follows **The memory plan** below; `stoatflow.rocks-db.memory-mb` pins the pool.
- `stoatflow.rocks-db.backend` — `AUTO` (FFM on JVM, JNI on native). If you force `JNI` on the JVM, keep the
  lanes on `PLATFORM` threads (the default): a JNI call pins a virtual thread's carrier.
- `stoatflow.rocks-db-config-setter` — per-store RocksDB options. The write-ahead log is off by default (the
  changelog is the WAL); while it is, keep `options.db.atomicFlush` on (turning it off WARNs: offsets could reach disk
  ahead of data) and leave `options.write.sync` false (true refuses the store's open — RocksDB rejects synced writes
  without a WAL). A few options apply on the FFM backend only: on JNI (native images) `db.walCompression`,
  `cf.maxWriteBufferSizeToMaintain`, `read.autoReadaheadSize` and `table.prepopulateBlockCache` (block-cache prefill,
  off by default) are not applied — set to anything but the default, each logs one WARN naming it — and
  `table.useRibbonFilter` falls back to Bloom. `table.blockAlign` applies on both, but RocksDB refuses it while any
  level is compressed. A setter that raises `writeBufferSize` or `maxWriteBufferNumber` raises the plan's memtable
  bound Σ with it.
- Disk shape is fixed, never derived from memory: `writeBufferSize` 16 MiB, `maxWriteBufferNumber` 2,
  `targetFileSizeBase` 64 MiB, `maxBytesForLevelBase` 256 MiB (measured: 4 MiB buffers write ~2.2× the compaction
  bytes of 16 MiB). Compression per level: L0 and the level L0 compacts into
  uncompressed, LZ4 below, the bottom level ZSTD. `maxBytesForLevelBase` is per store (and per window/session segment):
  a store under 256 MiB keeps all its data in one level, uncompressed, as Kafka Streams does.

## The memory plan

The container's memory limit `M` is the one input; StoatFlow derives the split.

- **The entrypoint** (JVM and native images) sets aside the JVM's own memory — `jvm = max(160 MiB, min(M/4,
  512 MiB))` on the JVM (G1, metaspace and the code cache measured 130–150 MiB resident on small pods; `M/4` from
  640 MiB up), `max(32 MiB, min(M/8, 256 MiB))` in a native image (no metaspace, no JIT) — and `headroom = max(32 MiB,
  5 % of M)` (5 % from 640 MiB up), sets `-Xmx` from the memory profile's brackets (floored at 64 MiB, native 48 MiB)
  or `STOATFLOW_HEAP_MB` (any value), `-XX:MaxDirectMemorySize = clamp(3 % of M, 64, 128 MiB)`,
  `-Djdk.nio.maxCachedBufferSize=262144`, and exports `MALLOC_ARENA_MAX=2` unless set. Brackets — share of each slice
  (first GiB / 1–4 / 4–16 / above 16 GiB): `balanced` (default) 50/30/15/10 %, `state-heavy` 50/15/8/5 %, `heap-heavy`
  60/70/75/80 %, `lean` 25/30/15/10 % (small, low-throughput apps). Log lines:
  `StoatFlow heap sizing: source=cgroup-v2, total=16384 MiB, profile=balanced, jvm=512 MiB, headroom=819 MiB,
  heap=3277 MiB (-Xmx3277m), direct=128 MiB (-XX:MaxDirectMemorySize), MALLOC_ARENA_MAX=2`; a 256 MiB `lean` pod:
  `StoatFlow heap sizing: source=cgroup-v2, total=256 MiB, profile=lean, jvm=160 MiB, headroom=32 MiB, heap=64 MiB
  (-Xmx64m), direct=64 MiB (-XX:MaxDirectMemorySize), MALLOC_ARENA_MAX=2`.
- **The engine** gives RocksDB `M − jvm − heap ceiling − headroom` (or `stoatflow.rocks-db.memory-mb`) and splits it:
  a native reserve (epoch batches = `state.uncommitted-max-bytes`, 4 MiB per database, 32 MiB per background job),
  a 10 % allocator slack, and the block cache `(pool − reserve) / 1.1`, shared by every store, 10 % high-priority
  for index/filter blocks. Every store's memtables are accounted inside the cache by a write-buffer manager whose
  limit is Σ (each written column family's 16 MiB × 2; a segmented store counts every live segment; the on-disk timer store one
  family per declared time domain — named timers' up to three families are not counted, up to 96 MiB under); it never stalls
  a write — RocksDB's per-column-family limit is the hard bound. Background jobs = `clamp(ceil(cores/2), 2, 8)`,
  stepped down to the largest count that keeps the cache at its 32 MiB floor, never below two — RocksDB runs a flush
  and a compaction at one job as at two, so the reserve counts at least two (the plan line says why it stepped, e.g.
  `3 background jobs (16 CPUs; the formula's 8 would leave the cache below its floor)`); a pinned `maxBackgroundJobs`
  is never changed (a pinned 1 reserves two);
  open files unlimited from `RLIMIT_NOFILE ≥ 65,536`, else `max(64, nofile / (2 × databases))`.
- `balanced` at standard sizes (MiB: JVM / heap / headroom / RocksDB pool): 1 GiB 256 / 512 / 51 / 205 (15 stores:
  cache at its 32 MiB floor with a WARN, 2 background jobs); 2 GiB 512 / 819 / 102 / 615 (15 stores: cache 260, WARN); 4 GiB 512 / 1434 / 205 / 1945; 8 GiB 512 / 2048 / 410 / 5222; 16 GiB 512 / 3277 /
  819 / 11776; 64 GiB 512 / 8192 / 3277 / 53555. A 15-store topology on 16 GiB: reserve 380, slack 1036, block
  cache 10360, memtables ≤ 480 inside it. Start-up line: `Memory plan: container 16384 MiB (cgroup-v2), heap ceiling
  3277 MiB (balanced), RocksDB 11776 MiB → block cache 10360 MiB (memtables ≤ 480 inside it: 15 column families),
  native reserve 380 MiB (epoch batches 256, 15 databases 60, 2 jobs 64), allocator slack 1036 MiB; 2 background jobs
  (4 CPUs); open files unlimited (nofile 1048576)`.
- **No cgroup limit:** no plan — one 256 MiB cache, nothing reserved (bare-metal Linux still sizes the heap from
  `/proc/meminfo`; otherwise `-XX:MaxRAMPercentage=75`, native `-XX:MaximumHeapSizePercent=75`).
- **Start-up WARNs** (one each): a pinned pool over what the container leaves; a native reserve leaving < 32 MiB of
  cache (the cache falls back to 32 MiB; overcommitted); Σ above the cache (the worst case, every column family's
  memtables full at once — measured under 40 % of Σ in steady state, ~25 % in a catch-up; if reached they would overrun
  the cache by the difference, which nothing reserves: a larger pod, fewer stores or smaller buffers in a setter where
  that margin matters); a cache that holds Σ but not 64 MiB more (a performance note: at Σ the memtables crowd out the data blocks); with the heap plan off, a heap ceiling below `uncommitted-max-bytes` + 48 MiB (the heap plan's
  WARNs below replace it); a second
  StoatFlow engine in the JVM in a limited container (it takes the 32 MiB cache floor outside the plan; overcommitted
  by at least that — without a limit every engine gets the 256 MiB fallback cache); a `tmpfs`
  state directory (`emptyDir` `medium: Memory` — its bytes count against the limit, unreserved); open-files limits
  that together pass `RLIMIT_NOFILE` (each database at least 64; many databases or segments → `Too many open files`
  under compaction: raise `ulimit -n` / the runtime's `nofile`, or fewer databases). Segments opening
  later re-check the reserve and Σ (one WARN).
- **Pinning:** heap — `STOATFLOW_HEAP_MB` / the plugins' `heapMb` / your own `-Xmx`; pool —
  `stoatflow.rocks-db.memory-mb` or `RocksDBConfig(memory = RocksDbMemory.absolute(bytes))`; jobs / open files —
  `RocksDBConfig.maxBackgroundJobs` / `maxOpenFiles` (`null` = from the plan). Every store opens with the plan's jobs
  and open files, then its `RocksDBConfigSetter` (one store's setter value stays that store's); the reserve counts the
  most jobs any store then runs. The plan is per process: several JVMs in one container each plan against all of `M`;
  in one JVM, a pinned pool in a limited container holds the plan too (a later engine takes the cache floor).

## The heap plan

The memory plan sets the heap; the heap plan (`stoatflow.memory.heap-plan.enabled`, default `true`) sizes StoatFlow's
own pools inside it at start, from the heap ceiling (`-Xmx`, the brackets or `STOATFLOW_HEAP_MB`), the topology, the
cluster's brokers and partitions and the observed record sizes:

- **Epoch** `state.uncommitted-max-bytes`, claimed first; the rest is shared by **input** (consumer `fetch.max.bytes`,
  `max.partition.fetch.bytes`, the partition buffers' byte threshold — the partitions share one byte budget, each
  keeping half its even share, none taking more than four shares; recomputed on an assignment change), **lanes** (a
  byte gate on every queue of up to 4096 records), **output** (producer `buffer.memory`, `batch.size`), **timers**
  (`max-cached-timers`, never above 100000) and the **reserve** (the app's own heap state: in-memory stores, an FK
  join's in-memory reverse index — kept only where it fits half the reserve, unless
  `fk-join.use-reverse-index-cache: true`). It also caps each caching store at the epoch (`caching.max-estimated-bytes`)
  and lowers the restore workers (`state.restoration-pool-size`) on a small heap.
- **A key you set always wins** and is claimed first (`timer-backend.max-cached-timers: 100000`, its default, counts as
  unset); `processing.buffered-records-per-partition` / `buffered-bytes-per-partition` set bound the buffers in place
  of the plan's input share. `false` keeps every fixed default (lane queues 300 records, no byte bound on buffers,
  fetch 50 MiB / 10 MiB, `buffer.memory` 256 MiB, `batch.size` 256 KiB, 100000 timers, cores × 2 restore workers).
  The TopologyTestDriver always runs the fixed values.
- **Log lines:** INFO `Heap plan: ceiling … MiB → …` (every pool, what it sizes, the **catch-up minimum** — the
  smallest heap at which a restart into a backlog fits); WARN `Heap plan: the heap ceiling … MiB is below this
  topology's catch-up minimum of ~… MiB …` (fixes: `STOATFLOW_MEMORY_PROFILE=balanced`, `STOATFLOW_HEAP_MB`, a larger
  pod, smaller records or fewer partitions — reviewed once the first records show their size, one WARN); WARN when the
  keys you set claim more than the heap leaves; `Heap state after restore: …` (in-memory stores and FK indexes against
  the reserve, WARN with the largest past it). With the heap plan off: `Heap plan: off (…)`.
- `/config` shows the client sizes the plan chose, `GET /memory` the heap pools, `GET /memory/what-if` the heap plan at
  another size.

## Sizing memory

The goal is the smallest limit at which the container, the heap and the native memory stay comfortable, not the largest; the block cache may run `tight` when the read latency it costs is acceptable (trade the cache, never the container). `GET /memory` returns the plan,
each pool's verdict, `fitsMib` (the smallest limit at which every pool holds what it uses: 2 × heap after-GC peak — each
heap pool after the latest collection that covered it, so G1's young collections count the old generation — the
measured native residue less the JVM's own unseen memory (unmeasured, without a cgroup: the plan's reserve at that size), the cache's need + Σ with the slack, solved back through the
brackets; the cache's need is what it holds — capacity − Σ, at most the working set — when its verdict is comfortable
or oversized, the working set when tight/starved/unknown, the simulated points first), `slackMib` and a profile
hint (e.g. heap oversized and cache starved → `state-heavy`) — the hint reads the steady state; a stateful app's
oversized heap is catch-up headroom, so test a catch-up before taking it.

| Verdict | Heap (after-GC peak) | Block cache | Memtables | Native residue | Container (anon memory) |
|---|---|---|---|---|---|
| oversized | < 25 % | working set fits in < 70 % of the data capacity | — | — | — |
| comfortable | 25–60 % | data hit ratio ≥ 0.95, or the working set fits | no stalls, L0 below the slowdown trigger | within its budget | < 85 % |
| tight | 60–80 % | 0.85–0.95, cache full | stalls, or L0 ≥ 20 | up to 1.5 × the budget | 85–95 % |
| starved | > 80 %, or GC pauses > 5 % (concurrent ZGC/Shenandoah cycles not counted) | < 0.85, cache full, working set > 2 × capacity | sustained stalls, or L0 ≥ 36 | beyond 1.5 × the budget | > 95 %, a `memory.high`/`oom` event, or the valve active |

The data hit ratio comes from ticker-only RocksDB statistics, on by default (no `statistics-enabled` needed). The report samples from start-up on, a restore included. One
`Memory report: …` INFO line every 15 minutes while any verdict is tight or starved (WARN while the valve is active); one `… could run in a smaller container …` INFO line, at most every 6 h, when a whole window shows the container comfortable and `fitsMib` ≥ 25 % below the limit. The thresholds are a first calibration: full = 95 % of capacity, the hit ratio needs 1,000 lookups per window, sustained stalls = > 1 % of the window. A native image publishes no heap occupancy after GC: there the heap verdict is `unknown` and `fitsMib` stays empty.

- **Why cache usage alone misleads:** an LRU cache fills to capacity whenever the data is larger — a full cache reads
  the same at 1 GiB and 4 GiB. Need shows in the hit ratio at other sizes and the working set (the cache verdict,
  `fitsMib`, the simulated points); resident memory misleads the other way (native memory no RocksDB statistic
  reports — the residue and the container verdict).
- **By limit** (default): a generous limit → a representative load with a restart and a restore → read the verdicts
  and `fitsMib` → **the squeeze**: step the limit down ~15 % at a time while the container stays `comfortable`, no pool turns
  `starved` and the residue stays no worse than `tight`, and P99 holds; keep one step above the last good one.
- **By cache:** find the cache from measured hit ratios (simulated points, or runs at two or three sizes) → pin it
  (`stoatflow.rocks-db.memory-mb` / `RocksDbMemory.absolute`) → `GET /memory/what-if?cache=<MiB>` for the limit → set
  it and run the same load.
- **The check, both ways:** the container verdict `comfortable`, no pool `starved` (a starved cache only by choice),
  the residue no worse than `tight` and not growing, no `memory.high`/`oom` event — over a window with the daily peak,
  a restart and a restore. Observe ≥ 24 h with `max_over_time` (the report's own window is 15 minutes), and through a
  catch-up after downtime: every input buffer fills at once — the fetch, each partition's buffer, each lane's queue,
  the epoch cap — none in `fitsMib`. The heap plan sizes them so a catch-up fits the heap down to the `Heap plan:`
  line's catch-up minimum (measured: a 14-store join app restarted into a backlog caught up on a 1 GiB `lean` pod's
  256 MiB heap with 126 MiB live, where the same pod with the heap plan off crash-looped on its heap; on 4 GiB
  `balanced` in less than half the 1,434 MiB heap) — still test a restart into a backlog the length of your longest
  outage, and never shrink the heap below the catch-up minimum.
- **Reading a restore:** on a small pod the heap can read `starved` while the JVM's first minute is mostly GC (judge
  its after-GC peak), and the memtables read `starved` right after while compaction works off the restore's L0 files —
  neither is a short pool; a restore holds native memory outside the block cache (up to ~2× RocksDB's reserve at 1 GiB,
  14 stores), carried by the residue's budget and the headroom.
- **Starting sizes:** stateless 256 MiB JVM / 128 MiB native (`lean`; at ~1,000 msg/s heap, container and residue read `tight`;
  at 512 MiB heap and container are comfortable, the residue stays `tight` — healthy; measured `comfortable` from
  768 MiB, where the JVM share grows past 160 MiB); stateful with a few stores 512 MiB–1 GiB (`lean`); many stores or GBs of state:
  `GET /memory/what-if?cache=<hot data MiB>`; unknown: 4 GiB `balanced`, then squeeze. Porting from Kafka Streams:
  `?cache=<the fleet's summed block caches>`; do not sum the fleet's heaps.
- **Deliberate under-provisioning:** a `tight` (even `starved`) block cache costs read latency and CPU and is a valid
  choice while lag stays flat and P99 meets its objective; a `tight`/`starved` container, a `starved` heap or residue,
  or valve steps in steady state end in OOM kills and restores — never accept those. A restart with no
  `OutOfMemoryError` in the log: `kubectl describe pod` (OOMKilled vs liveness-probe events) — on 1–2 CPUs during a
  restore usually the probe (startup probe, `timeoutSeconds: 3`).
- **What-if:** `GET /memory/what-if?limit=4096 | cache=2048 | heap=1536 [&profile=state-heavy]` — at most one size
  (MiB); none → the running plan, `/memory`'s (its heap the JVM's own; also without a limit); 400 for a bad question, 503 before start; changes nothing. 15-store example: `?cache=2048` → 4,955 MiB (heap 1,562, pool 2,633).
- **Simulated cache points** (`stoatflow.rocks-db.simulated-cache.enabled: true`, opt-in): RocksDB's SimCache around
  the block cache reports the hit ratio caches of ½×, 1×, 2× and 4× the size would have, one 15-minute window per size
  (its first 5 minutes warm up),
  without allocating that memory (`GET /memory` `simulated`, `stoatflow.memory.cache.simulated.hit.ratio{capacity}`);
  `fitsMib` and the what-if use them (the smallest simulated size within 0.01 of the best simulated ratio — compared
  with each other only: they count every block lookup, the real cache data blocks alone). The plan reserves the
  simulated cache's own entries while it is on (~100 B per block at the 4× step: ~10 % of the cache with 4 KiB
  blocks; `simulated cache` in the plan line's native reserve, `simulated-cache` in `/memory`'s plan). Both backends; Linux (glibc) and macOS only — elsewhere one WARN and they stay off.
- **Native residue** = cgroup anonymous memory − heap committed − JVM non-heap committed − direct and mapped buffers −
  RocksDB's accounted memory (cache usage, table readers): `stoatflow.memory.native.unaccounted.bytes`. Its budget:
  the plan's native reserve + allocator slack, plus the part of the JVM's native share its own memory pools (MXBeans)
  do not report (GC structures, thread stacks) — so a stateless app in a limited container gets a residue verdict too.
  A growing residue is fragmentation or native memory outside every pool.
- **Pressure valve:** above 90 % anonymous memory of the limit, or rising `memory.high` events, the engine lowers the
  block cache 20 % per step (at most every 30 s, floor 32 MiB), WARNs each step, and raises it back in 10 % steps
  after 5 minutes below 80 %. Both backends. A step is taken only when it can evict at least 1 MiB — it evicts from
  the evictable part (usage less memtable reservations and pinned blocks) down to the lowered capacity, so a full
  cache is stepped whatever share is pinned; the step WARN says `(up to N MiB evictable)`. Once the cache can give no
  more (at its floor, holding no more than a step leaves, or all memtables and pinned blocks) it WARNs once that the
  memory is outside it. `stoatflow.memory.valve.steps.total`; a stepping
  valve means the container is too small — raise the limit or lower the heap.

## Small pods

- **Profile `lean`** (`STOATFLOW_MEMORY_PROFILE=lean`; Gradle `memoryProfile.set("lean")`; Maven
  `stoatflow.docker.memoryProfile=lean`): a quarter of the first GiB for the heap, then as `balanced` — for small,
  low-throughput apps.
- **Smallest documented pods** (the memory plan fits, no overcommit WARN; the heap plan's catch-up WARN fires, below), with `lean` — MiB: JVM / heap / headroom / RocksDB
  pool → cache:
  JVM stateless 256 → 160 / 64 / 32 / — ; JVM stateful 512 (2 stores, 4 CPUs) → 160 / 128 / 32 / 192 → cache 80
  (`uncommitted-max-bytes` 32); native stateless 128 → 32 / 48 / 32 / (16 unused); native stateful 256 (2 stores,
  2 CPUs) → 32 / 64 / 32 / 128 → cache 36 (`uncommitted-max-bytes` 16). Below them the plan WARNs (a stateful JVM app
  at 384 MiB falls to the 32 MiB cache floor, 1 job); on `balanced` a 512 MiB stateful pod gives the heap 256 MiB and
  leaves RocksDB 64 MiB — too little. Both stateful rows log a Σ WARN (2 stores × 16 MiB × 2 = 64 MiB): the JVM
  row's 80 MiB cache holds Σ but not 64 MiB more, the native row's 36 MiB cache is below it — the worst case, not an
  overcommit. These sizes hold an app with a few stores: with 14 stores (Σ 448 MiB) and 2 CPUs, at 1 GiB (cache 251 MiB)
  a full restore of 34 M records took ~9 min and steady state at 100 msg/s ran stall-free; at 512 MiB the cache sits
  near its 32 MiB floor and the restore crawled (3 of 14 stores in 10 min) — recommend a larger pod. On 1–2 CPUs a restore saturates them:
  recommend a startup probe covering the restore and liveness `timeoutSeconds` ≥ 3 (a 1 s timeout restarted the 1 GiB
  restore every few minutes). `GET /memory/what-if?limit=…` shows the
  plan and its WARNs at any size.
- **These sizes are for a steady rate, not a catch-up.** Every heap above is below the heap plan's catch-up minimum
  (~196 MiB stateless, ~264 MiB stateful at 1 KiB records, 3 brokers, 6 partitions; more with more partitions, lane
  queues or larger records): every heap pool runs at its floor and the start WARNs `Heap plan: the heap ceiling … is
  below this topology's catch-up minimum …`. The floors are below the pre-heap-plan fixed sizes (1 MiB fetch per
  broker vs Kafka's 50 MiB default). Measured on the native image, nothing set by hand: at 128 MiB a stateless app
  caught up 200k records of 1 KiB in 6 s, at 256 MiB a word count 200k lines in 20 s, containers ≤ 88 / 118 MiB, no
  OOM kill — a measurement, not a promise: below the WARN's minimum a catch-up is not promised. An app that must catch up after downtime needs
  the heap the WARN names: `GET /memory/what-if?heap=<MiB>` gives the smallest pod, `STOATFLOW_HEAP_MB` sets it.
- **Recommend the native image at 256 MiB and below.** Measured at ~50 records/s in local Docker: JVM stateless
  160–185 MiB resident, stateful 180–215 MiB (232 MiB during a full restore at 512 MiB); native stateless 16–35 MiB,
  stateful 45–55 MiB. The JVM's own G1, metaspace and code cache are 130–150 MiB of the JVM figures.
- **G1 stays** the collector: Serial GC saved only ~15 MiB resident. Optional G1 trims for a small JVM pod — together
  15–25 MiB, throughput cost not measured yet, so **not defaults**: GC threads follow the container's CPU limit (set a
  CPU limit, or `-XX:ParallelGCThreads` / `-XX:ConcGCThreads`); `-XX:ReservedCodeCacheSize`; `-XX:CICompilerCount`;
  `-Xss`; heap uncommit with `-XX:G1PeriodicGCInterval` and tighter `-XX:MinHeapFreeRatio` / `-XX:MaxHeapFreeRatio`.
  Pass them through the build's `jvmFlags` or `JAVA_TOOL_OPTIONS`; keep one only if resident memory, `GET /memory`
  and the P99 agree under load.
- The heap's caps are bounds, not allocations: the producer's `buffer.memory` and `uncommitted-max-bytes` fill only as
  far as the rate drives them, and the heap plan sizes the send buffer, the fetch, the input buffers and the lane
  queues to the heap the pod has.

## Timer cache (every timer backend)

- `stoatflow.timer-backend.max-cached-timers` (default `100000`; unset or set to 100000, the heap plan derives it from
  the heap, never above 100000 — any other value is used as given): at most that many timers **per time domain** in memory
  (heap + collected-not-fired), loaded in timestamp order — a catch-up, a burst at one instant, a restart or an HA
  failover never loads them all. Budget ~`2 ×` it entries, each a timer key plus its headers when ≤ 1 KiB (larger
  ones are read from the timer store at fire; ~200 B of tracing headers ≈ 70 MB at 100000, a full 1 KiB on every timer ≈ 230 MB). A timer registered for a time already loaded
  joins a full cache (`timer.cache.overshoot.max`). `MEMORY` (formerly `HEAP`) bounds only this cache: it stores every
  timer in memory, so its total grows with the timer count, and it replays the timer changelog at every start and in-place
  restart (with its changelog and state restoration on (the defaults); otherwise its timers are lost) — prefer `HYBRID` for large timer volumes. `load-interval-ms` is gone.
- More event-time timers due than fit → event time waits at the first one not yet loaded while the loaded ones fire;
  records that would move event time past it wait in their buffers. A backlog `B` drains in ~`B / N` steps, each as
  long as `onTimer` takes for one cache-full. Raise N when holds are frequent; every watermark-driven effect (window
  closes, expiry, suppress) waits during a hold, so window segments accumulate meanwhile.

## Restoration

Cold-start / standby restore uses dedicated consumers under `stoatflow.kafka.restoration-consumer`
(framework defaults `max.poll.records=1000`, `fetch.max.bytes=50MiB`). For a faster restore raise
`max.poll.records: 5000` and `receive.buffer.bytes`. `group.id` / `enable.auto.commit=false` /
`auto.offset.reset=none` / `isolation.level=read_committed` (exactly-once only) are forced (not overridable). Under
at-least-once the restore reads at the `consumer` (or `restoration-consumer`) isolation level; set it there, not under
`main.consumer.`, which does not reach the restore. With `none`, a restore whose offset left the topic (retention or
`deleteRecords` moved the log start past it) fails the start, naming the store, and marks the store: the next start
restores it in full. A partition that holds nothing and has read nothing yet just starts at the new log start; a hot
standby's in-place re-restore makes three attempts in all before the pod restarts.
`stoatflow.state.segment-checkpoint-{records (100000),ms (30000)}` bound ungraceful-restart replay and
standby drain to ≤ one checkpoint interval, under both processing guarantees; the checkpoint runs off the commit path,
and an application that goes quiet is checkpointed once the interval passes.
A failed checkpoint loses nothing but makes later restarts replay more — alert on
`stoatflow.store.segment.checkpoint.failures.total`.
After the restore, a join-result store or `groupBy` memory that is new and empty is seeded from the join's inputs
(not a memory whose aggregations are new and empty too) before RUNNING (SKILL.md → Join-result stores): one pass over the inputs' keys, one join lookup each — budget it beside
the restore on the first start after such an operator was added, or after a migration. It commits a slice each time its
uncommitted state reaches `state.uncommitted-max-bytes` (checked after each write, so a single large entry can pass
it), so a smaller value means more, smaller commits, never a larger heap; a start stopped
mid-seed resumes after the last committed slice.

## Changing a windowed/session store's retention

Change `retention` and restart — no restore, **on the segmented backend** (the default for every windowed
aggregation and session store). Each segment records its own time range on disk, so a changed retention
(and therefore segment interval) **remaps** rather than being reinterpreted. Kafka Streams requires wiping
local state for the same change. The stream-stream join buffers are segmented too (since 2026-09-03), so
a changed join window remaps the same way; only a hand-built non-segmented store
keeps the interval in every key, where a retention change that moves it needs a restore.

**For a longer retention, raise the changelog topic first.** A window/session changelog deletes by age at the store's
retention + 1 day, and StoatFlow leaves an existing topic as it is: raise only the store's retention and a later full
restore misses the older records. Either set the topic's `retention.ms` to the new retention + 1 day before the
restart, or restart with `stoatflow.changelog.reconcile-topic-configs: true`. A longer stream-stream join grace needs
it on both buffers' changelogs. The start WARN about existing topics marks each topic that can delete records its store
still needs. A shorter retention puts nothing at risk, and StoatFlow never shortens the topic's, reconcile on or off:
to free the space, lower the topic's `retention.ms` by hand once the app has caught up.

- Segments are sized `max(retention / 3, 60s, windowSize)` on every DSL window/session store
  (`max(retention / 3, 60s)` only on a hand-built non-segmented one); not configurable. Below ~3 min of retention the
  60 s floor governs **provided `windowSize <= 60s`** (same floor as KS, likewise unclamped — though KS
  reaches its own floor below **120 s**, since its rule is `retention / 2`). A larger window still wins
  on a segmented store: at `retention = 2min, windowSize = 90s` the interval is 90 s.
- **Live segment count is watermark-dependent, and being on the floor says nothing about it.** Segments
  are fixed-width and epoch-aligned, so the count is `retention / segmentInterval` whole intervals plus
  the boundary one when the watermark sits on a segment edge, and `ceil(retention / segmentInterval) + 1` in the worst phase — the same number when the retention divides evenly, one higher when it does not. Size
  against the maximum; 2 min of retention on a 60 s interval keeps three. A single segment is never
  guaranteed — even 30 s of retention on a 60 s interval spans two off a boundary. A stalled watermark
  accumulates more again (`RS-03`).
- Retention is a **minimum** bound: whole segments are dropped, so effective retention lands in
  `[retention, retention + segmentInterval)` — up to ~4/3× configured where the divisor governs
  (`retention >= 180s`), **up to 2×** where `windowSize` governs (segmented only, and the default case
  since `TimeWindows.ofSizeWithNoGrace` makes `retention == windowSize`), and **`retention + 60s`** where
  the floor governs, which at 30 s retention is **3×** — the floor is ours as much as KS's, so short
  retentions are a large multiple, not a small one. Exactly 1× in-memory. Size disk against the upper
  bound.
- **`EmitStrategy.onWindowClose()` adds a term the bound above does not cover.** Expiry is then gated on
  the durable emit frontier rather than the committed watermark, so effective retention is
  `retention + segmentInterval + (watermark - emit frontier)`. Normally small, zero-slack by design (a
  window is never expired before its final is emitted), but **not** bounded by the retention contract.
- Narrowing retention frees disk **gradually**: existing segments keep the span they were written with,
  so effective retention stays at `retention + widest existing span` until they age out. One `INFO` line
  at startup says so. Matters if retention is a deletion deadline.

**Needs a full restore** (detected at startup, `WARN` naming the field and both values, then a changelog
replay): changing **retention on a hand-built non-segmented store**, or a hand-built store's segmented ↔
non-segmented backend — the restore re-derives the segment id each key carries. Plan these with a deploy that can
absorb restore time.

**Refuses to start — the changelog cannot rebuild it:** on a store whose changelog is its recovery source,
switching **plain↔timestamped** (key-value or window), the **store type** (key-value ↔ versioned, window ↔
session), the **window size**, or **`retainDuplicates`** (coexist vs overwrite). The changelog holds the old
layout — a timestamped store's changelog values are `[ts 8B][value]`, a plain one's the bare value; a window
changelog's keys carry the window start only, the size being what every read adds to it; a duplicate-retaining
store's records each keep their own sequence number — so a rebuild would misread every record not rewritten since.
`StoreLayoutMismatchException` names the store, the field and both values; the store is left untouched, and
`stoatflow.state.layout-mismatch` does not apply. Remedies: put the previous setting back, use a **new store
name** (starts empty), or reset the application. Only a Processor API store can flip its value format or
`retainDuplicates` — every DSL store is timestamped whatever supplier `Materialized` gets; a **windowed
aggregation's window size** is the DSL case (resize it under a new `Materialized.as` name). A stream-stream join's
**`JoinWindows`** change is no layout change: a join reads its buffers by record timestamp, so it starts on its
local state with no restore. A source-topic table is rebuilt instead. Kafka Streams upgrades plain→timestamped in
place (its changelog carries the timestamp on the record — impossible with StoatFlow's negative event times) and
checks nothing else: a resized windowed aggregation reads its old windows with the new size; KSC-150.

**Watch the segment count.** `stoatflow.store.segments{store_name,store_type}` is the live number of data segments
a segmented store holds (~7 file descriptors each, no upper bound): a plateau at
`retention / segmentInterval + 1` is healthy; a climb means the watermark is pinned by a lagging-but-live
partition (or an idle one whose effective idleness timeout is 0 — the source's own `withIdleness` if it
sets one, else `watermark.idleness-timeout-ms`; the engine WARNs, naming the uncovered sources, at
start-up) and nothing is expiring. Alert on `stoatflow_watermark_lag_ms`, which is sampled every second and
so climbs during the stall.

**No changelog to restore from?** A store with `withLoggingDisabled()`, or any store under
`changelog.enabled: false`, and not restored from its source topic refuses to start on a layout change — its local state is the only copy and
StoatFlow will not delete it for you. The message names every affected store and the field that moved.
Put the setting back, enable the changelog, or set `stoatflow.state.layout-mismatch: wipe-and-restore` to
accept the loss (those stores start **empty**; remove the setting afterwards, it does not expire).
The check covers every RocksDB store a built-in builder creates (key-value, versioned and timer too, not only
window/session; a custom `StateStoreBuilder`'s store is not compared) and also catches a **rollback**: a
no-recovery-source store whose local format or layout-stamp schema another build wrote refuses — the message
says run the build that wrote it (roll forward), or accept the loss — or starts empty under `wipe-and-restore`. A store holding
changelog records a newer build wrote is never wiped, whatever the setting — roll forward (SKILL.md →
Upgrades and rollback).

State written before the segment-layout change cannot be read (old directory names carried no time
ranges). The app refuses to start and names the remedy: delete the store's local state dir; the changelog
restores it. One-time pre-1.0 break, no migration path.

## When to touch what (symptom → lever)

| Symptom | Lever |
|---|---|
| Lag grows while the CPU is idle (CPU-bound stateful) | raise `lanes.count` toward the cores |
| I/O-bound throughput plateau | raise `lanes.count` (4×–8× cores) + `lanes.thread-type: VIRTUAL` |
| OOMKilled | read `GET /memory` (which pool, the container verdict, the residue); lower `state.uncommitted-max-bytes`; raise the limit or lower the heap |
| `block-cache` starved (hit ratio < 0.85, cache full, working set > 2 × capacity) | a larger limit or `state-heavy`; ask `/memory/what-if` first — or accept it for a latency-insensitive app |
| `Memory report: this application could run in a smaller container` / `fitsMib` ≪ limit for days | the squeeze; `GET /memory/what-if?limit=<fits>` |
| `heap` oversized and `block-cache` tight/starved | `state-heavy`, after testing a restart into a backlog on its smaller heap: a steady-state `oversized` heap is catch-up headroom — keep it above the `Heap plan:` line's catch-up minimum |
| `heap` starved | `heap-heavy`, `STOATFLOW_HEAP_MB`, or a smaller `uncommitted-max-bytes` |
| WARN `Heap plan: the heap ceiling … is below this topology's catch-up minimum` | a larger pod, `balanced` instead of `lean`, `STOATFLOW_HEAP_MB`; or smaller records / fewer partitions — below it a restart into a backlog may run out of heap |
| Valve steps in the log (`stoatflow.memory.valve.steps.total` rising) | raise the container limit or lower the heap |
| A small, low-rate app on a pod far larger than it uses | `lean` in a 256 MiB (stateless) / 512 MiB (stateful, a few stores) pod, or the native image at 128 / 256 MiB (see Small pods) |
| Commit latency too high | raise the `commit-barrier` interval bounds |
| Slow cold start | raise `restoration-consumer.max.poll.records`; ensure a warm PVC |
| Event time advances in steps during a catch-up, `watermark.timer.held` toggling or `rate(watermark_timer_held_time_total)` high | raise `timer-backend.max-cached-timers` (memory ≈ 2 × it entries, each a key plus ≤ 1 KiB of headers); keep I/O out of `onTimer` |
| `watermark.timer.held` stuck at 1, `timer.fired.total` flat, `Event time has been held at the timer frontier` WARN | a stuck or very slow `onTimer` — fix it; the cache size is not the cause |
