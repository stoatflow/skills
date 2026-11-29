# Docker (Jib) & GraalVM native image

Both are opt-in on the `io.stoatflow` Gradle plugin / Maven parent — no Dockerfile needed.

## Docker (Jib)

**Gradle** — opt in, then build to the local daemon:
```kotlin
stoatflow {
    mainClass.set("com.example.MainKt")
    docker {
        enabled.set(true)                               // default: false
        imageName.set("my-app")                         // default: project.name
        port.set(8080)                                  // default: 8080
        user.set("1000:1000")                           // default: 1000:1000
        baseImage.set("eclipse-temurin:25-jre-noble")   // default (JVM/Jib only)
        stateDir.set("/data/state")                     // default: /data/state — the app's stoatflow.state.dir;
                                                        //   the image contains it, writable by its user
        memoryProfile.set("balanced")                   // default: balanced; state-heavy | heap-heavy | lean
        heapMb.set(2048)                                // default: unset = the heap from the profile
        reproducibleBuild.set(true)                     // default: true (git-commit timestamp)
        jvmFlags.set(listOf("-XX:+UseG1GC"))            // overridable; native-access always added
    }
}
```
```bash
./gradlew jibDockerBuild        # → my-app image in the local docker daemon
```

**Maven** — profile-activated (a `<properties>` flag does NOT turn it on):
```bash
mvn -Pstoatflow-docker package  # build + jib image to the local daemon, one command
```
The knobs are `<properties>`: `stoatflow.docker.imageName`, `.port`, `.user`, `.baseImage`, `.stateDir`,
`.memoryProfile` (default `balanced`), `.heapMb` (empty), `.reproducibleBuild`, `.jvmFlags`.

### Memory: the image sizes the heap, the engine sizes RocksDB

Set the **container's memory limit**, not `-Xmx`. The entrypoint (JVM and native `runtime` images) reads the limit
`M` (cgroup v2, then v1, then `/proc/meminfo`), sets aside the JVM's own native memory and a `max(32 MiB, 5 % of M)`
headroom, and gives the heap the memory profile's share; it also sets
`-XX:MaxDirectMemorySize = clamp(3 % of M, 64, 128 MiB)`, `-Djdk.nio.maxCachedBufferSize=262144`, and exports
`MALLOC_ARENA_MAX=2` unless already set. The engine then gives RocksDB the rest. No RocksDB number is baked into
the image. The two runtimes differ in two rules:

| Rule | JVM image | Native `runtime` image |
|---|---|---|
| The JVM's own native memory | `max(160 MiB, min(M/4, 512 MiB))` — G1, metaspace and the code cache measured 130–150 MiB resident on small pods | `max(32 MiB, min(M/8, 256 MiB))` — no metaspace, no JIT |
| Heap floor (brackets only; `STOATFLOW_HEAP_MB` can set any heap) | 64 MiB | 48 MiB |
| Smallest documented pod, `lean` profile: stateless / stateful (a few stores) | 256 / 512 MiB | 128 / 256 MiB (recommended at 256 MiB and below) |

| Image env (build knob) | Default | Effect |
|---|---|---|
| `STOATFLOW_MEMORY_PROFILE` (`memoryProfile` / `stoatflow.docker.memoryProfile`) | `balanced` | The heap's brackets: `balanced`; `state-heavy` (smaller heap, more RocksDB — large state read heavily); `heap-heavy` (in-memory stores, large suppress buffers); `lean` (small, low-throughput apps: a quarter of the first GiB for the heap — the smallest pods above). |
| `STOATFLOW_HEAP_MB` (`heapMb` / `stoatflow.docker.heapMb`) | unset | A fixed heap in MiB instead of the brackets; the engine plans RocksDB from what it leaves. |
| `MALLOC_ARENA_MAX` | `2` | glibc arenas; a value already set wins. |

Both plugin knobs fail the build on an unknown profile or a non-positive `heapMb`; the entrypoint fails fast on
`STOATFLOW_HEAP_MB=2g` or `0` (plain positive MiB integers, no leading zeros). Both variables override at deploy time. The entrypoint logs
`StoatFlow heap sizing: source=cgroup-v2, total=16384 MiB, profile=balanced, jvm=512 MiB, headroom=819 MiB,
heap=3277 MiB (-Xmx3277m), direct=128 MiB (-XX:MaxDirectMemorySize), MALLOC_ARENA_MAX=2` — a 256 MiB `lean` pod:
`total=256 MiB, profile=lean, jvm=160 MiB, headroom=32 MiB, heap=64 MiB (-Xmx64m), direct=64 MiB` (native: `StoatFlow
native heap sizing: …`); with no total readable it falls back to `-XX:MaxRAMPercentage=75` (native
`-XX:MaximumHeapSizePercent=75`). A self-built image or `java -jar` works too — the engine plans RocksDB from the
container's limit and whatever heap the JVM got — but then set the direct-memory, NIO-cache and allocator bounds
yourself. YAML `stoatflow.rocks-db.memory-mb` pins the RocksDB pool (see `stoatflow-configure`); sizing the container
is in `stoatflow-operate`.

Reproducible build, default base `eclipse-temurin:25-jre-noble`, port 8080, user `1000:1000`, entrypoint
`/app/stoatflow-entrypoint.sh` (container-aware heap). The image's **entrypoint** is the whole JVM command line: the
script, the mandatory flags + `jvmFlags`, then `-cp @/app/jib-classpath-file @/app/jib-main-class-file` (under Jib's
`container.appRoot`), so `mainClass` must be set (a Gradle Jib task fails unless `stoatflow.mainClass` or Jib's
`container.mainClass` is; the Maven `configure` goal refuses too). `CMD` is empty: container arguments
(`docker run <image> …`, Kubernetes `args:`) reach the app's `main`. Never override the entrypoint
(`--entrypoint`, Kubernetes `command:`); add JVM options through `jvmFlags` or `JAVA_TOOL_OPTIONS`. Images built before
1.0.0-rc.5 had the script alone and exited at start; workaround: pass `--enable-native-access=ALL-UNNAMED
-XX:+UseG1GC -cp @/app/jib-classpath-file <main class>` as the container's arguments.

## GraalVM native image

**Gradle** — opt in:
```kotlin
stoatflow {
    nativeImage {
        enabled.set(true)                   // default: false
        gc.set("G1")                        // default: absent (Serial GC)
        runtimeTarget.set("runtime")        // default: runtime; or "runtime-lean"
        // additionalInitializeAtRunTime.add("com.example.MyClass")
        // removeInitializeAtRunTime.add("org.rocksdb.RocksDB")
    }
}
```
```bash
./gradlew nativeDockerBuild     # → <imageName>:native + <imageName>:<version>-native
./gradlew nativeCompile         # host GraalVM smoke-compile, no Docker
```

**Maven:**
```bash
mvn package                     # build the fat JAR first
mvn stoatflow:native-docker-build   # native image via staged docker build
mvn -Pstoatflow-native package  # host GraalVM smoke-compile, no Docker
```

**Notes:**
- The `runtime` target (default) carries the memory entrypoint of the JVM image, with the native rules above (its
  own memory `max(32 MiB, min(M/8, 256 MiB))`, heap floor 48 MiB); `memoryProfile` / `heapMb` go in as build args. `runtime-lean` has no entrypoint (SubstrateVM sizes the heap; the engine still plans RocksDB).
- Use **Oracle GraalVM + G1** for any stateful (RocksDB) workload — Community Edition is Serial-GC only.
  Budget 8 GB+ RAM and ~15–20 min; a containerized build is recommended.
- The framework ships its own reflection / JNI / FFM native-image metadata, its own configuration classes included —
  you only add metadata for **your own serde value classes** and **your own configuration classes** (the data classes
  or records you `bind`; see the native-image guide at <https://stoatflow.io/docs/runtime/native-image>).
- **Configuration classes:** one reflection entry per class (a Java record the same — its components are read through
  the accessors), in `src/main/resources/META-INF/native-image/<group>/<artifact>/reachability-metadata.json`:

  ```json
  {
    "reflection": [
      {
        "type": "com.example.PaymentsDb",
        "allDeclaredConstructors": true,
        "allDeclaredMethods": true,
        "allDeclaredFields": true,
        "allPublicConstructors": true,
        "allPublicMethods": true,
        "allPublicFields": true
      }
    ]
  }
  ```

  Every configuration class of the application needs one, nested ones included (a class used as a field, a list
  element or a map value). In a native image a class the binder cannot reflect fails the bind, naming it.
