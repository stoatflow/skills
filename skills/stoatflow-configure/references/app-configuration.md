# The application's own configuration

An application's own settings (a database, an HTTP client, feature flags) go in top-level sections of the same
`application.yaml`, next to `stoatflow:`. They take the same sources, precedence, environment-variable and `-D` rules,
placeholders and secrets as StoatFlow's keys (SKILL.md), and bind to a **Kotlin data class** or a **Java record**.

Artefact `io.stoatflow:stoatflow-config` (in the StoatFlow BOM; `stoatflow-runtime` brings it in). Package
`io.stoatflow.config`: `Configuration`, `ConfigurationBuilder`, `Secret`, `BindOptions`, `ConfigurationException`,
`@ConfigMapKeys`/`MapKeyStyle`, `@ConfigName`, `@ConfigDefault`, `ConfigSource`/`SourcePrecedence`,
`ValueConverter`, `PlaceholderResolver`.

## Declare and bind

```yaml
payments-db:
  url: jdbc:postgresql://db:5432/payments
  user: payments
  password: ${secret:payments-db-password}
  max-pool-size: 10
  connect-timeout: 5s
llm:
  default-provider: primary
  providers:
    primary:
      base-url: https://llm.internal.example
      api-key: ${vault:kv/llm#primary}       # a resolver the application registers
      timeout: 30s
```

**Kotlin:**

```kotlin
data class PaymentsDb(val url: String, val user: String, val password: Secret, val maxPoolSize: Int = 10,
                      val connectTimeout: Duration = Duration.ofSeconds(5))
data class LlmProvider(val baseUrl: URI, val apiKey: Secret, val timeout: Duration = Duration.ofSeconds(30))
data class LlmConfig(val defaultProvider: String,
                     @ConfigMapKeys(MapKeyStyle.KEBAB) val providers: Map<String, LlmProvider>)

val configuration = Configuration.builder()
    .addPlaceholderResolver("vault") { key -> vault.read(key) }   // sensitive by default
    .load()                                                         // StoatFlow's standard sources
val db = configuration.bind<PaymentsDb>("payments-db")
val llm = configuration.bind<LlmConfig>("llm")
StoatFlowRuntime.fromConfig(configuration, topologyBuilder = { builder -> buildTopology(builder, db, llm) }).start()
```

**Java:**

```java
public record PaymentsDb(String url, String user, Secret password,
                         @ConfigDefault("10") int maxPoolSize,
                         @ConfigDefault("5s") Duration connectTimeout) {}

Configuration configuration = Configuration.load();
PaymentsDb db = configuration.bind("payments-db", PaymentsDb.class);
StoatFlowRuntime runtime = StoatFlowRuntime.fromConfig(configuration, builder -> buildTopology(builder, db));
runtime.start();
```

Pass the **same** `Configuration` to `StoatFlowRuntime.fromConfig(configuration, topologyBuilder[, configure])`
(Java: `Consumer<StreamsBuilder>`, `Consumer<Builder>`): StoatFlow binds its own sections from it, and `/config`
shows the application's bound sections too. `StoatFlowRuntime.fromConfig(topologyBuilder)` loads
`Configuration.load()` itself. Both are shortcuts over `StoatFlowRuntime.builder()`: `.configuration(configuration)`
(else `Configuration.load()`), the topology as `.topology(builder -> …)` (its builder carries the YAML's
build-time settings) or `.topology(topology)`, and `.streamsConfigOverrides { … }` for objects and values that must win.

## Keys

- Kebab-case is canonical (`max-pool-size`); camelCase and snake_case spellings in the YAML match too.
  `@ConfigName("…")` names a key that differs from the field.
- Optional values: a Kotlin default or a nullable type; on a Java record component `@ConfigDefault("…")`,
  `Optional<T>`, or a `@Nullable`-annotated type.
- `bindRoot(MyApp::class)` (Java `bindRoot(MyApp.class)`) binds a class whose properties are top-level sections.

## Types

`String`, `Char`, `Boolean` (`true/false/yes/no/on/off/1/0`), `Int`/`Long`/`Short`/`Byte` (range-checked),
`Double`/`Float`, `BigDecimal`, `BigInteger`, enums (by name; case, `-` and `_` ignored), `Duration` (`500ms`, `10s`,
`5m`, `1h`, `2d`, ISO-8601 `PT30S`), `URI`, `Path`, `UUID`, `Secret`, `List`/`Set` (a YAML list or a comma-separated
scalar), `Map<String, T>`, nested classes, nullable types. Anything else: `addConverter(type) { text -> … }` (a
`ValueConverter`) on the builder.

**`Secret`** holds a password, API key or licence: it never appears in `toString()`, `/config`, logs or a
`ConfigurationException`; read it with `reveal()` (Java `getValue()`) where it is used. A value from `${secret:…}` or
another sensitive resolver bound into a plain `String` field WARNs once (`… holds a sensitive value but is a String;
declare it Secret`); Kafka client map entries are exempt.

## Overriding from variables and `-D`

- Variables follow the same rule as StoatFlow's keys: `PAYMENTS_DB_MAX_POOL_SIZE=20`,
  `LLM_PROVIDERS_PRIMARY_TIMEOUT=60s`; `-Dpayments-db.max-pool-size=20`.
- **Lists:** the comma form `PAYMENTS_DB_HOSTS=db-1,db-2` replaces the list (`\,` is a literal comma, items are
  trimmed); the indexed form `PAYMENTS_DB_HOSTS_1=db-2` sets element 1 of the merged list (an index equal to the size
  appends; a gap is an error); a list of sections `APP_ENDPOINTS_0_TIMEOUT=10s`. Both forms for one list is an error.
  A `Set` takes the comma form only.
- **Maps from variables need `@ConfigMapKeys(MapKeyStyle.DOTTED | KEBAB | SNAKE)`** on the field — the style says what
  one `_` in the entry key becomes (`.`, `-`, `_`; `__` is a literal `_`, `___` a literal `-`). Without it a map takes
  entries from YAML, placeholders and `-D` only, so a section named `kafka` never turns `KAFKA_HOME` or `KAFKA_OPTS`
  into entries. A map of sections finds its key by backtracking: `LLM_PROVIDERS_PRIMARY_EU_TIMEOUT` → key
  `primary-eu` when `eu` is no field.
- **Which section owns a variable** is decided once at start, from StoatFlow's sections, the YAML's top-level
  sections and `section(name)` declarations: the longest section name that prefixes the variable owns it (`llm-cache`
  over `llm`), so binds give the same result in any order and a variable never reaches two sections. A section that
  only variables or `-D` supply (none in the YAML) should be declared with `section("name")` on the builder, so it
  owns its variables.
- `BindOptions(environment = false)` / `BindOptions(systemProperties = false)` turn a section's variables / `-D` off.
  `BindOptions(defaults = mapOf("payments-db" to mapOf("url" to "jdbc:…")))` gives the bind values to use where no
  source sets a key — its lowest source, written like a `ConfigSource`'s map; `has()` never sees them.
- **Merging, per bind.** Each source keeps its own tree; a bind merges them against the class it binds: a field
  matches across spellings (`maxPoolSize` over `max-pool-size`), a map key only as written (`io.acme.foo` and
  `io.acme.Foo` stay two loggers). One source spelling a field twice is a problem ("set twice").
- **Empty values and nulls.** A later source's empty value (`url:` with nothing after it) changes nothing; an explicit
  `~` or `null` clears an earlier value only where the field can be null (a nullable or `Optional` field, a nullable
  map value) — elsewhere it is as if absent. A `ConfigSource`'s empty `Optional` leaves its key out; its `null`
  clears.
- **A key written twice in one YAML mapping** fails the load, naming both lines, as a syntax error does.
- **Refused section names** (at bind): one that StoatFlow's sections cover (`runtime-extras`, `stoatflow-orders`,
  `logging`), and one named after a JVM namespace (`user`, `file`, `http`, `java`, `os`, …).

## Validation and errors

- A data class's `init { require(…) }` or a record's compact constructor runs during the bind; its message becomes
  the error.
- A bind reports **every** problem at once in one `ConfigurationException`, each with its path and origin:
  `payments-db.max-pool-size: 'ten' is not an Int (env PAYMENTS_DB_MAX_POOL_SIZE)`,
  `llm.providers.primary.base-url: missing (application.yaml:12)`.
- A key under a bound section that no field reads WARNs with the closest field; `BindOptions(strict = true)` fails
  the bind instead. `BindOptions(unreadKeyHint = { key -> … })` puts a sentence of your own there (a renamed key's new
  name), for a variable or a `-D` name too; `null` keeps the closest field.

## The builder

`Configuration.load()` is `Configuration.builder().load()`. On `Configuration.builder()`:

- `addFile(path)` (YAML; above the bundled YAML, below the overlays), `addResource(name)` (a classpath YAML)
- `addSource(source, SourcePrecedence.BELOW_RESOURCES | ABOVE_RESOURCES | ABOVE_FILES)` — a `ConfigSource` of the
  application's own (Vault, SSM, a database table); variables and `-D` always win over it. Values the code computes
  at start (a discovered bootstrap address) go here too, keyed by YAML path: at `BELOW_RESOURCES` they are defaults
  the application's YAML overrides, rather than `streamsConfigOverrides`, which overrides everything
- `addPlaceholderResolver(prefix, resolver[, sensitive])` — `${prefix:key}`; what it resolves is sensitive (masked)
  unless `sensitive = false`. `env`, `sys` and `secret` are built in.
- `addConverter(type, converter)`, `section(name)`, `withSecretsDirectory(path)` (instead of `STOATFLOW_SECRETS_DIR`)
- `withEnvironment(map)` / `withSystemProperties(map)` — read these instead of the process's (tests)
- `withoutStandardSources()` — leave out the bundled YAML and the overlays (a tool whose file is its whole
  configuration)

Read API on a `Configuration`: `has(path)` (the merged files and sources only, never variables),
`boundSections()` (each bound section's tree, `Secret` fields and sensitive-resolver values masked; not masked by key
name and URLs keep their credentials — `/config` adds both, so do not log `boundSections()` as `/config`'s equal),
`topLevelSections()`.

Not supported: JavaBeans (setter-based classes), sealed hierarchies, reloading at runtime (a changed value takes
effect at the next start).

## Processors, plugins, `/config`

- **A processor gets a bound section from the topology code that constructs it**: bind the section, then pass the
  bound object to the processor's constructor in its `ProcessorSupplier` (or capture it in the DSL lambda).
  `ProcessorContext.appConfigs()` / `appConfigsWithPrefix(prefix)` (also on `FixedKeyProcessorContext` and
  `StateStoreContext`) hold the settings and the keys of `stoatflow.app-configs` — Kafka Streams' shape — never a
  custom section: for a processor to read a key by name, put it under `stoatflow.app-configs`.
- **Runtime plugins** bind their own section from the runtime's configuration:
  `context.configuration().bind<PaymentsDb>("payments-db")` (`PluginContext.configuration()`). A placeholder resolver
  or converter a plugin needs is registered by the application on the `ConfigurationBuilder` it passes to
  `fromConfig`; the plugin documents which.
- **`/config`** shows StoatFlow's sections and every section bound through the runtime's configuration, masked by
  `Secret` type, by sensitive resolver (under any key, StoatFlow's sections included), and by key name: a key that
  contains `password`, `pwd`, `secret`, `credential`, `token`, `auth`, `api-key`, `private-key` or `access-key`, in any
  spelling — `privateKeyPem`, `private-key-pem` and `private.key` alike, `oauth-issuer` and `tokenizer` too — or that is one of
  Kafka's secret settings (`sasl.jaas.config`, `ssl.keystore.key`, …) behind any prefix. Under such a name the whole value is
  masked, a list or a map included, and so is a section of your own named that way (`credentials:`); a URL's
  `user:password@` is stripped. Name a section `identity-provider`, not `auth`, if its settings should stay visible.

## Tests

`StoatFlowTestDriver.builder().configuration(configuration).topology { builder -> defineTopology(builder) }.build()`, or
`StoatFlowTestDriver.fromConfig(configuration, topologyBuilder = { builder, config -> … })` (from
`stoatflow-test-runtime`), runs the topology over a `Configuration` you build, so a test injects variables with no forked
JVM. `stoatflow.application-id` defaults to `stoatflow-test` for every configuration the driver binds, as Kafka
Streams' test driver supplies a missing `application.id`:

```kotlin
val configuration = Configuration.builder()
    .withEnvironment(mapOf("STOATFLOW_LANES_COUNT" to "4", "PAYMENTS_DB_MAX_POOL_SIZE" to "2"))
    .load()
val db = configuration.bind<PaymentsDb>("payments-db")
val driver = StoatFlowTestDriver.fromConfig(configuration, topologyBuilder = { builder, _ -> buildTopology(builder, db) })
```

Java takes a `BiConsumer`. See the stoatflow-test skill.

## Native image

StoatFlow's own configuration classes are registered for reflection. The application's own data classes and records
need an entry in its `src/main/resources/META-INF/native-image/<group>/<artifact>/reachability-metadata.json` —
see the stoatflow-project-setup skill (`references/native-and-docker.md`). In a native image a class the binder cannot
reflect fails the bind, naming it.
