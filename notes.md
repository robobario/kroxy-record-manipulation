# Working notes

Scratchpad for discoveries made while building the filter, with sources, so we can
follow up later. Not a plan; entries may be superseded. Dated 2026-12-09 (P1 port of
the L0 read model & edit types; §5 extended for the P2 port of frames, encoder and driver).

## 1. `countOrNull()` and the legacy (v0/v1) record formats

**Origin confirmed: it exists for the old (message format v0/v1) log format.**

- Vendored `AbstractLegacyRecordBatch.countOrNull()` returns `null` (verified in the
  published `io.kroxylicious:kroxylicious-api:0.25.1` jar bytecode — `aconst_null;
  areturn` — and in the vendored source,
  `kroxy-dm/kroxylicious-api/src/main/java/io/kroxylicious/kafka/common/record/internal/AbstractLegacyRecordBatch.java`).
  Legacy v0/v1 batches do not store a record count anywhere, so it cannot be known
  without iterating the batch; `null` means "unknown".
- Vendored `DefaultRecordBatch.countOrNull()` returns `count()` (i.e. the stored count
  for v2 batches) and **never null** (verified in the published 0.25.1 jar bytecode).
  So the `null` branch in our `BatchViewImpl.numRecords()` is only reachable for legacy
  batches; for our pinned implementation a control batch reports `numRecords() == 1`
  (its end-txn marker is one record). Note this differs from stock-Kafka behavior, which
  motivated the `count == null ? 0 : count` guard in the first place.
- `ByteBufferLogInputStream.nextBatch()` returns `DefaultRecordBatch` when
  `magic > MAGIC_VALUE_V1`, else `AbstractLegacyRecordBatch.ByteBufferLegacyRecordBatch`
  (vendored source, same module) — so legacy batches really can surface through
  `MemoryRecords.batches()`.
- Apache Kafka status: message formats v0 and v1 were deprecated in Kafka 3.0 and
  **removed for writes in Kafka 4.0** (KIP-724; Jira KAFKA-12872 / KAFKA-18269).
  `log.message.format.version`/`message.format.version` were removed. However, the
  **read path was deliberately retained**: brokers may return v0/v1 records over fetch v4+
  if they were written as v0/v1 and never converted, and the client-side legacy record
  classes still ship in Kafka 4.0.0 (verified: `AbstractLegacyRecordBatch.java`,
  `LegacyRecord.java` etc. still present in the `clients` tree at tag `4.0.0`).
  Fetch v3 and lower / produce v2 and lower are no longer supported (KIP-724, KIP-896).
- Kroxylicious status: it makes **no separate promise** for the legacy format. The proxy
  guide (0.25 docs, §1.2.2 "Wire protocol") says: "Kroxylicious offers the same
  backwards and forwards compatibility guarantees as Apache Kafka. We support the same
  range of client and broker versions as the official Apache Kafka Java client."
  <https://kroxylicious.io/documentation/0.25.0/html/kroxylicious-proxy/>
  Kroxylicious 0.12.0 added Kafka 4.0 compatibility. Our pin (`kroxylicious.version`
  0.25.1) is built from the vendoring toolchain whose README pins the source as
  **Apache Kafka tag 4.3.0** (`kafka.message-spec.version` in the kroxy-dm fork;
  `kafka.version` there is 4.2.0/4.3.x — deliberately decoupled). The legacy classes are
  present in the published 0.25.1 artifact because Kafka 4.3.0 still ships them — carried
  over wholesale by the vendored-sources process, not as a supported legacy path.
  Practical reading: legacy records are at most the same read-only edge Kafka itself
  still supports (old on-disk segments fetched over fetch v4+); Kafka 4.0 clusters cannot
  *produce* v0/v1, and Kroxylicious offers nothing beyond Kafka's own guarantees.

**Consequences / follow-ups:**

- **Legacy-format decision (implemented in P2)**: `BatchEncoder.encode()` now fails closed — an
  `IllegalStateException` naming the magic and base offset when a legacy (magic < v2) batch reaches it carrying
  any non-keep edit (the bespoke encoder only understands v2, so a verbatim copy would silently drop the edits).
  A legacy batch whose edits are all no-ops (the pristine path pre-filters to `batch.writeTo` anyway) still copies
  verbatim. Metrics/WARN land with the filter phases; until then the exception is the attribution carrier.
  Tested (magic v1 batch built via `MemoryRecords.withRecords((byte) 1, ...)` — the claim below that legacy
  batches cannot be built in tests turned out to be wrong for the non-transactional, non-zstd case).
- `RecordViewImpl` assumes `Record` instances; `LegacyRecord` implements `Record`, so
  viewing works, but `sizeInBytes`/delta encoding semantics differ — don't rely on
  view-based size for legacy batches in the encoder.
- If we ever want to *exactly* pin behavior, a test with a hand-built v0/v1 batch would
  be needed; `MemoryRecords.withRecords` only builds v2 batches.

## 2. `CompressionType` enum constants print lowercase

The vendored `CompressionType` has SCREAMING enum constant names but lowercase codec
names (`NONE((byte) 0, "none", 1.0f)`, `ZSTD(... "zstd" ...)`) and `toString()` yields the
lowercase name. Affected `BatchEdit#toString` output and one test assertion. No
functional impact; noted so nobody "fixes" it accidentally.

## 3. The plan's P1 test wording vs. reality

P1 says "port the `HeaderEdits` and edit-type unit tests verbatim". No such standalone
test classes exist in the investigation branch — header/edit semantics were exercised
only through `RecordFramesTest`/`BatchEncoderTest`, i.e. via the encoder, which is P2.
P1 therefore wrote **new direct unit tests** against the edit model (49 tests). The
encoder-dependent splice/encode coverage lands with P2's port of `RecordFramesTest`
(non-compressed byte-identity expectations etc.). If the plan document is kept as the
record of intent, this deviation is worth reconciling there.

## 4. Misc environment / build notes

- `/tmp/opencode` is documented as pre-created and writable, but it is root-owned and
  **not writable** in this session. Used `~/.m2` inspection and `/tmp` scratch dirs
  (`/tmp/kroxy-src-check`) for artifact verification instead. Maven Central is reachable
  (network works).
- Published artifacts carry the same vendored tree as the fork:
  `kroxylicious-api-0.25.1.jar` contains `AbstractLegacyRecordBatch*`, `LegacyRecord`,
  `DefaultRecordBatch` (verified via `unzip -l`).
- Test-scoped deps added in P1: `kroxylicious-filter-test-support` (in the Kroxylicious
  BOM) for `RecordTestUtils.abortTransactionControlBatch`; `junit-bom` 5.14.4 and
  `assertj-core` 3.27.7 managed in the parent pom (aligned with upstream Kroxylicious's
  versions).
- The `withRecords(byte magic, ...)` overloads accept a magic other than v2 — a magic v1
  batch can be built in tests (non-transactional, no zstd, no delete horizon) and is used
  by the P2 legacy fail-closed test. Magic v0 needs `NO_TIMESTAMP_TYPE`.
- Control batch via `RecordTestUtils.abortTransactionControlBatch(0)` builds an
  end-txn-marker control batch with 1 record; `isControlBatch() == true`.

## 5. Engine port status (context for follow-ups)

- P1 (read model & edits) landed: see commit `5ebdd98`.
- P2 (frames, encoder, async driver) landed: see git log for `feat(records): P2`.
  - `recordsBuffer()` does **not** exist in the published `kroxylicious-api:0.25.1` jar (it lives only in
    the kroxy-dm fork's working tree, against which the investigation compiled; `RECORDS_OFFSET` is package-private
    there). The encoder reconstructs the raw record block via `writeTo(ByteBuffer)` + slice at the public
    `RECORD_BATCH_OVERHEAD` — one memcpy per edited uncompressed batch, never a correctness concession.
    If a released artifact ever exposes the block slice publicly, drop the copy.
  - Issue-gate fix as planned, but the gate uses in-flight accounting (`issued - resolved < W`) for issuing
    records of an open batch, while opening a *new* batch gates on admitted-not-emitted (`issued - emitted < W`).
    Gating per-record issue on `issued - emitted` would deadlock for a batch larger than W (nothing can emit
    until the batch's records resolve). W is now a hard bound on concurrent transforms even mid-batch; decoded
    records held are bounded by W + the batch currently open (W + decoded batch) — `TransformOptions` javadoc
    says exactly this. `windowBoundsConcurrentTransformsWithinASingleOversizedBatch` pins the behaviour.
  - Sync `RecordTransform` deleted; `AsyncRecordTransform` renamed to `RecordTransform`; sync `apply*`
    terminals and `InternalRecordTransform` deleted. Synchronous = `completedFuture`.
  - `BatchView.batchOrdinal()`: 0-based index among data (non-control) batches in wire order, -1 for control
    batches; assigned consistently by `RecordFrames.batches()` and by the async driver (both share the count
    the same way). Tested through `batches()` and through the transform's view.
  - `RecordFrames.of`: null → `NullPointerException`; non-`MemoryRecords` → `IllegalArgumentException` naming the
    actual class.
  - Delete-horizon × timestamp-edit rejection carries a unit test (`deleteHorizonBatchWithTimestampShiftFailsClosed`);
    a delete-horizon batch built via `MemoryRecordsBuilder(..., deleteHorizonMs)` round-trips with record edits.
  - New `package-info.java` in the package makes `@NonNull` the package default (spotbugs `@DefaultAnnotation`
    trio, same convention as Kroxylicious); CONTRIBUTING.md now requires it of every package. SpotBugs flagged
    four issues under the new default, all fixed honestly (no exclusions).
  - The encoder's double decompression is still functionally unchanged; the javadoc on `decompressedBlock`
    documents it and the follow-up (P9 accounts for it via the decode-time cap; threading the already-decoded
    block through is a deferred optimisation).
- Deferred by design: `RecordEdit.andThen` / `RecordEdit.resolve()` / `ResolvedRecord` → P3. The `RecordFrames.of`
  type check and `BatchView.batchOrdinal()` landed in P2 as planned.

## 6. Edit algebra status (context for P4+)

- P3 (edit algebra) landed: see git log for `feat(records): P3`.
  - `RecordEdit.andThen` + `ResolvedRecord` as planned. Internals: `MemberEdits.andThen` (scalars
    last-writer-wins including clears; headers composed) and `HeaderEdits.andThen` (PATCH∘PATCH concatenates
    op lists; an earlier REPLACE_ALL followed by a PATCH folds eagerly — the patch is applied over the
    replacement at composition time; any later REPLACE_ALL supersedes all earlier header state). Drops are
    sticky across `andThen`.
  - `ResolvedRecord` key/value are read-only views via `asReadOnlyBuffer()` (zero copy) — enforced, not just
    contractual. The `Header[]` array cannot be made read-only in Java (no read-only array type; `Header`
    hands out its `byte[]` by reference), so it stays contractual, consistent with `RecordView.headers()`.
  - Read-only buffer semantics, verified against the JDK and pinned by test: content-modifying calls (the
    `put` family, `compact`) throw `ReadOnlyBufferException`; `position`/`limit`/`flip()`/`clear()`/`rewind()`
    do NOT (they only move indices on the view). An earlier javadoc draft claimed otherwise — caught by test.
  - `resolve()` on a drop edit throws `IllegalStateException` (a dropped record is not written, so there is
    no resolved form). The P7 fold holds the pending edit, so it can short-circuit instead of calling
    `resolve()` for dropped records.
  - `ResolvedRecord.timestamp()` is always the original record's timestamp — `resolve()` has no view of the
    `BatchEdit` axis; SET/SHIFT are applied by the encoder at encode time. The parity tests pin key/value/
    headers across all five codecs × nine edit kinds, and pin the SET/SHIFT interplay explicitly.
  - Parity invariant as planned: for every codec × edit kind, the batch the encoder writes decodes to exactly
    what `resolve()` reports (`RecordEditParityTest`).
  - SpotBugs: `ResolvedRecord` needed `EI_EXPOSE_REP` (class) + `EI_EXPOSE_REP2` (compact constructor)
    suppressions — the exposure is the API's documented purpose. `etc/spotbugs-exclude.xml` stays empty by
    design; the suppressions carry justifications.
  - impsort-maven-plugin 1.13.0 chokes on string concatenation inside a multi-line annotation and rewrote a
    single-line annotation; keep annotations short and simple. Javadoc doclint for records wants `@param` on
    the type declaration, not just on the compact constructor.
  - `mvn -pl manipulation-records javadoc:javadoc` is clean (0 warnings/errors) as of this commit.

## 7. L1 SPI status (context for P5+)

- P4 (L1 SPI module) landed: see git log for `feat(spi): P4`.
  - `manipulation-spi` depends on `manipulation-records` (BatchView/RecordView/RecordEdit/ResolvedRecord) and,
    explicitly, on `kroxylicious-api` (compile scope) for `io.kroxylicious.proxy.plugin.PluginConfigurationException`,
    which `RecordTransformService.configure` declares — the same idiom kroxylicious's `FilterFactory` uses to fail
    startup fast. Public API references to kroxylicious types are nothing new here: `BatchView` already exposes
    `io.kroxylicious.kafka.common.record.internal.CompressionType`. `ResolvedRecord` stays in
    `manipulation-records` (it is the return type of `RecordEdit.resolve()`); no cycle.
  - `TransformException` is final with two factories (`permanent`, `dependency`) and a nested `Category` enum
    (`PERMANENT`/`DEPENDENCY`) — the split the error-policy `respond` path needs to pick the response error code
    (permanent → INVALID_RECORD, dependency → UNKNOWN_SERVER_ERROR). Closing the category set in one final class
    keeps plugins from inventing their own categories; the message is the
    attribution carrier for humans.
  - `StageInput.resolved()` is defined only when the pending outcome is a non-drop `StepEdit`; otherwise it
    throws `IllegalStateException` (mirrors `RecordEdit.resolve()`). Steps that absorb failures and steps that
    sign must branch on the pending outcome before calling it. The drop-on-pending short-circuit point is the
    fold (P7).
  - The sealed `StepOutcome` is documented as fixed for the lifetime of an SPI major version — an extra promise,
    but it keeps consumer `switch`es exhaustive and is consistent with additive-only SPI evolution.
  - `TransformInitializationContext` is the investigation's interface ported (Kroxylicious Authors header):
    `serviceClient` (owned by something else; do not close) vs `pluginInstance` (caller owns the lifecycle).
    Unknown names fail with an *unspecified* unchecked exception, deliberately.
  - `RecordTransform`/`StageInput` have the same simple names as concepts in the engine layer by design: the SPI
    is the plugin-author-facing surface; the engine's own `RecordTransform` (in `manipulation-records`) remains
    the driver's internal-ish seam. Java namespaces keep them apart; javadoc disambiguates in prose.
  - japicmp baseline: `api-compat` profile in the parent pom activates on `-Dapi.compat.reference.version=<released>`;
    only `manipulation-records`, `manipulation-spi` and `manipulation-payload-spi` opt out of `api.compat.skip`
    (the rest skip, incl. pom packaging). Verified locally against a synthetic local-only `0.0.0-baseline` jar:
    identical build passes; removing `TransformException.category()` fails with `METHOD_REMOVED`. Gotcha: when the
    reference equals the project's own version, japicmp silently resolves the reference to the reactor's target
    jar and compares the build against itself — CI must pass the *last released* version (wired in P14). Before
    0.1.0 exists the check does not run; that is inherent, not a gap.
  - SpotBugs: `StepFailure` needed class-level `EI_EXPOSE_REP` + constructor-level `EI_EXPOSE_REP2` suppressions
    (the cause is the payload; same argument as `ResolvedRecord` in P3).
  - `mvn -pl manipulation-spi javadoc:javadoc` is clean (0 warnings/errors). The records-module's "no warnings"
    held only after `mvn -N install` — javadoc falls back to a parse path with spurious `no comment` warnings
    when the records dependency's parent pom is absent from the local repo.

## 8. L2 SPI status (context for P6+)

- P5 (L2 SPI module) landed: see git log for `feat(payload-spi): P5`.
  - Module stays self-contained as the module map demands: no kroxylicious coupling, no
    `manipulation-records`, no `manipulation-spi`. `PayloadInitializationContext` is our own
    interface (per Tom: same shape as the record-scope one, distinct name — same-named classes
    in different packages were ruled out). The bridge (P7) will adapt the record-scope context
    to it in a few lines.
  - `Payload` is a sum type over `private sealed Backing` (`BytesBacking` = read-only slice view
    of the source, `TreeBacking` = (tree, tag snapshot, writer codec, memoized encode)). No
    nullable instance fields. `ofBytes` wraps `slice().asReadOnlyBuffer()` — zero copies,
    content shared; `bytes()` returns a fresh `duplicate()` per call (position 0, limit size).
    Wire-derived buffers share the record block: documented as valid only until the record's
    processing completes; never retained.
  - Zero-marshalling rule lives in `Payload.as()` (single place); `PayloadContext.read` is the
    instrumented seam for the framework and delegates to the same logic. Reuse iff tag
    codecId equal AND schemaKey equal (`Objects.equals`) AND `treeType().isInstance(tree)`;
    otherwise one honest re-encode (memoized) + one parse. `write` never encodes eagerly; the
    encode happens at most once, in `bytes()`, and is memoized.
  - `PayloadCodec.treeType()` is **abstract**, not `default` as the sketch had it: a default
    cannot know the tree type, and every fallback is only ever correct via re-encode anyway.
    Costs implementers one honest line (`JsonNode.class`).
  - `PayloadContext.simple()` is a public, stateless, no-instrumentation context (read == as(),
    write == tree factory) — the sanctioned way for plugin tests and embeddings to work with
    the seam; the managed pipeline hands out its own observing implementation (P7).
    `Payload.tree(...)` stays package-private; `SimplePayloadContext` is a package-private
    top-level class (an interface-nested class would be implicitly public).
  - Conformance kit `PayloadCodecConformanceTest` ships in the module's test-jar, restricted to
    exactly that class via `maven-jar-plugin` includes (test-jar gotcha: by default it carries
    *every* test class). Golden cases: tag stability, read/write round trip, golden wire bytes
    (assumption-gated), tree-carry identity, wire round trip through Payload, invalid input
    (assumption-gated), memoized encode. Self-verified by `ReverseStringCodecConformanceTest`
    (toy codec); `manipulation-format-json` consumes it in P11 via
    `<type>test-jar</type> <scope>test</scope>`.
  - Cross-format is deliberately not a special error path: a codec's own parse exception
    propagates (legible messages are a codec's job, e.g. "payload is not JSON"); translation
    belongs in a mapping plugin. `CodecTag("json", null)` for Jackson 2 (P11).
  - `Payload` has no content equality; only `==` is meaningful (the "no change" signal for the
    bridge's keep() short-circuit, P7).
  - SpotBugs: `bytes()` carries `@SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE")`
    because the null check on a plugin-returned buffer is there on purpose (plugin bug → legible
    IllegalStateException, not an NPE deep inside); the `EI_EXPOSE_REP` exposure the javadoc
    warns about is intentional and needed no suppression once `bytes()` returned fresh
    duplicates.
  - `mvn -pl manipulation-payload-spi verify` and `mvn clean verify` (whole reactor) pass; the
    module participates in the api-compat (`japicmp`) check like the other API modules
    (`api.compat.skip=false`).


## 9. Filter skeleton status (context for P7+)

- P6 (filter skeleton, selection and passthrough) landed: see git log for `feat(filter): P6`.
  Production code ~1100 lines incl. javadoc; 74 tests; full reactor `mvn verify` green.
- **Executor lifecycle fixed relative to the investigation**: `context.filterDispatchExecutor()` throws
  `IllegalStateException` at `initialize()` time by design (the `FilterChainFactory` uses a context whose
  `filterDispatchExecutor()` throws — only the per-connection context created for `createFilter()` carries the
  executor). The investigation called it in `initialize()`, which would have failed startup on a real proxy.
  Now the executor is captured in `createFilter()`; `Init` carries only manipulations, services and `windowSize`.
- **KIP-951/KIP-516 name resolution fixed**: produce v13 (KIP-951) and fetch v13 (KIP-516) carry a `topicId`
  and *no* `name`/`topic` message field at all — `name()`/`topic()` return `null`, not `""`, so the investigation's
  `name().isEmpty()` NPE'd on exactly the versions it was meant to handle. Port: null-or-empty ⇒ resolve via
  `context.topicNames(...)`; unresolvable ⇒ topic matches no manipulation, counted via
  `manipulation.name_mapping_failures` and logged WARN; uniform across all three paths. The investigation's
  ShareFetch-only handling (records=null + UNKNOWN_TOPIC_ID rewrite) is removed; partitions are never rewritten
  for mapping failures, only skipped. `Uuid.ZERO_UUID` (unset id) is excluded from resolution requests.
- **Multiple matching manipulations compose**: all applicable manipulations apply in configured order; the
  batch axis composes last-writer-wins per axis (compression, timestamp shift). The record axis fold is P7.
  The investigation's undocumented first-match-wins is gone.
- **`windowSize` is now config** (`windowSize` root key, default 50, validated ≥ 1), not a hardcoded 50.
- **`onError`**: binds as an always-a-map `{ policy: fail|drop|respond|passthrough }`, case-insensitive with
  lowercase wire spellings (plan's YAML works as written). Per-manipulation override nests under `then:` (as in
  the plan's §3.4 YAML) and beats the filter-wide default. Direction × policy matrix validated at startup:
  `drop` × `INTO_CLUSTER` rejected. The remaining policy machinery (respond/passthrough application, KIP-467)
  is P8; `manipulation.errors` already fires with `policy`/`category` tags on the encode fail-closed path.
- **`shiftTimestampBy` Duration binding**: the proxy's config parser only binds kroxylicious's compact form
  (`5m`, `1h30m`); the plan's `PT5M` example would not parse. Per Tom's call (2026-12-10): Durations use exactly
  the proxy's compact format and nothing else — supporting ISO-8601 here and nowhere else would be more
  confusing, not less. `Then.shiftTimestampBy` is therefore a plain `java.time.Duration` bound by the proxy's
  `DurationSerde` unchanged; ISO-8601 input is rejected like any other invalid duration. Sub-millisecond shifts
  are rejected at startup (engine shifts whole milliseconds). The plan's `PT5M` example is to be read as `5m`.
- **Metrics scaffolding** (micrometer, `provided` scope — the proxy supplies it): `manipulation.records`
  (`virtual_cluster`, `direction`; counts records admitted to the pipeline once per record per matched
  partition, regardless of manipulation count), `manipulation.errors` (adds `policy`, `category`), and
  `manipulation.name_mapping_failures` (`virtual_cluster`, `direction`). Global registry is the production path;
  tests add a `SimpleMeterRegistry` per method and remove it afterwards.
- **Legacy batch + batch edit fails closed end-to-end and is tested**: the encoder throws, the partition stage
  completes exceptionally, `onProduceRequest` completes exceptionally, nothing is forwarded, and
  `manipulation.errors{policy=fail,category=permanent}` increments by 1.
- **ServiceLoader discovery proven through the proxy's parser**: `PluginDiscoveryTest` parses a complete proxy
  `Configuration` via `ConfigParser` — by FQCN and by simple class name — asserting the `@Plugin` registration
  and the config binding exactly as deployed. `kroxylicious-runtime` is a **test-scope** dependency only
  (the same parser the proxy uses for the binding tests); main never depends on it.
- **`manipulation-test-plugins` stays pom-only until P7** (its contents arrive with the fold, as the plan's P7
  text says); P6 tests use the published `kroxylicious-filter-test-support` (MockFilterContext etc.) rather than
  vendoring — the artifact is reusable as-is.
- **P6 scope deletions carried out**: the investigation's header predicates (`ifRecord.hasAnyHeader`),
  `RecordWhen`, `RecordThen`, `HeaderPredicate`, `SchemaRef`, `SchemaRegistry`, `NamedTransformation`,
  `transformations`, `newTimestamp` — all gone. `When` = direction + optional `inTopic` + optional `clientSubject`.
- **Subject predicates** use the 0.25.x `io.kroxylicious.identity` bridge types (`Identity`, deprecated-for-removal
  in 0.25.x; `@SuppressWarnings("removal")`); principals match on implementation-class FQCN + name
  (as before) — users write e.g. `withType: io.kroxylicious.proxy.authentication.User`.
- **Config binding failures** surface as startup errors either from the parser (YAML shape errors, unknown
  policy/compression/service type) or from `initialize()` (drop×produce, sub-millisecond shift, duplicate
  service names, `then.steps` not yet implemented); either way nothing half-configured runs.
- **Init lifecycle**: `close()` closes services in reverse order of creation, every service closed even if one
  fails; first failure is rethrown as RuntimeException with later failures suppressed (the proxy's teardown
  aggregates these). RecordManipulation.close throws it to the runtime rather than swallowing (the investigation
  collected a first-exception object and dropped it silently).
- **Multiple matching manipulations**: topic/subject/direction all match; "first match wins" is gone. Batch
  edits compose last-writer-wins per axis; the record-axis fold is P7.
- Runtime group pins aligned to Kroxylicious 0.25.1 for the BOM imports added to the parent pom:
  micrometer 1.17.1, jackson 2.22.3, slf4j 2.0.20. `micrometer-core` is `provided` in the filter (the proxy
  supplies it).

## 6. P7 — the fold, ApplyTo bridge, test plugins (2026-12-10)

- **Pipelines flatten per partition, per record**: the record axis for a record is the concatenation of the
  steps of every matching manipulation, in configured order (manipulation order, then step order within each).
  A step's *pipeline index* is its 0-based position in that sequence and is what a manufactured
  `StepFailure` carries as `stepIndex`. For a single matching manipulation (the common case) the pipeline
  index equals the configured step index. Indices are assigned per partition at transform time;
  `ConfiguredStep` carries only plugin name + configured transform + the manipulation's error policy.
- **Stage order is strictly sequential per record** (the fold invokes step *n+1* only after step *n*'s
  completion has been marshalled onto the assembly executor), while records may interleave. The fold runs
  inside one engine `RecordTransform`, so one engine window slot is held per record across the whole fold —
  asserted with an instrumented plugin (max concurrent invocations per record == 1).
- **Every step always executes**, even after an earlier failure — a step that does not absorb returns the
  incoming `StepFailure` unchanged. A step returning `StepEdit` absorbs the failure (composed edit = fold of
  all successful steps' edits; the failed step contributes nothing). The earliest-origin failure stands:
  a later step fabricating its own `StepFailure` does not displace it.
- **Drop rule**: a step emitting `RecordEdit.drop()` in an `INTO_CLUSTER` pipeline is rejected at the fold
  boundary and fails the record (`StepFailure` attributed to that step); on `OUT_OF_CLUSTER` it folds normally.
  The check lives in the fold's outcome handling, one place.
- **Fail-closed terminal**: a failure surviving all steps fails the partition (nothing partial is emitted);
  the proxy closes the connection. `onError` policies land in P8; `manipulation.errors{policy,category}` now
  attributes `policy` from the *failing* manipulation's policy (via the flattened pipeline index) and
  `category` from the surviving `TransformException` — falling back to the terminal manipulation's policy when
  the failure is not fold-attributable (e.g. the legacy-batch encoder).
- **`StageInputImpl`**: fresh per step, so the memoized resolved view can never be stale. `resolved()` throws
  `IllegalStateException` with the origin step's index and plugin name when the pending outcome is a failure,
  and with "drop" when the pending edit drops the record.
- **Failure attribution**: manufactured failures (plugin threw/exceptionally completed/returned null/returned
  null stage/attempted a produce-side drop) carry the flattened pipeline index + plugin name; pass-through
  failures keep the original attribution. Exceptions cross steps unwrapped of `CompletionException`; `Error`
  is wrapped too (fail closed, never hang the partition).
- **ApplyTo (the bridge)**, shipping in `manipulation-filter` and registered under `RecordTransformService`:
  - `to: key | value | header(<name>)`; header is an exact name match, every occurrence transformed, position
    preserved. Headers with a null value carry no bytes and are treated as absent by the step.
  - `absent: skip|fail|clear` (default skip). clear = no-op for an already-absent key/value; for
    `header(<name>)`, removes every occurrence of the name (including null-valued ones).
  - The nested `via` plugin must be a `PayloadTransformService`; anything else (unknown name, or an L1
    plugin) fails startup. The proxy's parser also binds `via.config` against the plugin's declared config
    type at bind time, so a mismatched nested config fails before any filter code runs. **One-level
    nesting** falls out: an L2 plugin cannot be nested in `via` (L1 is not a PayloadTransformService), and L2
    plugins cannot be addressed from `steps:` at all (they are not RecordTransformService).
  - **Parity note on headers**: the bridge emits the transformed header list as `HeaderEdits.replaceWith`
    (REPLACE_ALL). This is sound because the replacement list is derived from the *resolved* headers (which
    already incorporate every earlier patch), so whatever the REPLACE_ALL supersedes has already been folded
    in — the parity invariant ("what a plugin observes is what the proxy writes") holds by construction.
    Key/value stay scalar last-writer-wins as usual.
  - **Identity short-circuit**: if the nested step returns its argument payload unchanged (identity), the
    member keeps its bytes; if every member is unchanged the step emits an edit equivalent to `keep()`,
    preserving the pristine splice path.
  - The L2 invocation carries `PayloadContext.simple()`. The transcode-metric lint (`payload.transcodes`)
    needs a codec to observe; deferred to P11 when a real codec exists. No plugin exposes `codec()` yet.
- **Startup resolution**: steps are resolved and configured in `initialize()` (fail-fast), not at first
  record. Unknown plugin / configure throws / null transform → `PluginConfigurationException` naming the
  plugin and its step index; previously configured steps are closed before the named services. `Init` gained a
  second component `stepClosers` (`AutoCloseable`, reverse-order close, closes steps then services then
  services themselves); the no-arg secondary constructor keeps the old shape for tests.
- **Config binding of steps changed**: `StepConfig.plugin` is now `@PluginImplName(RecordTransformService.class)`
  and `config` is `@PluginImplConfig(implNameProperty = "plugin")` — the proxy binds each step's config
  against its plugin's declared config type *at parse time* (unknown plugin or bad step config fails startup,
  before `initialize()`). `@JsonCreator` on `ApplyToConfig.Target`/`Absent` needs explicit
  `Mode.DELEGATING` — the proxy's mapper (`USE_PROPERTIES_BASED`) does not honour the default delegation
  inference for single-argument static creators (enums are unaffected, and `Policy.fromWire` works by accident
  of the enum path). A side effect worth knowing: an empty plugin name in YAML now fails at *bind* time with
  the proxy's "Unknown ... plugin instance" error rather than at validation with "plugin must not be empty".
- **Test plugins** (`manipulation-test-plugins`, ServiceLoader-registered): `RecordingPlugin` (journals
  offset/batchOrdinal/pending shape/resolved member sizes under a configured id; static registry,
  `RecordingPlugin.state(id)`), `ScriptedFailurePlugin` (always fails; `category: permanent|dependency`,
  optional `asynchronous` to fail the stage instead of throwing), `LatencyPlugin` (returns a latch-held stage;
  `LatencyPlugin.release(id)` completes it — no wall-clock sleeps), plus payload-scope `UpperCasePayload`,
  `EchoPayload` and `FailingPayload`. All plugin instances have public no-arg constructors (the proxy's
  ServiceLoader registry requires it).
- **Empty `~/.m2` snapshot jars**: `manipulation-payload-spi-0.1.0-SNAPSHOT.jar` (and the test-plugins jar)
  in the local repo contained only META-INF/maven entries — jar construction was fine from-source but the
  installed artifact was unusable, which only showed up once a module was consumed *outside* the reactor with
  `-pl … test` (no `-am`). All modules were reinstalled with `mvn install`; building/testing any single
  module must use `-am` or a prior `mvn install`. Worth watching on the next clean machine.
- **Plugin instance timing**: `Init` carries the resolution result (compiled manipulations + step closers),
  never raw configs; `createFilter()` stays executor-capture only. `close()` closes the step transforms
  (which close their nested payload-scope steps — `ApplyTo.close` forwards to the via service) *before* the
  named services, then those services.
- **`manipulation.records`** still counts once per record admitted to the pipeline; with the fold wired,
  matched partitions with steps now go through it instead of the keep-only path — behaviour unchanged for
  empty-steps manipulations (all-keep fast path inside `RecordFold`).
- Deferred on purpose: `onError` policy *application* (P8), KIP-467, the `OnError` decorator plugin, the
  transcode lint/metric (P11), the integration tests against a real proxy (P13). The fold's failure handling
  is deliberately just fail-closed today.

## 6. P8 — the error model end-to-end

Dated 2026-12-10. The terminal error policy is now applied everywhere, produce and fetch/share-fetch.

- **KIP-467 `recordErrors` semantics — the plan said "batch ordinal"; the wire contract says otherwise.**
  The plan's KIP-467 sketch had `recordErrors[].batchIndex` carry the ordinal of the offending *batch* within
  the partition (and had `BatchView.batchOrdinal()` introduced for exactly this). Checking the broker
  (LogValidator: `batch.asScala.view.zipWithIndex`, KAFKA-8729, KIP-467 itself) shows `batch_index` is the
  **position of the offending record within its batch** (0-based, wire order); kroxylicious-record-validation does
  a third thing (the record's index across the whole partition's MemoryRecords). Asked the user; decision:
  **KIP-467 wire semantics** (position of the record within its batch). `FoldFailureException` now carries
  `recordIndexInBatch`, computed on the failure path only by walking `batch.records()` matching the record by
  offset (offsets strictly increase within a batch; falls back to the offset delta, clamped to ≥ 0, for the
  unreachable not-found case). `BatchView.batchOrdinal()` stays (it is used for diagnostics/journaling); it is
  just no longer the KIP-467 value. The plan text in `plan-manipulation.md` (§3.1, §4.4, P2 note, P8) was
  adjusted accordingly.
- **`CompletionException` wrapping caught by the tests, fixed at the boundary.** The first cut of the partition
  outcome handling forgot the unwrap the old `stepFailureOf` had — `.handle()` receives failures wrapped in
  `CompletionException`, so `instanceof FoldFailureException` never matched and *every* failed partition collapsed
  to `fail`. Now unwrapped once at the `.handle()` boundary (also unwraps `ExecutionException`).
- **Terminal policy applied at the fold boundary.** A failure that survives every step is attributed (step index
  → owning manipulation's `onError`, falling back to the filter-wide default — thread through `Init` as
  `defaultErrorPolicy`, 3-arg ctor defaults to `fail`). `passthrough` emits the record *untouched* (discards
  partial edits; keeps the pristine splice path), `drop` excises it (fetch only — produce drops are refused at
  the fold boundary too, as they are at startup), both logged (WARN) and counted with policy=passthrough/drop.
  `fail` and `respond` propagate exceptionally (nothing partial). Absorptions (passthrough/drop) are reported to
  a `RecordFold.FailureReporter` callback the filter supplies; `fail`/`respond` are counted/logged at the
  partition level.
- **Produce `respond` = KIP-467.** Request not forwarded; *every* topic-partition in the request is answered
  (mirrors kroxylicious-record-validation wholesale invalidation): guilty permanent failure → `INVALID_RECORD`
  + one `recordErrors` entry (`batchIndex` = position of the offending record within its batch; `batchIndexErrorMessage`
  = the attribution-laden message naming the step and plugin) + partition `errorMessage`; guilty dependency
  failure → `UNKNOWN_SERVER_ERROR`, no `recordErrors`; non-guilty partitions → `INVALID_RECORD` when any
  permanent failure exists in the request (fail-closed: the client must not treat its data as written), else
  `UNKNOWN_SERVER_ERROR` (pure dependency rejection stays fully retriable). Topic identification mechanism of the
  request is preserved per topic (name, topicId, or both). `recordErrors` is set unconditionally; pre-v8 schemas
  lack the field so it is silently absent from the wire on older versions.
- **Fetch/share-fetch `respond`.** Failed partitions rewritten in place: `records=null` + `errorCode` per failure
  category (permanent → `INVALID_RECORD`, dependency → `UNKNOWN_SERVER_ERROR`). Siblings — and unmatched
  partitions — deliver normally.
- **Any partition failing with `fail` fails the whole message** (produce request *or* fetch/share-fetch response),
  even if other partitions fail with `respond`/`passthrough`. Nothing is written back and nothing is forwarded in
  that case; the connection is closed by the proxy.
- **Failures unattributable to a step** (plugin returned null stage, an engine/encoder failure such as the
  legacy-batch fail-closed) always fail the message, regardless of any configured policy. Only step-attributed
  failures get the configured `onError` treatment.
- **Write-back discipline.** Transformed records are only written back into the message once the whole message's
  fate is known: on the produce path with any failure, nothing is written back (the request is either failed or
  short-circuited); on the forward path only successful partitions are written back; on fetch/share-fetch `respond`,
  sibling partitions are written back and forwarded, failed partitions are error-coded in place.
- **Fold attribution is exact.** All fold-path failures (a step throwing, a null stage/outcome, an `Error`, a
  produce-side drop attempt) are step-attributed to the failing step's manipulation's policy. Verified by tests
  across the policy × direction matrix (produce/fetch/share-fetch × fail/respond/passthrough/drop).
- **`OnError` (the decorator plugin, `manipulation-plugins`, ServiceLoader-registered).** Absorbs a matching
  failure with a configured substitution edit, per record, mid-pipeline: `on: permanent` (default) | `any`;
  `substitute: { clearKey: true, clearValue: true, clearHeaders: true }` with at least one required (else
  startup fails). Downstream steps see the substituted record; the failure never reaches the terminal policy.
  Non-matching failures pass through unchanged. Wired through `@Plugin` +
  `META-INF/services/io.github.tombentley.kroxylicious.manipulation.spi.RecordTransformService`.
- **`manipulation.errors{policy,category}`** is counted exactly once per failed record — at the partition level
  for `fail`/`respond` (policy of the failing step's manipulation, or `fail` when unattributable; category from
  the exception, `permanent` when unattributable) and at the fold boundary for `passthrough`/`drop` (policy and
  category from the absorbed failure). "Counted and logged" on passthrough is asserted in tests.
- **Deferred / known edges.** recordErrors names one offending record per partition attempt (the engine
  fail-fasts the first failing record; there is no batch-level multi-error accounting in this design). The
  KIP-467 response sets no `throttleTimeMs` and leaves `currentLeader` at defaults — mirroring
  record-validation's short-circuit shape. Adsorption bookkeeping (first absorber wins, downstream sees the
  substitute) is covered by fold tests and filter-harness tests.

## 7. P9 — the memory budget (2026-12-10)

Dated 2026-12-10. The inflight byte budget is in: `manipulation-budget` (the pool), Layer A in the filter
(acquire around the whole operation, release in `whenComplete`), Layer B in the engine (decode-time caps).

- **`InflightBudget` design.** CAS fast path, but quieter than sketched: `tryReserve` (CAS with a validated
  precondition) serves acquires only while no waiter is queued — a newcomer must never leapfrog the FIFO. The
  check and the reservation are not atomic, so the fast path double-checks `waiters` after reserving and hands
  the reservation back (`unreserve`) if anyone queued concurrently; an enqueued waiter then triggers `drain()`,
  which also closes the lost-wakeup window between a failed reservation and the enqueue. Waiters are granted
  strictly FIFO from the releasing thread (never under the queue lock — callbacks run after the lock is
  released), only when the full request fits; an oversized request (> capacity) is admitted only when the pool
  is genuinely idle (`available == capacity`) and drives the balance negative until released, otherwise it queues
  FIFO like everything else. Permits are idempotently released (`AtomicBoolean`), ever only by their holder.
  Metrics: `manipulation.budget.permits_held` (gauge; negative while an oversized reservation is outstanding),
  `manipulation.budget.waiters` (gauge), `manipulation.budget.acquire_wait` (timer, waiters only),
  `manipulation.budget.releases` (counter). Untagged, process-wide; micrometer via the global registry,
  `provided` scope.
- **Layer A wiring.** Acquisition happens after the manipulation match (unmatched messages are never charged —
  they do no record work) and wraps *everything*, including `forwardRequest`/`forwardResponse`/the
  short-circuit, by attaching `whenComplete(permit::close)` to the whole body — the gotcha the allocation sketch
  warned about. After acquisition the continuation hops onto the assembly executor (`thenComposeAsync`), so
  record work never runs on a releasing waiter's thread. Charge per message: `Σ over batches
  saturating(size × (compressed ? compressionRatio : 1)) × outputToInputSizeRatio` — uncompressed batches
  reserve their exact size. Estimate saturates at `Long.MAX_VALUE` rather than overflowing. One deviation from
  the sketch: the per-batch compressed-vs-uncompressed refinement (the sketch multiplies everything by the
  compression ratio), so big uncompressed messages aren't over-throttled 4×.
- **Layer B — decode-time caps, implemented without `recordInputStream`.** The allocation sketch wrapped
  `recordInputStream` in a counting stream. That doesn't work here: upstream `DefaultRecordBatch.iterator()`
  (which `BatchViewImpl` used to call) materializes the *entire* decompressed record list inside `iterator()` —
  counting during/after that call is too late, and counting by wrapping would double-decompress. Instead, record
  views are now decoded through a **streaming** iterator with per-record counters: record count is capped by
  `maxRecordsPerBatch` (both a fast pre-check at view construction on the declared v2 count — legacy batches have
  no declared count — and a running counter in the loop, which also bounds legacy deep iterators), and record
  bytes by `maxDecompressedBatchBytes` (summed `sizeInBytes()` of decoded records; a compressed batch trips the
  cap *during* decode, before the bomb materializes). Exceeding either fails the transform with
  `DecompressionLimitException` — unattributable to any step, hence `ErrorPolicy.fail()` semantics: connection
  closed, even under `onError: passthrough`. The encoder's `decompressedBlock` re-decompression is deliberately
  left unchanged per the plan (accounted for by the decode-time cap).
- **Config — `resourceControl:` block** (`RecordManipulationConfig.resourceControl`):
  `inflightBudgetBytes` (default 128Mi), `decompressedBatchLimitBytes` (64Mi), `maxRecordsPerBatch` (10000),
  `compressionRatio` (4.0), `outputToInputSizeRatio` (2.0). Sizes are **compact binary sizes** (`512Ki`,
  `128Mi`, `1Gi`, `1Ti`, `512B`; whole numbers only; raw byte counts, fractional sizes, SI units, lowercase
  units and overflowing amounts all rejected at binding with guidance) — the proxy has no byte-size type, only
  its compact duration spelling, so this parser (`ByteSizes`) is deliberately single-spelled. Ratios must
  be finite and ≥ 1 (NaN rejected via the negated comparison). `perConnectionBudgetBytes` is **not** in this
  release (unknown keys are rejected at binding): global FIFO only; per-connection fairness is deferred — the
  nested-acquisition arrangement from the allocation sketch, to be picked up if one hot client ever monopolises
  the budget. The one process-wide instance is created in `initialize` and shared by every connection this
  virtual cluster's filter is bound to (a well-known shared-service lookup stays a possible future, noted in
  the plan's risk section).
- **Layer C deferred.** Engine-level acquisition in `openNext` (`TransformOptions.budget`) was marked
  stretch/optional in the plan and is not implemented; the issue-gate fix it depends on landed in P2. Layer A
  is the enforcement point.
- **Metrics emission caveat.** The budget meters are untagged, so they are singletons per registry; tests that
  assert them scrub same-name meters first (order-independent), and the convenience `Init` constructors used
  across the suite share one static default budget to keep duplicate registrations to a minimum.
- **Allocation smoke — measured.** 100 sequential manipulations through a matched manipulation (plus 20 warm-up),
  INLINE executor: heap used *decreased* by ~48 KB (7,782,424 → 7,734,640 bytes) across the batch, and
  `budget.available() == capacity` with `waiterCount() == 0` after every iteration. The committed test asserts
  the budget invariants only (no environment-dependent heap assertions).
- **Fault injection.** A one-message budget plus the latency plugin shows: the second message's returned future
  stays incomplete while the first completes (the property `handleDeferredStage` hooks to set
  `autoRead(false)` — the client throttle), release serializes the two messages in FIFO order, nothing is
  dropped (both messages forward normally), the budget is fully released on the failure path, and an unmatched
  message is never charged. The proxy's actual 20s defer-timeout expiry is kroxylicious runtime behaviour —
  not unit-testable here; it is exercised by the P13 `BudgetThrottleIT`, not claimed as unit-tested.
- **Decode-bomb test.** Hand-built snappy/zstd/gzip/lz4/uncompressed payloads with highly compressible
  one-mebibyte values: over the cap → `DecompressionLimitException` naming the limit and the batch ordinal;
  just under → decodes normally. Also: declared-count fast check, control-batch exemption (never decoded),
  builder validation, defaults.
- **Points of contact with P8/P10.** The failure from Layer B is unattributable (engine, not step) →
  `ErrorPolicy.fail()` regardless of configured policy — deliberate and consistent with P8's
  unattributable-failure rule. `TransformOptions` gained the two caps (additive, japicmp-safe).

## 8. Hard decode-time cap — no allocation beyond the cap, ever (2026-12-10)

Dated 2026-12-10. A review of P9 Layer B caught a real gap: the decode-time caps bounded the *accumulated*
bytes across a batch's records (trip when the running total passes the cap), but not the allocation of a single
record *during* decompression. Upstream `DefaultRecord.readFrom(InputStream)` does
`ByteBuffer.allocate(sizeOfBodyInBytes)` where the size comes straight from the (untrusted) record size varint —
up to ~2 GiB — before reading a single payload byte. A single-record bomb (tiny compressed payload, one record
declaring a huge body) therefore allocated first and failed after the fact, typically as `OutOfMemoryError`, not
even a clean `DecompressionLimitException`. A `CountingLimitInputStream` on `recordInputStream` would not have
closed this either: it bounds bytes consumed as they are read, not the allocation decision made from the declared
size before any bytes are read.

- **v2 batches** are now decoded by `RecordStreamDecoder`, a bounded decode loop: read the size varint → check it
  against the *remaining* byte budget → only then allocate the record body (prefix + body, varint rebuilt for
  upstream's public `readFrom(ByteBuffer, …)`, which re-validates the frame framing for free). End-of-stream checks
  mirror upstream's iterators (premature EOF ⇒ `InvalidRecordException`; trailing bytes after the declared count ⇒
  `InvalidRecordException`). Every allocation proportional to record data is therefore ≤ the remaining budget, and
  nothing beyond the cap — not even one record — is ever materialized. Compressed and uncompressed alike.
- **Legacy (magic < V2) compressed batches** get a pre-flight pass: the outer wrapper's value bytes are
  decompressed through a read-and-discard loop with an 8 KiB scratch and a hard byte limit, before the real
  (counting) decode runs. A legacy bomb fails on the pre-flight, before any allocation proportional to its contents.
  Cover is now real: `legacyCompressedBatchOverLimitFailsBeforeDecoding` builds a genuine compressed v1 wrapper
  (snappy, honest framing — 4 MiB of zeros under a 1 MiB cap) and pins the pre-flight's failure message
  (`decompresses to more than …`), not merely the exception type. Note for posterity: there is still no way to
  *forge* a huge-length legacy inner message through the builder (it always serializes honest inner records), so
  a hand-crafted forged-length attack — unlike the v2 splice test — is not possible without hand-building the
  entire outer wrapper framing; the pre-flight's protection does not depend on such a test, since it guards the
  byte count of any content at all.
- **Tests.** A splice-shaped attack test corrupts a valid batch so its record declares ~1 GB; the transform fails
  with `DecompressionLimitException` naming the declared size — it never materializes the buffer (an allocation-first
  implementation would die as `OutOfMemoryError`). A legacy compressed bomb (snappy wrapper, honest framing, 4 MiB
  zeros under a 1 MiB cap) is pinned to the pre-flight's failure message. Decode-time cap, record-count cap,
  control-batch exemption, byte-exactness parity (resolve() ≡ encoder) and the full P2/P3 suites stay green through
  the rewrite.
- **Encoder's `decompressedBlock`** (the documented double decompression) is now provably bounded by the cap: its
  input is the same compressed bytes the decoder just bounded; unchanged per the plan's follow-up note.
- **Still unbounded by these caps:** allocations a plugin performs inside a step (e.g. a Jackson tree build for a
  64 MiB JSON value). That is the event-loop/CPU-exposure risk recorded in the plan's §7 risks — explicitly deferred,
  not part of this fix.

## 9. Integration-test discoveries (P13, 2026-12-10)

- **The in-process proxy harness is a separate artifact.** `io.kroxylicious:kroxylicious-integration-test-support`
  (in the kroxylicious BOM, pinned to `kroxylicious.version`) carries `KroxyliciousTester` et al.;
  `testing-junit5-extension` (we pin 0.16.0) carries only cluster provisioning. `testing-impl` is a
  compile-scope dep of integration-test-support, but `kafka_2.13` is `provided` scope in the testing BOM —
  declare it test-scoped or every IT dies with `ParameterResolution ... kafka/server/KafkaConfig`.
- **failsafe binds nothing by default in jar packaging.** Declaring the plugin without explicit
  `integration-test`/`verify` executions made `mvn verify` green while running zero ITs. The ITs are the
  CI gate via plain `mvn verify`.
- **Resolve sibling modules from the reactor (`-pl manipulation-it -am`), never from ~/.m2.** Installed
  0.1.0-SNAPSHOT jars can lag the tree (observed: `InjectHeader` missing from the installed services file
  while present in the source tree) and the failure mode at runtime is "Unknown plugin instance for name …"
  from `NamedFilterDefinitionBuilder.build()`, not a stale-jar hint.
- **Absent `config:` for a no-config payload plugin binds as null.** The `@PluginImplConfig` binding only
  produces a value when the subtree exists; `via: { plugin: UpperCasePayload }` configured `ApplyTo` with a
  null `Via.config` and `UpperCasePayload` NPE'd at startup. No-config plugins must accept null config
  (EchoPayload/UpperCasePayload now do); the `Via.config` javadoc states the actual semantics.
- **kafka_2.13 4.3.1 + in-VM KRaft works** with `kroxylicious.version` 0.25.1 (its vendored clients
  0.25.1) — broker accepts produce/fetch round trips from the proxied client without complaint,
  including batches recompressed by the filter (RecompressionIT: snappy in, zstd out).
- **An empty topic makes `consumer.poll(Duration)` block for its whole duration** — `consumeExpectingEmpty`
  polls 3 s; the 10 s poll was costing ~30 s of pure waiting in FailClosedIT.
- **`futureB.get(2, TimeUnit.SECONDS)` + `TimeoutException` is the budget-throttle assertion**, not a wall-clock
  sleep: while `LatencyPlugin`'s gate is armed (which happens after the budget is acquired), the second
  produce cannot complete; after release it completes inside the bound. Fails only spuriously if the second
  produce hasn't reached the proxy within 2 s, which loopback in-VM traffic doesn't do.

## 10. Javadoc audit (P14, 2026-12-10)

Audited `manipulation-records`, `manipulation-spi` and `manipulation-payload-spi` against §3 principle 6
(client contract only; no internal detail; no plan references; must-not-assume clauses; examples minimal and
contract-relevant). Found no plan references or layer shorthand anywhere — the P1–P13 javadoc was written to
the standard. Fixes, all small:

- `BatchView.batchOrdinal()` claimed it was used for "the `batchIndex` of a produce error response, KIP-467"
  — wrong: KIP-467's `recordErrors[].batchIndex` is the offending *record's* position within its batch, not
  the batch's ordinal within the partition. Reworded to diagnostics-only plus an explicit must-not-assume.
- `TransformInitializationContext` (record scope) was missing the "unknown names fail with an unchecked
  exception; the type is unspecified" clause its payload-scope counterpart already carried — added for parity.
- `RecordTransform` promised "streams them through without consuming a window slot" — a driver-behaviour
  promise a caller must not rely on; reworded to what is guaranteed (inline, on the invoking thread, no
  thread hop).
- `RecordFrames.of` called `MemoryRecords` "the only implementation of `BaseRecords` a proxy filter ever
  sees" — `MemoryRecords` is itself an interface; reworded to the actual constraint (kroxylicious hands
  filters `MemoryRecords`; other `BaseRecords` implementations are rejected with a legible
  `IllegalArgumentException`).
- `DecompressionLimitException` linked its limits to the builder accessors that define them
  (`{@link TransformOptions#maxRecordsPerBatch()}` etc.) instead of loose code spans.
- Cosmetic: "inherited" → "the upstream" for the two package-private impl classes' backing references;
  `TransformOptions` opening line completed ("the asynchronous terminals of"); `ResolvedRecord` direct
  construction wording; `Payload.toString()` meta-comment; `PayloadCodec.tag()` call-frequency phrasing;
  one private field gained a comment (the only javadoc warning the audit surfaced).
- Deliberately left alone: `StageEdit`'s "flows where a drop is rejected fail the record instead" (accurate
  at the granularity a step can observe), "payload-scope"/"record-scope" terminology (public product
  vocabulary, used on the public pages), `package-info` worked examples (minimal, contract-relevant — verified
  they compile against the current API). `AsyncTransformDriver.marshal()`'s `toCompletableFuture()` is the
  known remaining contract issue — it is P15's code change, not an audit fix.

`mvn javadoc:javadoc` is warning-clean on the three modules; `mvn -B -ntp verify` green incl. the ITs.

## 11. AsyncTransformDriver — completion-stage independence (P15, 2026-12-10)

`marshal()` called `stage.toCompletableFuture()` unguarded to get an `isDone()` probe. A stage returned by a
transform is under no obligation to be future-backed, so that call could throw
`UnsupportedOperationException`. Fixed.

- `CompletionStage` declares **no** `isDone()` (that method belongs to `Future`), so the plan's
  "probe `isDone()` without `toCompletableFuture()`" is implemented as a non-async `whenComplete`
  side-effect probe: such actions run inline for a stage that is complete at registration. A foreign
  stage that defers even non-async completion actions makes the probe report not-done and takes the
  hop path — always correct, no assumption beyond the interface. The probe allocates one small
  discarded dependent stage per record; accepted (no thread hop on the warm path; optimise only if
  profiling ever says so).
- `marshal()` never calls `toCompletableFuture()` at all — stricter than guarding the call. Completion
  is hopped via `whenCompleteAsync(noop, executor)` when the probe observes not-done; that is correct
  whether the stage is pending or complete at the time the hop is attached, and works for any
  `CompletionStage`.
- `RecordFold` (filter module) already guarded its `toCompletableFuture()` probe with try/catch(UOE) and
  is correct as-is; deliberately not folded into P15.
- Test double `UnbackedFuture`: a `CompletableFuture` subclass overriding `toCompletableFuture()` to
  throw UOE (the method is not final) — the minimal "foreign stage" the driver must survive. A
  non-`CompletableFuture` implementation would exercise the same two branches. `ControllableTransform`
  gained a `foreign` mode.
- Tests added to `RecordFramesAsyncTest`: foreign stage + scrambled completion (ordering preserved,
  no exception), already-complete foreign stage (flows inline, byte-identical output), foreign stage
  completing exceptionally (failure observed through the hop, root cause intact). The 25 pre-existing
  async tests stay green (28 total).
- The limitation is nowhere documented as contract; the only javadoc added is on the private
  `marshal()` method and describes the mechanism, not a promise to plugin authors.

`mvn -B -ntp -pl manipulation-records verify` green (incl. checkstyle/spotbugs).

## 12. Operator reference (P16, 2026-12-10)

Wrote `docs/operator-reference.adoc` (standalone asciidoc; no toolchain in the build, validated
structurally by hand — balanced `|===`/`----` blocks, anchors resolve). README gained a
"Documentation" section linking it. Facts worth recording for future doc phases:

- `manipulation.errors` is **not** a per-record counter: it increments once per record absorbed by the
  terminal policy (`passthrough`/`drop`, via the fold's `FailureReporter`) and once per failed partition
  under `fail`/`respond` (via `RecordManipulationFilter.transformPartitions`' `handle`). A failure absorbed
  mid-fold by the `OnError` plugin produces **no** log or metric — only terminal-policy absorption is
  reported. The operator page documents this; do not "fix" the counting casually (observability of OnError
  absorptions is a possible follow-up, needs a design decision).
- `manipulation.records` increments once per record entering the fold; `name_mapping_failures` covers
  produce v13+/fetch v13+ topic-id→name resolution failures (topic left untouched).
- The proxy registers a Prometheus `MeterRegistry` with the micrometer global registry
  (`MeterRegistries`), so our `globalRegistry` meters are exported on the proxy's Prometheus endpoint as-is
  (subject to micrometer's name translation).
- The `json-path` (`com.jayway`) and `zjsonpatch` (`com.flipkart`) dependencies of the JSON module are
  **not shaded** — an operator classpath needs them (plus transitives, e.g. `json-smart`) in addition
  to our jars. The proxy provides Jackson 2 and SLF4J.
- `respond` (produce) short-circuit: every partition errored fail-closed (`INVALID_RECORD` if any failure
  in the request is permanent, else `UNKNOWN_SERVER_ERROR`); guilty permanent-failure partitions carry one
  `recordErrors` entry (record's 0-based position within its batch), requiring produce v8+. Java clients do
  not expose `recordErrors` (per the P13 IT decisions) — the page documents the exception surface only.
- Decode-cap trips are unattributable engine failures → `fail` semantics even under `onError: passthrough`.
- Legacy-format (magic < 2) batches with non-keep edits fail the transform (P2 decision); documented.

## 13. Plugin-author guide (P17, 2026-12-10)

Wrote `docs/plugin-author-guide.adoc` (standalone asciidoc; no toolchain in the build, validated
structurally by hand — balanced `----` blocks, anchors resolve). README's Documentation section links it.
Facts worth recording for future doc phases:

- Both worked examples (the `StaticHeader` record-scope plugin and the byte-oriented `Shout` payload-scope
  plugin) were compiled against `target/classes` before landing. That compile caught a real bug in the
  payload-scope package-info javadoc's minimal example: its lambda parameter `context` shadowed the
  `configure` method parameter, which is a compile-time error (lambda parameters may not shadow enclosing
  method parameters). Fixed in this phase (`ctx`); the record-scope package-info example was already
  well-formed. When touching javadoc examples in future phases, compile them — the P4/P5 "minimal shape"
  examples were written to illustrate, not to build, and nothing exercised them.
- The guide deliberately does not restate the contract: it carries orientation + complete worked examples and
  defers to the package-info javadoc for the normative wording (per the phase definition). Summaries in the
  guide are kept shallow on purpose; deepening them forks the contract and invites drift.
- Terminology in the guide follows the binding rules: "record member", "record-scope"/"payload-scope" — no
  layer shorthand, no plan references; the only bare "field" uses are the terminology disclaimer itself.
- Codec-authoring section points at `PayloadCodecConformanceTest` (test-jar, `<type>test-jar</type>` test
  scope) as the mandatory gate; `JsonCodec`/`JsonRemoveProperties` cited as the complete reference examples.
- Packaging section states the services-file failure mode explicitly (missing `META-INF/services` entry ⇒
  plugin silently undiscovered) and that plugin jars do not shade the SPI modules.
- Compatibility section promises additive-only evolution within an SPI major and "nothing is stable until the
  first release" — deliberately no 0.1.0 commitments while the release is deferred.

## 14. SPI compatibility policy + japicmp in CI (P18, 2026-12-10)

Wrote `docs/spi-compatibility.adoc`; wired the gate in CI; fixed a latent dead config in the `api-compat`
profile. Full `mvn verify` green incl. ITs. As before, the asciidoc page has no toolchain — validated
structurally by hand (balanced `|===`/`----` blocks, anchors resolve). Facts worth recording:

- **The `api-compat` profile never ran its semver analysis.** japicmp's change-level analysis is gated on
  `breakBuildBasedOnSemanticVersioning` itself; the pom only set
  `breakBuildBasedOnSemanticVersioningForMajorVersionZero=true`, which merely overrides the 0.x skip
  *inside* that gate. P4 wired the flag pair intending both. P18 sets the base flag; the binary-incompatible
  veto (`breakBuildOnBinaryIncompatibleModifications`) was and stays unconditional — a major bump relaxes
  only the semver classification, never the veto. Same-version SNAPSHOT builds have no change type to
  classify, so they're judged by the binary veto alone.
- Verified green against a synthetic local-only `0.0.0-baseline` (jars installed into ~/.m2, gate run with
  `-Dapi.compat.reference.version=0.0.0-baseline`, dirs removed afterwards). The negative path (a real break
  fails the build) was demonstrated in P4 (`METHOD_REMOVED`); the semver-flag delta adds classification, not a
  new veto.
- **The baseline is dynamic, deliberately not a pom pin.** `etc/resolve-api-compat-reference-version.sh`
  resolves the last release: strict-semver git tag (optional leading `v`, pre-release tags ignored, highest
  wins via `sort -V`), else the published Maven metadata for `manipulation-spi` on Central (`<release>`, or
  highest stable `<version>` if `<release>` is absent). Tag wins over metadata. stdout carries only the
  version; diagnostics go to stderr. Tested: temp repos with mixed tag shapes, a local HTTP stand-in for
  Central (200/404/SNAPSHOTs-only), and the real Central (404 for our not-yet-published group ⇒ gate inert,
  exit 0).
- **CI failure modes are asymmetric by design**: absence of any release (no tag, 404 metadata) ⇒ inert,
  green build; any other resolution failure (network error, unparsable metadata, HTTP ≠ 404) ⇒ the resolve
  job fails ⇒ build never runs. Once 0.1.0 exists (tag + publish), the gate cannot be silently skipped;
  `actions/checkout@v4` needs `fetch-depth: 0` for tags to exist in the job. Release process requirement the
  doc calls out: tag and publish together — a tag without resolvable artifacts fails CI by design.
- **Pre-existing break found and fixed (a93cde3)**: mycila `license-maven-plugin` doesn't know asciidoc
  beyond `ASCIIDOC_STYLE`, which requires a **blank line after the closing `////`**; the operator reference
  and plugin-author guide lacked it, so `license:check` (bound to `verify`) had been failing on `main` since
  P16 — the last CI run at HEAD was red. The new shell script additionally had to satisfy `script_style`:
  the shebang + license comment block must be the *whole* leading comment block, with documentation
  comments placed after `set -euo pipefail` (a contiguous `#` block is read as one header and fails strict
  matching even with correct content — mycila's `format` deletes the "extra" comment lines, which is how
  this was pinned down). All 8 license-checked files pass.
- Headers for the doc itself: `////` + two-space `//` lines + blank line after the closing `////`, matching
  the other asciidoc pages and what `license:format` produces.
- Terminology check on the doc: no bare "field" (normalized to "instance field"), no plan references,
  no layer shorthand. Contract javadoc remains the normative text; the page defers to it, per P14/P17.
- README's Documentation section now lists three pages (operator reference, plugin-author guide, SPI
  compatibility policy).

## 15. Dependency-upgrade playbook (P19, 2026-12-10)

Wrote `docs/upgrading-kroxylicious.adoc`. As with P16–P18: no asciidoc toolchain — the page is
validated structurally by hand (all anchors resolve, `|===`/`----` blocks balanced, blank line
after the closing `////` per the license-check rule), no plan references, terminology consistent
with the other pages. Full `mvn verify` green incl. the ITs. Facts worth recording:

- **Everything checkable was checked from the local artifacts, not from memory.** `kroxylicious-api`
  0.25.1 contains ~740 classes under `io/kroxylicious/kafka/common` — the vendored fork (Apache Kafka
  tag 4.3.0 sources, per §1); `kroxylicious-bom` manages every Kroxylicious artifact this project
  consumes (`kroxylicious-api`, `kroxylicious-runtime`, `kroxylicious-identity-api`,
  `kroxylicious-filter-test-support`, `kroxylicious-integration-test-support`) except
  `io.kroxylicious.testing:testing-junit5-extension`, which lives on the `testing-parent` release
  train (pinned separately by `kroxylicious.testing.version`, 0.16.0). `testing-parent` 0.16.0 builds
  against `kafka.version` 4.3.1 with awaitility 4.3.0 and log4j 2.26.1 — matching the parent pom's
  comments. (One claim in those comments did not survive checking: the kroxylicious BOM does not manage
  `kafka-clients` — `kroxylicious-api` vendors the record model self-contained — so the doc now says this
  project pins no kafka-clients at all; the pom comment was corrected to match.)
- **The honest coupling to state was the API-surface one.** `manipulation-records` exposes
  Kroxylicious types in public signatures (`BatchView.compression()` → internal `CompressionType`,
  `RecordView.headers()`/`ResolvedRecord` → `Header`, `RecordFrames.of(BaseRecords)`,
  `applyAsync(...)` → `CompletionStage<MemoryRecords>`, `configure` → `PluginConfigurationException`
  in manipulation-spi). Therefore the ordering of signals on an upstream bump is: compile failure in
  manipulation-records/spi first; the japicmp gate only if the repair reaches a covered signature
  (and then the breaking-on-purpose path in the SPI compatibility policy applies — never
  `-Djapicmp.skip`). The pin never moves the japicmp baseline; that gate compares our jars against
  our own last release.
- The page deliberately scopes the drift checklist by what's verified at 0.25.1 (identity bridge —
  `Identity`/`Principal` deprecated for removal, `@SuppressWarnings("removal")` in manipulation-filter;
  message-class wire semantics pinned by unit + ITs, not by compilers; legacy record classes carried
  wholesale by the vendoring, fail-closed per P2).
- The upgrade procedure is one commit (pin + micrometer/jackson/slf4j if moved + testing-rail
  alignment), ITs from the reactor only, and docs that quote the pin by hand — README's "currently
  0.25.1" line and the operator-reference installing section were both given the link.
- Kafka client version matrix for the ITs (e.g. last two supported lines) was recorded as deferred to
  release time, per the phase definition — not decided here.
- README's Documentation section now lists four pages.
## 16. Compression configuration surface (2026-12-10)

Operator feedback on the `compressionType` config axis, acted on before 0.1.0 (so no compat shims):

- **Spellings are now the Kafka ones.** `Then.compressionType` no longer exposes the vendored
  `io.kroxylicious.kafka.common.record.internal.CompressionType` enum (whose constants are SCREAMING and
  whose `toString()` is lowercase — the trap the old docs called out). New config-side enum
  `CompressionTarget` in `...filter.config` with lowercase `@JsonValue` wire spellings
  (`preserve`, `none`, `gzip`, `snappy`, `lz4`, `zstd` — exactly Kafka's `compression.type` values), a
  case-insensitive `@JsonCreator` (the established `ErrorPolicy.Policy` pattern), and no aliases
  (no `uncompressed`). Unknown values fail binding with the expected-list message.
  `then().compressionType()` is now non-null: absent is normalized to `preserve` in the compact
  constructor (steps/onError do the same). `toCompressionType()` (package-private) maps PRESERVE → null
  (keep source) at the `initialize()` boundary; `CompiledManipulation` stays vendored-`CompressionType`-typed
  (null = keep), so the engine, encoder and their tests are untouched.
- **`preserve` exists; `none` still forces uncompressed.** `preserve` = keep whatever codec the incoming
  batch used (the old implicit default of absent, now explicit). The old docs conflated "absent" with keep;
  now absent *is* `preserve`.
- **Levels: not configurable, schema reserved for it.** Apache Kafka does support per-codec compression
  levels (KIP-390: `compression.gzip.level`, `compression.lz4.level`, `compression.zstd.level` on producer,
  topic and broker configs; not snappy). Decided (Tom, 2026-12-10): not implemented now, but the schema must
  grow it without breaking changes. Shape chosen: keep `compressionType` scalar and add a `compressionLevel`
  sibling key when the feature lands (one int is enough — exactly one codec is active per manipulation);
  validated at startup against the configured codec's range (gzip 1–9 or -1, lz4 1–17, zstd -131072–22),
  rejected for `snappy`/`none`/`preserve`. `compressionLevel` set today fails binding as an unknown key,
  as before. Rejected: an object form (`compression: { type: zstd }`) — more verbose for the common case and
  renames the operator key; string-or-object union — two spellings forever, against the single-spelling ethos.
- **Incoming-level detection is a dead end; documented as such.** An incoming batch's compression level is not
  recoverable from the wire format: zstd frames carry no level field (and single-segment frames, written for
  small payloads, carry no Window_Descriptor either, so even the weak level→windowLog correlation is gone);
  lz4 frames record only the block max size, not the strategy/level (and highCompressor vs fastCompressor is
  indistinguishable); snappy has no levels at all. gzip's only signal is the XFL header byte (4 = fastest,
  2 = max, else unspecified, RFC 1952 §2.3.1) — and Java's own `GZIPOutputStream` **always writes XFL=0**
  (verified experimentally: the JDK hand-writes the gzip header; `def.setLevel` after construction has no
  effect on it; XFL=0 for every level tested), so Kafka→Kafka gzip traffic carries no signal either. Only some
  native producers (zlib via librdkafka, Go's compress/gzip, Python's gzip) set XFL, and only for levels 1 and
  9. Decided: **no detection, no hint** — same-codec recompression happens at the codec default (zstd 3,
  lz4 9, gzip's JDK default), exactly what Kafka itself does everywhere. The KIP-390 `compressionLevel`
  config, when it lands, is the supported way to control the level; `Compression.of(type).build()` in
  `BatchEncoder` is the only call site that takes a level, so the change is contained.
  Not implemented deliberately: a gzip-XFL best-effort hint (4→1, 2→9) — producer-dependent, often absent,
  and can only fire for `gzip`; revisit only if operators ask.

Docs (operator-reference `then` table, new "Compression levels" subsection), javadoc on
`CompressionTarget`/`Then`, and `plan-manipulation.md` spellings updated.
## 17. Needs fixing (2026-12-10) — flagged by Tom in review of the compression docs

- **Legacy-format batch (magic < 2) + any non-keep edit ⇒ the transform fails, and the whole
  request/response fails with it** (the P2 fail-closed decision; `BatchEncoder` throws
  `IllegalStateException`; `manipulation.errors{policy=fail}`; connection closed). Tom's judgement
  (2026-12-10): this is **not a good default**. A legacy batch (Kafka 4 cannot produce v0/v1; only
  old segments read from the broker can carry them) should not be able to take down an entire
  produce request or fetch response because a batch edit — possibly one the operator considers
  routine (recompression) — can't be applied. To decide: what should happen instead (e.g. forward
  the batch untouched and count/log it, or drop only those edits with a metric, or fail only that
  partition rather than the message), and whether it interacts with `onError`. **Behaviour is left
  unchanged for now**; the operator-reference page still documents fail-closed reality. Do not
  "fix" this silently — it needs a design decision and tests.
- **Same-codec `compressionType` still decodes and re-encodes the batch.** `RecordFrames.encodeBatch`
  only takes the pristine byte-copy fast path when the batch edit is all-keep (i.e. no
  `compressionType` configured at all). Configuring `compressionType: zstd` on an incoming zstd
  batch therefore decompresses and re-compresses it (at the codec default) even when no record
  edit, no drop and no timestamp shift is configured — extra CPU, and output bytes and level can
  change for no operator-visible reason. Tom's expectation: recompression only happens when the
  configured codec differs from the incoming codec. That is not what the engine does today (and
  cannot be promised in general: with record edits, same-codec batches must be re-encoded). The
  correct short-circuit is narrower: same codec + no member edits + no drops + KEEP/SETTIMESTAMP
  timestamp modes (SHIFT is already covered by the header-only path) ⇒ copy verbatim. Docs were
  reworded to describe current behaviour rather than the expectation; the short-circuit is a
  candidate fix, not a decision taken.
