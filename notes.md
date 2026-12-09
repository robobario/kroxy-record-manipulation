# Working notes

Scratchpad for discoveries made while building the filter, with sources, so we can
follow up later. Not a plan; entries may be superseded. Dated 2026-12-09 (P1 port of
the L0 read model & edit types).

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

- P2 encoder: `BatchEncoder.encode()` handles `magic < V2` by copying the batch
  **verbatim** ("The bespoke encoder only understands v2"). That silently discards any
  edits computed for the batch's records — contrary to the plan's "never silently drop
  configuration" rule. When P2 ports the encoder, decide deliberately: recommended is to
  fail closed with attribution (e.g. `IllegalStateException`/transform failure naming the
  batch) when a legacy batch arrives with any non-keep edit, plus at minimum a WARN +
  metric. Passthrough-verbatim with metric would be the lenient alternative. Also note
  views were still materialized (decode is paid for) before the verbatim copy happens.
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
- Vendored `MemoryRecords.withRecords(...)` overloads use `TimestampType.CREATE_TIME` and
  magic v2 only; there is no public API for building legacy batches in tests.
- Control batch via `RecordTestUtils.abortTransactionControlBatch(0)` builds an
  end-txn-marker control batch with 1 record; `isControlBatch() == true`.

## 5. Engine port status (context for follow-ups)

- P1 (read model & edits) landed: see commit `5ebdd98`.
- Deferred by design: `BatchView.batchOrdinal()` and the `RecordFrames.of` type check →
  P2; `RecordEdit.andThen` / `RecordEdit.resolve()` / `ResolvedRecord` → P3;
  delete-horizon × timestamp-edit rejection is P2 behaviour (fail-closed) to carry a
  unit test for.
- The `RecordFrames.of` blind `ClassCastException` in the investigation becomes the
  P2/P6 checked failure with a clear message (recorded here because it confused the first
  read of the port).
