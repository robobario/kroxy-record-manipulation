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
