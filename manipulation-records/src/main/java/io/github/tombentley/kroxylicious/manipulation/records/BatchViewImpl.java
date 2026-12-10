/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.records;

import java.util.ArrayList;
import java.util.List;

import io.kroxylicious.kafka.common.record.TimestampType;
import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.RecordBatch;
import io.kroxylicious.kafka.common.utils.BufferSupplier;

/**
 * A {@link BatchView} backed by an inherited {@link RecordBatch}. Iterating {@link #records()} decodes (and, for
 * a compressed batch, decompresses) the records.
 *
 * <p>Decoding is capped by the {@link DecodeLimits} this view was created with: the batch's declared record count
 * is checked when the view is created, and the records are decoded through a streaming iterator that counts records
 * and decompressed bytes as it goes, failing with {@link DecompressionLimitException} before a batch that exceeds
 * the limits is materialized.</p>
 */
final class BatchViewImpl implements BatchView {

    private final RecordBatch batch;
    private final int batchOrdinal;
    private final DecodeLimits limits;

    BatchViewImpl(RecordBatch batch, int batchOrdinal) {
        this(batch, batchOrdinal, DecodeLimits.DEFAULTS);
    }

    BatchViewImpl(RecordBatch batch, int batchOrdinal, DecodeLimits limits) {
        this.batch = batch;
        this.batchOrdinal = batchOrdinal;
        this.limits = limits;
        Integer declared = batch.countOrNull();
        if (declared != null && declared > limits.maxRecords()) {
            throw new DecompressionLimitException("batch (base offset " + batch.baseOffset() + ", ordinal " + batchOrdinal
                    + ") declares " + declared + " records, exceeding the limit of " + limits.maxRecords() + " records per batch");
        }
    }

    @Override
    public long baseOffset() {
        return batch.baseOffset();
    }

    @Override
    public long lastOffset() {
        return batch.lastOffset();
    }

    @Override
    public byte magic() {
        return batch.magic();
    }

    @Override
    public long maxTimestamp() {
        return batch.maxTimestamp();
    }

    @Override
    public TimestampType timestampType() {
        return batch.timestampType();
    }

    @Override
    public CompressionType compression() {
        return batch.compressionType();
    }

    @Override
    public long producerId() {
        return batch.producerId();
    }

    @Override
    public short producerEpoch() {
        return batch.producerEpoch();
    }

    @Override
    public int baseSequence() {
        return batch.baseSequence();
    }

    @Override
    public int partitionLeaderEpoch() {
        return batch.partitionLeaderEpoch();
    }

    @Override
    public boolean isTransactional() {
        return batch.isTransactional();
    }

    @Override
    public int batchOrdinal() {
        return batchOrdinal;
    }

    @Override
    public boolean isControlBatch() {
        return batch.isControlBatch();
    }

    @Override
    public int numRecords() {
        Integer count = batch.countOrNull();
        return count == null ? 0 : count;
    }

    @Override
    public Iterable<RecordView> records() {
        return () -> decodeRecords().iterator();
    }

    /**
     * Decodes the batch's records, capping the decompressed bytes read and the number of records decoded. The
     * decompression stream is opened and closed within this call; nothing is retained beyond the returned views.
     *
     * @throws DecompressionLimitException if the batch's records exceed either decode cap
     */
    private List<RecordView> decodeRecords() {
        List<RecordView> views = new ArrayList<>();
        long bytes = 0;
        int count = 0;
        // The streaming iterator parses one record at a time without materializing them all up front; the counters
        // here are what bound a decompression bomb, so a batch that trips a limit is aborted before it is fully
        // materialized. Legacy batches honour the same caps.
        try (var iterator = batch.streamingIterator(BufferSupplier.NO_CACHING)) {
            while (iterator.hasNext()) {
                count++;
                if (count > limits.maxRecords()) {
                    throw new DecompressionLimitException("batch (base offset " + batch.baseOffset() + ", ordinal " + batchOrdinal
                            + ") decodes more than " + limits.maxRecords() + " records");
                }
                Record record = iterator.next();
                bytes += record.sizeInBytes();
                if (bytes > limits.maxDecompressedBytes()) {
                    throw new DecompressionLimitException("batch (base offset " + batch.baseOffset() + ", ordinal " + batchOrdinal
                            + ") decodes more than " + limits.maxDecompressedBytes() + " bytes of record data");
                }
                views.add(new RecordViewImpl(record));
            }
        }
        return views;
    }
}
