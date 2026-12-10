/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.List;

import io.kroxylicious.kafka.common.record.internal.BaseRecords;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.MutableRecordBatch;

/**
 * Computes the estimated reservation — the number of bytes the inflight budget must admit before a message
 * carrying manipulation work may begin. Estimation is deliberately approximate, and deliberately saturating:
 * the bound that matters is {@code Σ reservations ≤ budget}, so any estimator that is at least the typical
 * usage will do. Precision only wastes capacity; correctness only needs the bound.
 *
 * <p>Per partition, the records' batches are summed. A compressed batch reserves
 * {@code compressedSize × decompressionMultiplier} (the compressed size is known up front; the multiplier covers
 * the decode); an uncompressed batch reserves its exact size. The total is then multiplied by
 * {@code expansionMultiplier} to cover the encoded output. Everything saturates at {@code Long.MAX_VALUE}.</p>
 */
final class MessageCharge {

    private static final double LONG_MAX_VALUE_AS_DOUBLE = 9223372036854775808.0; // 2^63, one past Long.MAX_VALUE

    private MessageCharge() {
        // utility class
    }

    /**
     * {@return the estimated reservation for the given work items, in bytes}
     */
    static long of(List<PartitionWorkItem> workItems, double decompressionMultiplier, double expansionMultiplier) {
        long decodeSide = 0;
        for (PartitionWorkItem item : workItems) {
            decodeSide = saturatingAdd(decodeSide, estimateRecords(item.records(), decompressionMultiplier));
        }
        return saturatingMultiply(decodeSide, expansionMultiplier);
    }

    private static long estimateRecords(BaseRecords records, double decompressionMultiplier) {
        if (records instanceof MemoryRecords memoryRecords) {
            // The batches are walked without decoding: only headers are read here.
            long sum = 0;
            for (MutableRecordBatch batch : memoryRecords.batches()) {
                long size = batch.sizeInBytes();
                sum = saturatingAdd(sum, saturatingMultiply(size, batch.isCompressed() ? decompressionMultiplier : 1.0));
            }
            return sum;
        }
        // Not a MemoryRecords (never happens on the wire in this proxy): fall back to the compressed-size heuristic
        // for the whole thing rather than fail the message.
        return saturatingMultiply(records.sizeInBytes(), decompressionMultiplier);
    }

    private static long saturatingAdd(long a, long b) {
        long sum = a + b;
        // both operands are non-negative, so overflow always wraps negative
        return sum < 0 ? Long.MAX_VALUE : sum;
    }

    private static long saturatingMultiply(long a, double factor) {
        double result = (double) a * factor;
        if (!(result < LONG_MAX_VALUE_AS_DOUBLE)) {
            // covers overflow and NaN
            return Long.MAX_VALUE;
        }
        return (long) result;
    }
}
