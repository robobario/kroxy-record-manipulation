/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import io.kroxylicious.kafka.common.record.internal.MemoryRecords;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * What happened to one partition: the transformed records, or the error the transform failed with. Exactly one
 * of {@code records} and {@code error} is non-null. The records are not written back to the message until the
 * message-level policy for the whole message has been decided, so a message whose partitions failed is either
 * short-circuited/failed (nothing is written back and nothing is forwarded) or forwarded (every successful
 * partition is written back; every partition whose failure carries the {@code respond} policy is error-coded).
 */
record PartitionOutcome(PartitionWorkItem item, @Nullable MemoryRecords records, @Nullable Throwable error) {

    /**
     * Creates a successful outcome.
     */
    PartitionOutcome(PartitionWorkItem item, MemoryRecords records) {
        this(item, records, null);
    }

    /**
     * Creates a failed outcome.
     */
    PartitionOutcome(PartitionWorkItem item, Throwable error) {
        this(item, null, error);
    }

    /**
     * Creates an outcome; exactly one of {@code records} and {@code error} must be non-null.
     */
    PartitionOutcome {
        if ((records == null) == (error == null)) {
            throw new IllegalArgumentException("exactly one of records and error must be non-null");
        }
    }

    /**
     * {@return true if the partition transform failed}
     */
    boolean failed() {
        return error != null;
    }
}
