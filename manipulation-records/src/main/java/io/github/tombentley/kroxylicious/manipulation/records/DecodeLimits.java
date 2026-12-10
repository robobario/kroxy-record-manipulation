/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.records;

/**
 * The decode-time caps applied while materializing record views. {@link #DEFAULTS} applies the shipped defaults
 * (64 MiB of decompressed record bytes per batch; 10,000 records per batch).
 */
record DecodeLimits(long maxDecompressedBytes, int maxRecords) {

    /** The default cap on decompressed record bytes per batch (64 MiB). */
    static final long DEFAULT_MAX_DECOMPRESSED_BYTES = 64L * 1024 * 1024;
    /** The default cap on records per batch. */
    static final int DEFAULT_MAX_RECORDS = 10_000;
    /** The shipped defaults. */
    static final DecodeLimits DEFAULTS = new DecodeLimits(DEFAULT_MAX_DECOMPRESSED_BYTES, DEFAULT_MAX_RECORDS);

    DecodeLimits {
        if (maxDecompressedBytes < 1) {
            throw new IllegalArgumentException("maxDecompressedBytes must be at least 1, was " + maxDecompressedBytes);
        }
        if (maxRecords < 1) {
            throw new IllegalArgumentException("maxRecords must be at least 1, was " + maxRecords);
        }
    }
}
