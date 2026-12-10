/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import java.time.Duration;
import java.util.List;

import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

import io.kroxylicious.kafka.common.record.internal.CompressionType;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * What a {@link Manipulation} does to the records it matches: optional batch-level edits (the batch axis),
 * an ordered pipeline of record-scope steps (the record axis), and an optional error policy overriding the
 * filter-wide default.
 *
 * @param compressionType recompress matched batches with this codec; absent keeps the source compression
 * @param shiftTimestampBy add this delta to every record's timestamp in matched batches; absent keeps the
 *                         timestamps. A {@link Duration} in the configuration, spelled either ISO-8601
 *                         ({@code PT5M}) or in the proxy's compact form ({@code 5m}, {@code -1h30m}).
 *                         Sub-millisecond precision is rejected at startup
 * @param steps the ordered pipeline of record-scope steps applied to every matched record; may be empty
 * @param onError the error policy for this manipulation, overriding the filter-wide default for failures of
 *                this manipulation; absent inherits the filter-wide default
 */
public record Then(@Nullable CompressionType compressionType,
                   @JsonDeserialize(using = LenientDurationDeserializer.class) @Nullable Duration shiftTimestampBy,
                   List<StepConfig> steps,
                   @Nullable ErrorPolicy onError) {

    /**
     * Normalizes the steps list to an unmodifiable copy; absent means empty.
     */
    public Then {
        steps = steps == null ? List.of() : List.copyOf(steps);
    }
}
