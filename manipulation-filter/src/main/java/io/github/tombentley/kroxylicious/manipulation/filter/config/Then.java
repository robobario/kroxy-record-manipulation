/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import java.time.Duration;
import java.util.List;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * What a {@link Manipulation} does to the records it matches: optional batch-level edits (the batch axis),
 * an ordered pipeline of record-scope steps (the record axis), and an optional error policy overriding the
 * filter-wide default.
 *
 * @param compressionType recompress matched batches with this codec; {@code preserve} (the default when the
 *                        key is absent) keeps whatever codec the batch used. Spellings are the lowercase
 *                        Kafka codec names; see {@link CompressionTarget}
 * @param shiftTimestampBy add this delta to every record's timestamp in matched batches; absent keeps the
 *                         timestamps. A {@link Duration} in the configuration, spelled compactly like every
 *                         other duration in the proxy's configuration ({@code 5m}, {@code -1h30m}).
 *                         Sub-millisecond precision is rejected at startup
 * @param steps the ordered pipeline of record-scope steps applied to every matched record; may be empty
 * @param onError the error policy for this manipulation, overriding the filter-wide default for failures of
 *                this manipulation; absent inherits the filter-wide default
 */
public record Then(CompressionTarget compressionType,
                   @Nullable Duration shiftTimestampBy,
                   List<StepConfig> steps,
                   @Nullable ErrorPolicy onError) {

    /**
     * Normalizes the compression target to {@link CompressionTarget#PRESERVE} when absent, and the steps list
     * to an unmodifiable copy (absent means empty).
     */
    public Then {
        compressionType = compressionType != null ? compressionType : CompressionTarget.PRESERVE;
        steps = steps == null ? List.of() : List.copyOf(steps);
    }
}
