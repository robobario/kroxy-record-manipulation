/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.time.Duration;
import java.util.List;
import java.util.function.Predicate;

import io.kroxylicious.identity.Identity;
import io.kroxylicious.kafka.common.record.internal.CompressionType;

import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The runtime form of a configured manipulation: its compiled {@code when} matchers (topic predicate and client
 * subject guard), the batch-level edits of its {@code then} clause, the error policy in effect for it (its own,
 * or the filter-wide default it inherits), and its record-axis steps.
 *
 * <p>Topic and direction matching happens when a work item is built (before the records are traversed); the
 * subject guard is also evaluated there. Multiple manipulations may match the same record; they all apply, in
 * configured order.</p>
 *
 * <p>This type is public because it is exposed as part of {@code Init}; it is not intended for use by plugins.</p>
 *
 * @param direction the direction this manipulation applies to
 * @param subjectGuard tests the subject of the client on whose behalf the records are being processed
 * @param topicMatcher tests the record's topic name; null-safe (matches nothing when the topic is unresolved)
 * @param compressionType recompress matched batches with this codec; null keeps the source compression
 *                        (the configured {@code preserve} resolves to null here)
 * @param shiftTimestampBy add this delta to every record's timestamp; null keeps the timestamps
 * @param errorPolicy the error policy in effect for this manipulation
 * @param steps the record-axis steps, configured at startup and applied in order; empty for passthrough
 */
public record CompiledManipulation(Direction direction,
                                   Predicate<Identity> subjectGuard,
                                   Predicate<String> topicMatcher,
                                   @Nullable CompressionType compressionType,
                                   @Nullable Duration shiftTimestampBy,
                                   ErrorPolicy errorPolicy,
                                   List<ConfiguredStep> steps) {

    /**
     * Copies the steps list defensively.
     */
    public CompiledManipulation {
        steps = List.copyOf(steps);
    }
}
