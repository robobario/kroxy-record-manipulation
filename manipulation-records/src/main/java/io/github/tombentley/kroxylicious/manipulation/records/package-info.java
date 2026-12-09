/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p>The L0 engine for the record manipulation filter: read-only views over a partition's record batches
 * ({@link io.github.tombentley.kroxylicious.manipulation.records.BatchView} and
 * {@link io.github.tombentley.kroxylicious.manipulation.records.RecordView}), the edit model
 * ({@link io.github.tombentley.kroxylicious.manipulation.records.RecordEdit},
 * {@link io.github.tombentley.kroxylicious.manipulation.records.BatchEdit} and their header/field flavours),
 * a byte-splicing encoder, and the asynchronous, bounded-window driver
 * ({@link io.github.tombentley.kroxylicious.manipulation.records.RecordFrames} and
 * {@link io.github.tombentley.kroxylicious.manipulation.records.TransformOptions}) that applies edits to produce
 * new {@code MemoryRecords} in original order.</p>
 *
 * <p>Everything here treats the source record block as read-only slices into the wire buffer; records and batches
 * are never mutated in place. The engine is framework-internal but public Java API: the
 * {@code io.kroxylicious.kafka.common.record.internal.*} types it is built on are
 * explicitly internal to Kroxylicious and carry no stability promise, which is why this project pins
 * {@code kroxylicious.version} exactly (see plan-manipulation.md §2).</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.records;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
