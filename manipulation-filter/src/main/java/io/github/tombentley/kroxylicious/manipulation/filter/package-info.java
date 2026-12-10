/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The record-manipulation filter plugin for the Kroxylicious proxy: a Kroxylicious {@code FilterFactory}
 * plugin that rewrites Kafka records in flight.
 *
 * <p>Configured manipulations ({@code when}/{@code then} pairs) are compiled at startup into immutable runtime
 * forms; at request time, partitions whose topic and direction match are transformed and unmatched partitions
 * are forwarded untouched.</p>
 *
 * <p>Packages: {@code config} carries the configuration model; {@code service} carries the plugin interface for
 * shared named services. The record-axis fold, the per-step stage input and the ApplyTo bridge (the
 * record-scope-to-payload-scope device) live in this package; the fold classes are package-private, while
 * {@link ConfiguredStep} and {@link ApplyTo} are public by design — the former is part of the compiled
 * manipulation, the latter is the bridge plugin.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.filter;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
