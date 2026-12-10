/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Configuration for the record manipulation filter.
 *
 * <p>Example:</p>
 * <pre>{@code
 * config:
 *   windowSize: 50            # optional, this is the default
 *   onError: { policy: fail } # optional, this is the default
 *   resourceControl:          # optional; the documented defaults apply
 *     inflightBudgetBytes: 128Mi
 *     decompressedBatchLimitBytes: 64Mi
 *     maxRecordsPerBatch: 10000
 *     decompressionMultiplier: 4.0
 *     expansionMultiplier: 2.0
 *   services:
 *     - name: registry
 *       type: SomeService
 *       config:
 *         url: https://registry.example.internal
 *   manipulations:
 *     - when: { direction: INTO_CLUSTER, inTopic: { withName: orders } }
 *       then:
 *         compressionType: ZSTD
 *         shiftTimestampBy: 5m
 *         steps:
 *           - plugin: InjectHeader
 *             config: { key: x-trace-id, value: "00-abc-01" }
 *         onError: { policy: respond }
 * }</pre>
 *
 * @param onError the default error policy for manipulations that do not set one of their own;
 *                defaults to {@code fail}
 * @param windowSize the maximum number of records whose transform is in flight at once, across the whole
 *                   pipeline; defaults to {@link #DEFAULT_WINDOW_SIZE}. Must be at least 1
 * @param services named services shared by the plugins of this filter, created at startup and closed with it;
 *                 may be absent
 * @param manipulations the configured manipulations, in application order; required, may be empty (every
 *                      record passes through unchanged)
 * @param resourceControl memory-budget and decode-time cap configuration for record processing; may be absent
 *                        (the documented defaults apply)
 */
public record RecordManipulationConfig(
                                       @Nullable ErrorPolicy onError,
                                       @Nullable Integer windowSize,
                                       @Nullable List<NamedService> services,
                                       @JsonProperty(required = true) List<Manipulation> manipulations,
                                       @Nullable ResourceControl resourceControl) {

    /**
     * The default for {@code windowSize} when it is not configured.
     */
    public static final int DEFAULT_WINDOW_SIZE = 50;

    /**
     * Creates a config with the default resource-control configuration.
     * @param onError the default error policy; may be null (defaults to {@code fail})
     * @param windowSize the window size; may be null (defaults to {@link #DEFAULT_WINDOW_SIZE})
     * @param services the named services; may be null (empty)
     * @param manipulations the manipulations; required
     */
    public RecordManipulationConfig(@Nullable ErrorPolicy onError,
                                    @Nullable Integer windowSize,
                                    @Nullable List<NamedService> services,
                                    List<Manipulation> manipulations) {
        this(onError, windowSize, services, manipulations, null);
    }

    /**
     * Applies the documented defaults, validates the window size, and defensively copies the collections.
     */
    public RecordManipulationConfig {
        onError = onError != null ? onError : ErrorPolicy.fail();
        windowSize = windowSize != null ? windowSize : DEFAULT_WINDOW_SIZE;
        if (windowSize < 1) {
            throw new IllegalArgumentException("windowSize must be at least 1 (was " + windowSize + ")");
        }
        services = services == null ? List.of() : List.copyOf(services);
        manipulations = Objects.requireNonNull(manipulations, "manipulations must not be null");
        manipulations = List.copyOf(manipulations);
        resourceControl = resourceControl != null ? resourceControl : ResourceControl.DEFAULTS;
    }
}
