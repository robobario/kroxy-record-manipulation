/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import java.util.Locale;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonValue;

/**
 * The terminal policy applied when a manipulation of a record fails.
 *
 * <p>The policy is always expressed as a map in configuration, with {@code policy} as the only
 * discriminant: {@code onError: { policy: fail }}. The map may grow further members over time; unknown
 * members are rejected like any other configuration error.</p>
 *
 * <p>The configured policy is direction-sensitive: some policies are only legal for records flowing in
 * one direction. A configuration that violates those rules is rejected when the filter starts, not when
 * it first fails a record.</p>
 *
 * @param policy the terminal behaviour when a manipulation fails (never null)
 */
public record ErrorPolicy(@JsonProperty(required = true) Policy policy) {

    /**
     * The terminal behaviour when a manipulation fails.
     */
    public enum Policy {

        /**
         * Fail the partition and the enclosing request/response. The connection is closed and nothing is
         * forwarded. The default.
         */
        FAIL,

        /**
         * Drop the record (fetch direction only). Rejected at startup for produce direction.
         */
        DROP,

        /**
         * Reply with an error for the failed partition(s) instead of forwarding/serving them.
         */
        RESPOND,

        /**
         * Pass the record through unchanged, logging the failure and counting it. Explicit, never the default.
         */
        PASSTHROUGH;

        private final String wire = name().toLowerCase(Locale.ROOT);

        /**
         * {@return the lowercase configuration spelling of this policy}
         */
        @JsonValue
        public String wire() {
            return wire;
        }

        /**
         * Parses a policy from its configuration spelling, case-insensitively.
         * @param wire the configured value (never null)
         * @return the policy
         * @throws IllegalArgumentException if the value names no known policy
         */
        @JsonCreator
        public static Policy fromWire(String wire) {
            if (wire != null) {
                for (Policy policy : values()) {
                    if (policy.wire.equalsIgnoreCase(wire)) {
                        return policy;
                    }
                }
            }
            throw new IllegalArgumentException(
                    "Unknown onError policy '" + wire + "'; expected one of fail, drop, respond, passthrough");
        }
    }

    private static final ErrorPolicy FAIL = new ErrorPolicy(Policy.FAIL);

    /**
     * Creates the policy.
     * @param policy the terminal policy (never null)
     * @throws NullPointerException if {@code policy} is null
     */
    public ErrorPolicy {
        Objects.requireNonNull(policy, "policy must not be null");
    }

    /**
     * {@return the {@code fail} policy (the default when none is configured)}
     */
    public static ErrorPolicy fail() {
        return FAIL;
    }
}
