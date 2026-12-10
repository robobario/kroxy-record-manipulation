/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import java.util.Set;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Criteria for when a {@link Manipulation} should apply; the topic half of the {@code when} clause.
 * Exactly one of the three forms is required:
 *
 * <pre>{@code
 * inTopic: { withName: orders }
 * inTopic: { withNameIn: [orders, payments] }
 * inTopic: { withNameMatching: "orders-.*" }
 * }</pre>
 *
 * <p>{@code withNameMatching} is a regular expression matched against the whole topic name.</p>
 *
 * @param withName match exactly this topic name
 * @param withNameIn match any topic name in this set
 * @param withNameMatching match any topic name matching this regular expression (whole-name match)
 */
public record TopicName(@Nullable String withName,
                        @Nullable Set<String> withNameIn,
                        @Nullable String withNameMatching) {

    public static final String MSG = "Exactly one of `withName`, `withNameIn` and `withNameMatching` is required";

    /**
     * Checks the exactly-one-of rule and defensively copies {@code withNameIn}.
     */
    public TopicName {
        withNameIn = withNameIn == null ? null : Set.copyOf(withNameIn);
        if (withName != null) {
            if (withNameIn != null || withNameMatching != null) {
                throw new IllegalArgumentException(MSG);
            }
        }
        else if (withNameIn != null) {
            if (withNameMatching != null) {
                throw new IllegalArgumentException(MSG);
            }
        }
        else if (withNameMatching == null) {
            throw new IllegalArgumentException(MSG);
        }
    }

    /**
     * Matches exactly {@code name}.
     * @param name the topic name
     * @return the matcher
     */
    public static TopicName is(String name) {
        return new TopicName(name, null, null);
    }

    /**
     * Matches any of {@code names}.
     * @param names the topic names
     * @return the matcher
     */
    public static TopicName isIn(Set<String> names) {
        return new TopicName(null, names, null);
    }

    /**
     * Matches any topic name matching {@code pattern} (a whole-name regular expression match).
     * @param pattern the regular expression
     * @return the matcher
     */
    public static TopicName matches(String pattern) {
        return new TopicName(null, null, pattern);
    }

}
