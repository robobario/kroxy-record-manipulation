/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import java.util.Objects;
import java.util.Set;

import com.fasterxml.jackson.annotation.JsonProperty;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Criteria matching a client principal by type and name. The principal type is matched against the
 * principal implementation class name, for example {@code io.kroxylicious.proxy.authentication.User}:
 *
 * <pre>{@code
 * containsPrincipal:
 *   withType: io.kroxylicious.proxy.authentication.User
 *   withName: alice
 * }</pre>
 *
 * Exactly one of {@code withName}, {@code withNameIn} and {@code withNameMatching} is required;
 * {@code withNameMatching} is a regular expression matched against the whole principal name.
 *
 * @param withType the fully-qualified class name of the principal implementation, for example
 *                 {@code io.kroxylicious.proxy.authentication.User} (never null or empty)
 * @param withName match exactly this principal name
 * @param withNameIn match any principal name in this set
 * @param withNameMatching match any principal name matching this regular expression (whole-name match)
 */
public record PrincipalMatch(@JsonProperty(required = true) String withType,
                             @Nullable String withName,
                             @Nullable Set<String> withNameIn,
                             @Nullable String withNameMatching) {

    public static final String MSG = "Exactly one of `withName`, `withNameIn` and `withNameMatching` is required";

    /**
     * Checks the exactly-one-of rule and defensively copies {@code withNameIn}.
     */
    public PrincipalMatch {
        Objects.requireNonNull(withType, "withType is required");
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
     * Matches exactly {@code name} for principals of the type {@code type}.
     * @param type the fully-qualified principal implementation class name
     * @param name the principal name
     * @return the matcher
     */
    public static PrincipalMatch is(String type, String name) {
        return new PrincipalMatch(type, name, null, null);
    }

    /**
     * Matches any of {@code names} for principals of the type {@code type}.
     * @param type the fully-qualified principal implementation class name
     * @param names the principal names
     * @return the matcher
     */
    public static PrincipalMatch isIn(String type, Set<String> names) {
        return new PrincipalMatch(type, null, names, null);
    }

    /**
     * Matches any principal name matching {@code pattern} (a whole-name regular expression match) for
     * principals of the type {@code type}.
     * @param type the fully-qualified principal implementation class name
     * @param pattern the regular expression
     * @return the matcher
     */
    public static PrincipalMatch matches(String type, String pattern) {
        return new PrincipalMatch(type, null, null, pattern);
    }
}
