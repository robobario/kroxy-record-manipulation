/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

/**
 * Criteria for when a {@link Manipulation} should apply; the client-subject half of the {@code when} clause.
 * The subject is the identity of the client on whose behalf the proxy is processing the request; a client
 * with no authentication configured is anonymous and matches no principal criterion.
 *
 * @param containsPrincipal the principal criterion to hold for the client's subject
 */
public record SubjectMatch(PrincipalMatch containsPrincipal) {}
