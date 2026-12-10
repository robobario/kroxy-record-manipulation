/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

/**
 * Which way records are travelling through the proxy.
 *
 * <p>{@link #INTO_CLUSTER} applies to produce requests. {@link #OUT_OF_CLUSTER} applies to fetch and
 * share-fetch responses. A manipulation configured with one direction never applies to the other path.</p>
 */
public enum Direction {
    /** Records are travelling into the cluster (produce requests). */
    INTO_CLUSTER,
    /** Records are travelling out of the cluster (fetch and share-fetch responses). */
    OUT_OF_CLUSTER
}
