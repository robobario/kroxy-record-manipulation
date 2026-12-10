/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import com.fasterxml.jackson.annotation.JsonProperty;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Criteria for when a {@link Manipulation} should apply: the direction the records are travelling, the
 * topic they belong to, and the subject of the client on whose behalf they are being processed.
 *
 * @param direction whether the manipulation applies to records headed into the cluster (produce requests)
 *                  or out of it (fetch and share-fetch responses); required
 * @param inTopic   a criteria on the record's containing topic; absent means all topics
 * @param clientSubject a criteria on the client subject; absent means all clients, including anonymous ones
 */
public record When(
                   @JsonProperty(required = true) Direction direction,
                   @Nullable TopicName inTopic,
                   @Nullable SubjectMatch clientSubject) {}
