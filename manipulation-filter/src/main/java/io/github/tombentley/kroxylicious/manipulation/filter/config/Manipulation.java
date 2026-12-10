/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * A configured manipulation: when it applies and what it does. Each configured manipulation compiles to an
 * independent matcher; every manipulation whose {@code when} matches a record's topic and direction and the
 * client's subject applies to that record, in configured order.
 *
 * @param when the direction/topic/subject criteria for the records to act on (required)
 * @param then the batch-axis edits and record-axis steps to apply (required)
 */
public record Manipulation(@JsonProperty(required = true) When when,
                           @JsonProperty(required = true) Then then) {}
