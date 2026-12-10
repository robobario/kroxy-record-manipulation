/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * One step in a manipulation's ordered pipeline of record transforms.
 *
 * <p>The {@code plugin} names the record-scope transform plugin to invoke; {@code config} is the plugin's
 * own configuration, understood only by that plugin. Steps run in configured order on every matching record.</p>
 *
 * @param plugin the name of the record-scope transform plugin (never null or empty)
 * @param config the plugin's configuration; plugin-specific, may be absent for plugins taking no configuration
 */
public record StepConfig(@JsonProperty(required = true) String plugin,
                         @Nullable Object config) {

    /**
     * Creates a step configuration.
     * @param plugin the plugin name (never null or empty)
     * @param config the plugin's configuration, or null if the plugin takes none
     * @throws NullPointerException if {@code plugin} is null
     * @throws IllegalArgumentException if {@code plugin} is empty
     */
    public StepConfig {
        Objects.requireNonNull(plugin, "plugin must not be null");
        if (plugin.isEmpty()) {
            throw new IllegalArgumentException("plugin must not be empty");
        }
    }
}
