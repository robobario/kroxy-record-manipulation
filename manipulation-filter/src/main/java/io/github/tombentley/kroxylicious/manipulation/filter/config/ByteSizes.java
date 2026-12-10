/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import java.io.IOException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.deser.std.StdScalarDeserializer;

/**
 * Compact binary byte sizes for the filter's configuration, spelled like the proxy spells durations, e.g.
 * {@code 512Ki}, {@code 128Mi}, {@code 1Gi}. Whole numbers and binary (powers-of-1024) units only — decimal
 * fractions ({@code 0.5Mi}), raw byte counts ({@code 134217728}) and SI units ({@code MB}) are all rejected,
 * so a size in configuration always means one thing and one thing only.
 */
final class ByteSizes {

    private static final Pattern PATTERN = Pattern.compile("(?<amount>[0-9]+)(?<unit>B|Ki|Mi|Gi|Ti)");

    private ByteSizes() {
        // utility class
    }

    /**
     * Parses a compact binary byte size.
     * @param text the text to parse (never null)
     * @return the size in bytes
     * @throws IllegalArgumentException if {@code text} is not a valid compact byte size
     */
    static long parse(String text) {
        Matcher matcher = PATTERN.matcher(text);
        if (!matcher.matches()) {
            throw new IllegalArgumentException(
                    "expected a binary byte size such as \"128Mi\" or \"1Gi\" (whole number and one of B, Ki, Mi, Gi, Ti); got \"" + text + "\"");
        }
        final long amount;
        try {
            amount = Long.parseLong(matcher.group("amount"));
        }
        catch (NumberFormatException e) {
            throw new IllegalArgumentException("binary byte size amount is out of range in \"" + text + "\"", e);
        }
        long shift = switch (matcher.group("unit")) {
            case "B" -> 0;
            case "Ki" -> 10;
            case "Mi" -> 20;
            case "Gi" -> 30;
            case "Ti" -> 40;
            default -> throw new IllegalStateException("unexpected unit in " + text);
        };
        if (shift != 0 && amount > (Long.MAX_VALUE >>> shift)) {
            throw new IllegalArgumentException("binary byte size is too large: \"" + text + "\"");
        }
        return amount << shift;
    }

    /**
     * Jackson deserializer for compact binary byte sizes, binding YAML scalar values such as {@code 128Mi} to a
     * number of bytes. Wired onto the configuration record's components with {@code @JsonDeserialize}.
     */
    static final class Deserializer extends StdScalarDeserializer<Long> {

        private static final long serialVersionUID = 1L;

        /**
         * Creates the deserializer; invoked by Jackson.
         */
        Deserializer() {
            super(Long.class);
        }

        @Override
        public Long deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
            String text = p.getValueAsString();
            if (text == null) {
                throw new JsonParseException(p, "expected a binary byte size such as \"128Mi\" or \"1Gi\" (whole number and one of B, Ki, Mi, Gi, Ti)");
            }
            try {
                return parse(text.trim());
            }
            catch (IllegalArgumentException e) {
                throw new JsonParseException(p, e.getMessage(), e);
            }
        }
    }
}
