/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import java.io.IOException;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.deser.std.StdScalarDeserializer;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Deserializes durations in either of the two spellings an operator is likely to write: the standard ISO-8601
 * form ({@code PT5M}, {@code -PT1H30M}), or the proxy's compact shorthand ({@code 5m}, {@code 1h30m}). Anything
 * else is rejected with a message naming both accepted forms.
 */
final class LenientDurationDeserializer extends StdScalarDeserializer<Duration> {

    private static final long serialVersionUID = 1L;

    private static final Pattern COMPACT = Pattern.compile(
            "(?<sign>-)?(?:(?<days>\\d+)d)?(?:(?<hours>\\d+)h)?(?:(?<minutes>\\d+)m)?"
                    + "(?:(?<seconds>\\d+)s)?(?:(?<millis>\\d+)ms)?(?:(?<micros>\\d+)[μu]s)?(?:(?<nanos>\\d+)ns)?");

    LenientDurationDeserializer() {
        super(Duration.class);
    }

    @Override
    public Duration deserialize(JsonParser parser, DeserializationContext ctxt) throws IOException {
        String text = parser.getText();
        if (text == null || text.isBlank()) {
            throw new IllegalArgumentException(expectedFormsMessage(text));
        }
        String trimmed = text.trim();
        try {
            return Duration.parse(trimmed);
        }
        catch (DateTimeParseException isoFailure) {
            Duration compact = parseCompact(trimmed);
            if (compact != null) {
                return compact;
            }
            throw new IllegalArgumentException(expectedFormsMessage(text), isoFailure);
        }
    }

    private static String expectedFormsMessage(@Nullable String text) {
        return "Expected an ISO-8601 duration such as \"PT5M\" or the proxy's compact form such as \"5m\", but got '" + text + "'";
    }

    @Nullable
    private static Duration parseCompact(String text) {
        Matcher matcher = COMPACT.matcher(text);
        if (!matcher.matches()) {
            return null;
        }
        return compact(matcher);
    }

    @Nullable
    private static Duration compact(Matcher matcher) {
        long seconds = 0;
        long nanos = 0;
        boolean seen = false;

        String days = matcher.group("days");
        if (days != null) {
            seen = true;
            seconds += ChronoUnit.DAYS.getDuration().multipliedBy(Long.parseLong(days)).getSeconds();
        }
        String hours = matcher.group("hours");
        if (hours != null) {
            seen = true;
            seconds += ChronoUnit.HOURS.getDuration().multipliedBy(Long.parseLong(hours)).getSeconds();
        }
        String minutes = matcher.group("minutes");
        if (minutes != null) {
            seen = true;
            seconds += ChronoUnit.MINUTES.getDuration().multipliedBy(Long.parseLong(minutes)).getSeconds();
        }
        String secondsPart = matcher.group("seconds");
        if (secondsPart != null) {
            seen = true;
            seconds += Long.parseLong(secondsPart);
        }
        String millis = matcher.group("millis");
        if (millis != null) {
            seen = true;
            nanos += Math.multiplyExact(Long.parseLong(millis), 1_000_000L);
        }
        String micros = matcher.group("micros");
        if (micros != null) {
            seen = true;
            nanos += Math.multiplyExact(Long.parseLong(micros), 1_000L);
        }
        String nanosPart = matcher.group("nanos");
        if (nanosPart != null) {
            seen = true;
            nanos += Long.parseLong(nanosPart);
        }
        if (!seen) {
            return null;
        }
        Duration duration = Duration.ofSeconds(seconds, nanos);
        return matcher.group("sign") != null ? duration.negated() : duration;
    }
}
