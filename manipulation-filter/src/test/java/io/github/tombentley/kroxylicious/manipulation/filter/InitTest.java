/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InitTest {

    private static final List<CompiledManipulation> NO_MANIPULATIONS = List.of();

    @Test
    void rejectsWindowSizeBelowOne() {
        assertThatThrownBy(() -> new Init(NO_MANIPULATIONS, Map.of(), 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("windowSize");
    }

    @Test
    void closeClosesServicesInReverseOrder() {
        var closed = new ArrayList<String>();
        var first = recordingCloseable("first", closed);
        var second = recordingCloseable("second", closed);
        var init = new Init(NO_MANIPULATIONS, new LinkedHashMap<>(Map.of("first", first, "second", second)), 50);

        init.close();

        assertThat(closed).containsExactly("second", "first");
    }

    @Test
    void closeClosesEverythingEvenWhenOneFails() {
        var closed = new ArrayList<String>();
        var good1 = recordingCloseable("good1", closed);
        var broken = new AutoCloseable() {
            @Override
            public void close() {
                closed.add("broken");
                throw new IllegalStateException("boom");
            }
        };
        var good2 = recordingCloseable("good2", closed);
        var init = new Init(NO_MANIPULATIONS,
                new LinkedHashMap<>(Map.of("good1", good1, "broken", broken, "good2", good2)), 50);

        assertThatThrownBy(init::close)
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("boom");
        assertThat(closed).containsExactlyInAnyOrder("good1", "broken", "good2");
    }

    @Test
    void closeSuppressesLaterFailures() {
        var first = failingCloseable(new IllegalStateException("first boom"));
        var second = failingCloseable(new IllegalStateException("second boom"));
        var init = new Init(NO_MANIPULATIONS, new LinkedHashMap<>(Map.of("first", first, "second", second)), 50);

        assertThatThrownBy(init::close)
                .satisfies(e -> {
                    assertThat(e).hasMessageContaining("second boom");
                    assertThat(e.getSuppressed()).anySatisfy(s -> assertThat(s).hasMessageContaining("first boom"));
                });
    }

    private static AutoCloseable recordingCloseable(String name, List<String> closed) {
        return () -> closed.add(name);
    }

    private static AutoCloseable failingCloseable(RuntimeException failure) {
        return () -> {
            throw failure;
        };
    }
}
