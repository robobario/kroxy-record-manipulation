/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.List;
import java.util.Map;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * Initialization data for the manipulation filter: the compiled manipulations, the named services created at
 * startup (closed with the filter), and the record-transform window size.
 *
 * @param compiledManipulations the compiled manipulations, in configured order
 * @param services the named services created at startup, by name; closed by {@link #close()}
 * @param windowSize the maximum number of records whose transform is in flight at once
 */
public record Init(List<CompiledManipulation> compiledManipulations,
                   Map<String, AutoCloseable> services,
                   int windowSize) {

    /**
     * Copies the collections defensively and validates the window size.
     */
    public Init {
        compiledManipulations = List.copyOf(compiledManipulations);
        services = Map.copyOf(services);
        if (windowSize < 1) {
            throw new IllegalArgumentException("windowSize must be at least 1 (was " + windowSize + ")");
        }
    }

    /**
     * Closes the named services, in reverse order of creation. Every service is closed even if an earlier one
     * fails; if any service fails to close, the first failure is thrown with the later ones suppressed.
     *
     * @throws RuntimeException if any service fails to close (the first such failure), with later failures suppressed
     */
    @SuppressFBWarnings("THROWS_METHOD_THROWS_RUNTIMEEXCEPTION") // the proxy's filter-chain teardown aggregates RuntimeExceptions from close(); surfacing is the contract
    void close() {
        RuntimeException first = null;
        List<Map.Entry<String, AutoCloseable>> entries = List.copyOf(services.entrySet());
        for (int i = entries.size() - 1; i >= 0; i--) {
            var entry = entries.get(i);
            try {
                entry.getValue().close();
            }
            catch (Exception e) {
                RuntimeException failure = e instanceof RuntimeException runtimeException
                        ? runtimeException
                        : new IllegalStateException("Failed to close service '" + entry.getKey() + "'", e);
                if (first == null) {
                    first = failure;
                }
                else {
                    first.addSuppressed(failure);
                }
            }
        }
        if (first != null) {
            throw first;
        }
    }
}
