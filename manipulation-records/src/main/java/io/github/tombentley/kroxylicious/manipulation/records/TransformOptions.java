/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.records;

import java.util.Objects;
import java.util.concurrent.Executor;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * <p>Options for the asynchronous ({@link RecordFrames#applyAsync}).</p>
 *
 * <p>The window size {@code W} bounds the number of records whose transform has been started but not yet
 * completed at once: at most {@code W} transforms are in flight across the whole driver, independently of how
 * the client framed its batches. Emission is in strict batch/offset order, so this is also the knob for
 * concurrency and external-service load.</p>
 *
 * <p>Records are emitted per batch (a batch's records all resolve before the batch is encoded and emitted), so a
 * batch that has been opened may contribute more admitted-but-not-yet-emitted records than {@code W}: the number of
 * decoded records held is bounded by {@code W} plus the size of the batch currently open ({@code W + decoded batch}).
 * A new batch is opened only while fewer than {@code W} admitted records remain un-emitted, so read-ahead is bounded
 * independently of how the client framed its batches — a slow head batch caps read-ahead and blocks emission, rather
 * than the whole stream being read into memory behind it. In the {@code linger.ms=0} case (single-record batches) the
 * bound is exactly {@code W}.</p>
 *
 * <p>The {@code executor} is the single thread that owns the output assembly. All completions are marshalled
 * onto it, and the async terminals must be invoked on it. In the proxy this is the connection's
 * {@code FilterDispatchExecutor} (the Netty event loop); in tests it is typically a same-thread executor.</p>
 */
public final class TransformOptions {

    private final int windowSize;
    private final Executor executor;

    private TransformOptions(int windowSize, Executor executor) {
        this.windowSize = windowSize;
        this.executor = executor;
    }

    /**
     * Creates a new builder. The default window size is {@code 1} until {@link Builder#windowSize(int)} is called.
     * @return a new {@link Builder}
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * {@return the window size {@code W} (the maximum number of transforms in flight at once)}
     */
    public int windowSize() {
        return windowSize;
    }

    /**
     * {@return the executor that owns the output assembly and onto which completions are marshalled}
     */
    public Executor executor() {
        return executor;
    }

    /**
     * A builder for {@link TransformOptions}.
     */
    public static final class Builder {

        private int windowSize = 1;
        private @Nullable Executor executor;

        private Builder() {
        }

        /**
         * Sets the window size {@code W}: the maximum number of transforms that may be in flight at once
         * (started but not yet completed). Must be at least 1.
         * @param windowSize the window size
         * @return this builder
         */
        public Builder windowSize(int windowSize) {
            this.windowSize = windowSize;
            return this;
        }

        /**
         * Sets the executor that owns the output assembly and onto which transform completions are marshalled.
         * @param executor the assembly executor
         * @return this builder
         */
        public Builder executor(Executor executor) {
            this.executor = executor;
            return this;
        }

        /**
         * Builds the options.
         * @return the composed {@link TransformOptions}
         * @throws IllegalArgumentException if the window size is less than 1
         * @throws NullPointerException if no executor was set
         */
        public TransformOptions build() {
            if (windowSize < 1) {
                throw new IllegalArgumentException("windowSize must be at least 1, was " + windowSize);
            }
            Objects.requireNonNull(executor, "executor must be set");
            return new TransformOptions(windowSize, executor);
        }
    }
}
