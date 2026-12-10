/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi;

import java.util.Objects;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A failure raised by a step while processing a record: either the record (or the step's own configuration)
 * could not be handled {@linkplain #permanent(String) permanently}, or a {@linkplain #dependency(String)
 * dependency} the step relies on failed. Unchecked.
 *
 * <p>The {@link Category category} travels with the failure and tells the calling flow whether the failure is
 * permanent or potentially transient; it does not dictate what the flow does about it.</p>
 *
 * <p>Only the factories create instances; the constructors are not part of the API. The factories exist so that
 * a step never has to decide — or guess — how to categorise a failure it cannot describe any more precisely than
 * "permanent" or "dependency".</p>
 */
public final class TransformException extends RuntimeException {

    /**
     * Whether a failure is permanent or attributable to a dependency.
     */
    public enum Category {

        /**
         * The failure is attributable to the record or to the step itself — a malformed payload, a violation of
         * the step's configuration. Retrying with the same input will not help.
         */
        PERMANENT,

        /**
         * The failure is attributable to something the step depends on — a registry, a key service, I/O of any
         * kind. Retrying later may succeed.
         */
        DEPENDENCY
    }

    /** The category of this failure; see {@link #category()}. */
    private final Category category;

    private TransformException(Category category, String message, @Nullable Throwable cause) {
        super(message, cause);
        this.category = category;
    }

    /**
     * {@return the category of this failure}
     */
    public Category category() {
        return category;
    }

    /**
     * Creates a permanent failure with the given message.
     * @param message what went wrong (never null)
     * @return the exception
     * @throws NullPointerException if {@code message} is null
     */
    public static TransformException permanent(String message) {
        return new TransformException(Category.PERMANENT, Objects.requireNonNull(message, "message"), null);
    }

    /**
     * Creates a permanent failure with the given message and cause.
     * @param message what went wrong (never null)
     * @param cause the underlying failure (never null)
     * @return the exception
     * @throws NullPointerException if {@code message} or {@code cause} is null
     */
    public static TransformException permanent(String message, Throwable cause) {
        return new TransformException(Category.PERMANENT, Objects.requireNonNull(message, "message"),
                Objects.requireNonNull(cause, "cause"));
    }

    /**
     * Creates a dependency failure with the given message.
     * @param message what went wrong (never null)
     * @return the exception
     * @throws NullPointerException if {@code message} is null
     */
    public static TransformException dependency(String message) {
        return new TransformException(Category.DEPENDENCY, Objects.requireNonNull(message, "message"), null);
    }

    /**
     * Creates a dependency failure with the given message and cause.
     * @param message what went wrong (never null)
     * @param cause the underlying failure (never null)
     * @return the exception
     * @throws NullPointerException if {@code message} or {@code cause} is null
     */
    public static TransformException dependency(String message, Throwable cause) {
        return new TransformException(Category.DEPENDENCY, Objects.requireNonNull(message, "message"),
                Objects.requireNonNull(cause, "cause"));
    }
}
