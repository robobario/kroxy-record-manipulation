/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi;

import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordView;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;

/**
 * Everything a step may know about one record as it is processed: the batch it belongs to, the record as read
 * from the wire, and the outcome of the steps configured before it.
 *
 * <p>The buffers returned by {@link #original()} and {@link #resolved()}, the views themselves, and the headers
 * array are valid only for the duration of the step's invocation: they share memory with the record batch and
 * must not be retained, mutated or handed to another thread.</p>
 */
public interface StageInput {

    /**
     * {@return the framing metadata of the batch this record belongs to (never null)}
     */
    BatchView batch();

    /**
     * {@return the record exactly as read from the wire, untouched by any step (never null)}
     */
    RecordView original();

    /**
     * The outcome of the steps configured before this one, folded: for the first step, a {@link StepEdit}
     * carrying an edit equivalent to {@code RecordEdit.keep()}. Never null. Check the concrete type before use;
     * unless this step absorbs failures, return this value unchanged when it is a {@link StepFailure}.
     *
     * @return the folded outcome of the steps before this one (never null)
     */
    StepOutcome pending();

    /**
     * The record with the pending outcome applied — the bytes a masking step would see after earlier steps ran,
     * identical to what is written to the wire if no later step changes anything.
     *
     * <p>Defined only when the pending outcome is a {@link StepEdit} carrying an edit that does not drop the
     * record; otherwise throws {@link IllegalStateException}. A step that cannot handle that case should test
     * the pending outcome first.</p>
     *
     * @return the resolved record (never null)
     * @throws IllegalStateException if the pending outcome is a {@link StepFailure} or an edit that drops the record
     */
    ResolvedRecord resolved();
}
