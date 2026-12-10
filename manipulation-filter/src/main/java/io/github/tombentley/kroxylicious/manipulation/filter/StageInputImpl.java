/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordView;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.spi.StageInput;
import io.github.tombentley.kroxylicious.manipulation.spi.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.StepOutcome;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The framework's {@link StageInput}: a per-step view of one record. A fresh instance is built for every step of
 * a record's pipeline, so the resolved view memoized here is always exactly the record as the pending steps left
 * it — rebuilt on each edit change, never stale by construction.
 */
final class StageInputImpl implements StageInput {

    private final BatchView batch;
    private final RecordView original;
    private final StepOutcome pending;
    private @Nullable ResolvedRecord resolved;

    StageInputImpl(BatchView batch, RecordView original, StepOutcome pending) {
        this.batch = batch;
        this.original = original;
        this.pending = pending;
    }

    @Override
    public BatchView batch() {
        return batch;
    }

    @Override
    public RecordView original() {
        return original;
    }

    @Override
    public StepOutcome pending() {
        return pending;
    }

    @Override
    public ResolvedRecord resolved() {
        StepOutcome outcome = pending;
        if (!(outcome instanceof StepEdit edit)) {
            StepFailure failure = (StepFailure) outcome;
            throw new IllegalStateException(
                    "the pending outcome is a failure from step " + failure.stepIndex() + " ('" + failure.pluginName() + "') and has no resolved form");
        }
        if (edit.edit().isDrop()) {
            throw new IllegalStateException("the pending edit drops the record and has no resolved form");
        }
        ResolvedRecord view = resolved;
        if (view == null) {
            view = edit.edit().resolve(original);
            resolved = view;
        }
        return view;
    }
}
