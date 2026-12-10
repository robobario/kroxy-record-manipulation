/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;

import io.micrometer.core.instrument.Counter;

import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.RecordView;
import io.github.tombentley.kroxylicious.manipulation.spi.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.spi.TransformException;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Builds the record-axis transform for one partition: the ordered fold of the configured steps over each record.
 *
 * <p>The pipeline is the concatenation of the steps of every matching manipulation, in configured order —
 * configured manipulation order first, and within each manipulation its configured step order. A step's
 * <em>pipeline index</em> is its 0-based position in that sequence; it is also the position reported on a
 * {@link StepFailure} manufactured at that step. For a single matching manipulation (the common case) the
 * pipeline index is simply the configured step index.</p>
 *
 * <p>Fold semantics:</p>
 * <ul>
 *   <li>every step always executes, even after an earlier failure — a step that does not absorb failures returns
 *       an incoming {@link StepFailure} unchanged;</li>
 *   <li>a step throwing, completing exceptionally, or completing with {@code null} fails the record with a
 *       {@link StepFailure} attributed to that step (pipeline index + plugin name);</li>
 *   <li>edits fold last-writer-wins via {@link RecordEdit#andThen(RecordEdit)}; a step returning
 *       {@link StepEdit} after an earlier failure absorbs it;</li>
 *   <li>the first (earliest-origin) failure stands; later failures do not displace it;</li>
 *   <li>a step emitting {@link RecordEdit#drop()} in an {@code INTO_CLUSTER} pipeline is rejected at the fold
 *       boundary and fails the record;</li>
 *   <li>a failure that survives every step fails the partition; nothing partial is emitted;</li>
 *   <li>the whole fold runs inside one engine transform, so it occupies one engine window slot per record, and
 *       the fold itself executes strictly sequentially per record.</li>
 * </ul>
 */
final class RecordFold {

    private RecordFold() {
        // utility class
    }

    /**
     * Creates the engine record transform for a pipeline.
     * @param steps the pipeline steps, in application order (never null)
     * @param direction the direction of the flow the pipeline runs in; controls the drop rule (never null)
     * @param executor the assembly executor; completions of plugin stages are marshalled onto it (never null)
     * @param recordsMeter incremented once per record, before the pipeline runs (never null)
     * @return the engine transform (never null)
     */
    static io.github.tombentley.kroxylicious.manipulation.records.RecordTransform create(List<ConfiguredStep> steps,
                                                                                         Direction direction,
                                                                                         Executor executor,
                                                                                         Counter recordsMeter) {
        List<ConfiguredStep> pipeline = List.copyOf(steps);
        Objects.requireNonNull(direction, "direction must not be null");
        Objects.requireNonNull(executor, "executor must not be null");
        Objects.requireNonNull(recordsMeter, "recordsMeter must not be null");

        return (batch, record) -> {
            recordsMeter.increment();
            if (pipeline.isEmpty()) {
                return CompletableFuture.completedFuture(RecordEdit.keep());
            }
            return new Fold(pipeline, direction, executor, batch, record).run();
        };
    }

    private static final class Fold {

        private final List<ConfiguredStep> steps;
        private final Direction direction;
        private final Executor executor;
        private final BatchView batch;
        private final RecordView record;
        private final CompletableFuture<RecordEdit> result = new CompletableFuture<>();

        private RecordEdit editAcc = RecordEdit.keep();
        private @Nullable StepFailure failure = null;

        private Fold(List<ConfiguredStep> steps, Direction direction, Executor executor, BatchView batch, RecordView record) {
            this.steps = steps;
            this.direction = direction;
            this.executor = executor;
            this.batch = batch;
            this.record = record;
        }

        private CompletionStage<RecordEdit> run() {
            runStep(0);
            return result;
        }

        private StepOutcome pending() {
            return failure != null ? failure : new StepEdit(editAcc);
        }

        private void runStep(int index) {
            if (index >= steps.size()) {
                finish();
                return;
            }
            ConfiguredStep step = steps.get(index);
            StageInputImpl input = new StageInputImpl(batch, record, pending());
            StepOutcome immediate = null;
            CompletionStage<StepOutcome> stage;
            try {
                stage = step.transform().transform(input);
            }
            catch (Throwable t) {
                immediate = failureFor(t, index, step);
                stage = null;
            }
            if (immediate != null) {
                afterOutcome(immediate, index);
                return;
            }
            if (stage == null) {
                afterOutcome(failureFor(new IllegalStateException("step returned a null stage"), index, step), index);
                return;
            }
            int pipelineIndex = index;
            marshal(stage).whenComplete((outcome, error) -> {
                StepOutcome resolved;
                if (error != null) {
                    resolved = failureFor(error, pipelineIndex, step);
                }
                else if (outcome == null) {
                    resolved = failureFor(new IllegalStateException("step completed with a null outcome"), pipelineIndex, step);
                }
                else {
                    resolved = outcome;
                }
                afterOutcome(resolved, pipelineIndex);
            });
        }

        private void afterOutcome(StepOutcome outcome, int index) {
            // the drop rule: dropping is a fetch-side operation; a produce-side drop is rejected here, at the
            // fold boundary, and fails the record
            if (outcome instanceof StepEdit edit && edit.edit().isDrop() && direction == Direction.INTO_CLUSTER) {
                ConfiguredStep step = steps.get(index);
                outcome = new StepFailure(TransformException.permanent(
                        "step '" + step.plugin() + "' attempted to drop a record in an INTO_CLUSTER manipulation; dropping is only supported for OUT_OF_CLUSTER"),
                        index, step.plugin());
            }
            switch (outcome) {
                case StepEdit edit -> {
                    editAcc = editAcc.andThen(edit.edit());
                    failure = null; // a step returning an edit absorbs an earlier failure
                }
                case StepFailure f -> {
                    if (failure == null) {
                        failure = f; // the earliest-origin failure stands
                    }
                }
            }
            runStep(index + 1);
        }

        private void finish() {
            StepFailure surviving = failure;
            if (surviving != null) {
                result.completeExceptionally(new FoldFailureException(surviving));
            }
            else {
                result.complete(editAcc);
            }
        }

        private StepFailure failureFor(Throwable error, int index, ConfiguredStep step) {
            Throwable cause = unwrap(error);
            TransformException exception = cause instanceof TransformException transformException
                    ? transformException
                    : TransformException.permanent("step '" + step.plugin() + "' failed: " + cause, cause);
            return new StepFailure(exception, index, step.plugin());
        }

        private CompletionStage<StepOutcome> marshal(CompletionStage<StepOutcome> stage) {
            try {
                if (stage.toCompletableFuture().isDone()) {
                    // already complete: stay on the calling (assembly) thread
                    return stage;
                }
            }
            catch (UnsupportedOperationException notBackedByCompletableFuture) {
                // marshal conservatively through the executor below
            }
            return stage.whenCompleteAsync((outcome, error) -> {
                // no-op: hop only, so the callback that consumes the outcome runs on the assembly executor
            }, executor);
        }

        private static Throwable unwrap(Throwable error) {
            Throwable t = error;
            while ((t instanceof CompletionException || t instanceof ExecutionException) && t.getCause() != null) {
                t = t.getCause();
            }
            return t;
        }
    }
}
