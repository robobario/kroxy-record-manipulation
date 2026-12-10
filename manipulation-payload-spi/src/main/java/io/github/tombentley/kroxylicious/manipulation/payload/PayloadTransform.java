/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.payload;

import java.util.concurrent.CompletionStage;

/**
 * Applies one payload-scope step to one field of a record: one in, one out. A step may rewrite the payload —
 * masking, redaction, encryption, format conversion — or observe it and change nothing. Steps never see an
 * absent field; the calling machinery skips fields that are not there.
 *
 * <p>Invoked once per field per payload, sequentially with respect to the steps before and after it for the
 * same field — a step never overlaps another step for the same field. Steps for different fields (or records)
 * may run concurrently, so implementations must be thread-safe and must not keep per-field state on the
 * instance.</p>
 *
 * <p>The returned stage may be completed on any thread; do not block the calling thread. If the work is slow
 * or asynchronous, do it on your own executor and complete the stage when it finishes. Returning {@code null}
 * fails the field's processing, as does completing the stage exceptionally; a step that has nothing to do
 * returns a completed stage carrying its argument, reference-identical.</p>
 *
 * <p>Everything a step receives — the payload, its buffers, the trees — is valid only until the enclosing
 * record's processing completes; none of it may be retained, and nothing may be handed to another thread.</p>
 */
@FunctionalInterface
public interface PayloadTransform {

    /**
     * Applies this step to the given field's payload.
     * @param field the field's payload (never null)
     * @param context the seam for reading and re-encoding the payload (never null)
     * @return a stage completing with the new payload (never null)
     */
    CompletionStage<Payload> apply(Payload field, PayloadContext context);
}
