/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.testplugins;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.payload.PayloadTransformService;

/**
 * A payload-scope step that uppercases ASCII letters and leaves every other byte unchanged. Used to prove that
 * the bridge applies a nested payload-scope plugin to the targeted record member. Takes no configuration.
 */
@Plugin(configType = UpperCasePayload.Config.class)
public final class UpperCasePayload implements PayloadTransformService<UpperCasePayload.Config> {

    /**
     * Configuration for the plugin; it takes none.
     */
    public record Config() {}

    /**
     * Creates the plugin.
     */
    public UpperCasePayload() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        return UpperCasePayload::upperCase;
    }

    private static java.util.concurrent.CompletionStage<Payload> upperCase(Payload member, PayloadContext context) {
        ByteBuffer bytes = member.bytes();
        byte[] out = new byte[bytes.remaining()];
        for (int i = 0; i < out.length; i++) {
            byte b = (byte) bytes.get();
            out[i] = b >= 'a' && b <= 'z' ? (byte) (b - 'a' + 'A') : b;
        }
        return CompletableFuture.completedFuture(Payload.ofBytes(ByteBuffer.wrap(out)));
    }
}
