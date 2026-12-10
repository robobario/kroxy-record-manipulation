/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import java.util.Locale;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

import io.kroxylicious.kafka.common.record.internal.CompressionType;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The codec the filter should use when re-encoding a matched batch. This is the configuration-facing
 * spelling; it is deliberately decoupled from the engine's internal {@code CompressionType}, which it
 * mirrors for the codecs Kafka knows, and which gains a {@link #PRESERVE} this config layer needs.
 *
 * <p>The wire spellings are lowercase, as Kafka spells {@code compression.type} ({@code gzip}, {@code snappy},
 * {@code lz4}, {@code zstd}, {@code none}). Parsing is case-insensitive; the canonical spelling is lowercase.
 * There is no {@code uncompressed} alias and no other convenience spellings — one spelling per value.</p>
 *
 * <ul>
 *   <li>{@link #PRESERVE} — keep whatever codec the batch already used (the default when the key is absent);</li>
 *   <li>{@link #NONE} — force the batch to be re-encoded uncompressed;</li>
 *   <li>{@link #GZIP}, {@link #SNAPPY}, {@link #LZ4}, {@link #ZSTD} — force the batch to be re-encoded with that codec.</li>
 * </ul>
 *
 * <p>This knob selects the codec only; it does not select a level. Recompression always happens at the codec
 * default, matching Kafka's own behaviour. Per-codec compression levels (KIP-390: {@code compression.gzip.level},
 * {@code compression.lz4.level}, {@code compression.zstd.level}, producer/topic/broker-wide) are not configurable
 * yet. The schema is designed to grow a {@code compressionLevel} key alongside {@code compressionType}: when that
 * lands, the value will be validated at startup against the configured codec's range (gzip 1–9 or -1 for default,
 * lz4 1–17, zstd -131072–22) and rejected for {@code snappy}, {@code none} and {@code preserve}, which take no
 * level. Until then, setting {@code compressionLevel} fails binding like any unknown key.</p>
 *
 * <p>Note that an incoming batch's compression level is not recoverable from the wire format: zstd and lz4 frames
 * carry no level at all, and a gzip XFL byte is (a) only able to distinguish "fastest"/"maximum"/unspecified,
 * and (b) always zero from Java's own gzip writer. So even a same-codec recompress cannot reuse the producer's
 * level; it happens at the codec default.</p>
 */
public enum CompressionTarget {

    /**
     * Keep whatever codec the batch already used (the default when the key is absent).
     */
    PRESERVE,

    /**
     * Force the batch to be re-encoded uncompressed.
     */
    NONE,

    /**
     * Re-encode the batch with gzip.
     */
    GZIP,

    /**
     * Re-encode the batch with snappy (no level concept).
     */
    SNAPPY,

    /**
     * Re-encode the batch with lz4.
     */
    LZ4,

    /**
     * Re-encode the batch with zstd.
     */
    ZSTD;

    private final String wire = name().toLowerCase(Locale.ROOT);

    /**
     * {@return the lowercase configuration spelling of this target}
     */
    @JsonValue
    public String wire() {
        return wire;
    }

    /**
     * Parses a target from its configuration spelling, case-insensitively.
     * @param wire the configured value (never null)
     * @return the target
     * @throws IllegalArgumentException if the value names no known target
     */
    @JsonCreator
    public static CompressionTarget fromWire(String wire) {
        if (wire != null) {
            for (CompressionTarget target : values()) {
                if (target.wire.equalsIgnoreCase(wire)) {
                    return target;
                }
            }
        }
        throw new IllegalArgumentException(
                "Unknown compressionType '" + wire + "'; expected one of preserve, none, gzip, snappy, lz4, zstd");
    }

    /**
     * Resolves this target to the engine codec. Exposed because the filter's compilation step needs it.
     * @return the codec to recompress with, or {@code null} for {@link #PRESERVE} (keep the batch's existing codec)
     */
    @Nullable
    public CompressionType toCompressionType() {
        return switch (this) {
            case PRESERVE -> null;
            case NONE -> CompressionType.NONE;
            case GZIP -> CompressionType.GZIP;
            case SNAPPY -> CompressionType.SNAPPY;
            case LZ4 -> CompressionType.LZ4;
            case ZSTD -> CompressionType.ZSTD;
        };
    }
}
