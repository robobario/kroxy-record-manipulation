/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.records;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;

import io.github.tombentley.kroxylicious.manipulation.records.HeaderEdits.WhenAbsent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HeaderEditsTest {

    @Test
    void keepReturnsTheOriginalArrayUnchanged() {
        Header[] original = headers(header("a", "1"), header("b", "2"));

        Header[] result = HeaderEdits.keep().apply(original);

        assertThat(result).isSameAs(original);
        assertThat(HeaderEdits.keep().isKeep()).isTrue();
    }

    @Test
    void freshBuilderProducesKeep() {
        assertThat(HeaderEdits.builder().build().isKeep()).isTrue();
    }

    @Test
    void removeAllRemovesDuplicatesAndPreservesOrder() {
        Header[] original = headers(header("a", "1"), header("b", "2"), header("a", "3"), header("c", "4"), header("a", "5"));

        Header[] result = HeaderEdits.builder().removeAll("a").build().apply(original);

        assertThat(keys(result)).containsExactly("b", "c");
    }

    @Test
    void removeFirstRemovesOnlyTheFirstOccurrence() {
        Header[] original = headers(header("a", "1"), header("b", "2"), header("a", "3"));

        Header[] result = HeaderEdits.builder().removeFirst("a").build().apply(original);

        assertThat(keys(result)).containsExactly("b", "a");
        assertThat(values(result)).containsExactly("2", "3");
    }

    @Test
    void removeLastRemovesOnlyTheLastOccurrence() {
        Header[] original = headers(header("a", "1"), header("b", "2"), header("a", "3"));

        Header[] result = HeaderEdits.builder().removeLast("a").build().apply(original);

        assertThat(keys(result)).containsExactly("a", "b");
        assertThat(values(result)).containsExactly("1", "2");
    }

    @Test
    void removeOfMissingKeyIsANoOp() {
        Header[] original = headers(header("a", "1"));

        assertThat(keys(HeaderEdits.builder().removeFirst("missing").build().apply(original))).containsExactly("a");
        assertThat(keys(HeaderEdits.builder().removeLast("missing").build().apply(original))).containsExactly("a");
        assertThat(keys(HeaderEdits.builder().removeAll("missing").build().apply(original))).containsExactly("a");
    }

    @Test
    void addFirstPrependsAndAddLastAppends() {
        Header[] original = headers(header("b", "2"));

        Header[] result = HeaderEdits.builder()
                .addFirst("a", bytes("1"))
                .addLast("c", bytes("3"))
                .build()
                .apply(original);

        assertThat(keys(result)).containsExactly("a", "b", "c");
    }

    @Test
    void addedHeaderMayHaveNullValue() {
        Header[] result = HeaderEdits.builder().addLast("a", null).build().apply(headers());

        assertThat(result).hasSize(1);
        assertThat(result[0].key()).isEqualTo("a");
        assertThat(result[0].value()).isNull();
    }

    @Test
    void replaceFirstReplacesOnlyTheFirstOccurrence() {
        Header[] original = headers(header("a", "1"), header("a", "2"));

        Header[] result = HeaderEdits.builder().replaceFirst("a", bytes("X"), WhenAbsent.NOOP).build().apply(original);

        assertThat(values(result)).containsExactly("X", "2");
    }

    @Test
    void replaceLastReplacesOnlyTheLastOccurrence() {
        Header[] original = headers(header("a", "1"), header("a", "2"));

        Header[] result = HeaderEdits.builder().replaceLast("a", bytes("X"), WhenAbsent.NOOP).build().apply(original);

        assertThat(values(result)).containsExactly("1", "X");
    }

    @Test
    void replaceFirstWithNoAbsentWhenKeyMissingLeavesHeadersUnchanged() {
        Header[] original = headers(header("b", "2"));

        Header[] result = HeaderEdits.builder().replaceFirst("a", bytes("1"), WhenAbsent.NOOP).build().apply(original);

        assertThat(result).containsExactly(original);
    }

    @Test
    void replaceFirstWithAddFirstWhenAbsentPrepends() {
        Header[] original = headers(header("b", "2"));

        Header[] result = HeaderEdits.builder().replaceFirst("a", bytes("1"), WhenAbsent.ADD_FIRST).build().apply(original);

        assertThat(keys(result)).containsExactly("a", "b");
        assertThat(values(result)).containsExactly("1", "2");
    }

    @Test
    void replaceFirstWithAddLastWhenAbsentAppends() {
        Header[] original = headers(header("b", "2"));

        Header[] result = HeaderEdits.builder().replaceFirst("a", bytes("1"), WhenAbsent.ADD_LAST).build().apply(original);

        assertThat(keys(result)).containsExactly("b", "a");
    }

    @Test
    void replaceLastWithAddFirstWhenAbsentPrepends() {
        Header[] original = headers(header("b", "2"));

        Header[] result = HeaderEdits.builder().replaceLast("a", bytes("1"), WhenAbsent.ADD_FIRST).build().apply(original);

        assertThat(keys(result)).containsExactly("a", "b");
    }

    @Test
    void replaceLastWithAddLastWhenAbsentAppends() {
        Header[] original = headers(header("b", "2"));

        Header[] result = HeaderEdits.builder().replaceLast("a", bytes("1"), WhenAbsent.ADD_LAST).build().apply(original);

        assertThat(keys(result)).containsExactly("b", "a");
    }

    @Test
    void whenAbsentIsIgnoredWhenKeyPresent() {
        Header[] original = headers(header("a", "1"));

        for (WhenAbsent whenAbsent : WhenAbsent.values()) {
            Header[] result = HeaderEdits.builder().replaceFirst("a", bytes("X"), whenAbsent).build().apply(original);
            assertThat(result).hasSize(1);
            assertThat(result[0].value()).isEqualTo(bytes("X"));
        }
    }

    @Test
    void operationsApplyInCallOrder() {
        Header[] original = headers(header("a", "1"), header("b", "2"), header("a", "3"));

        Header[] result = HeaderEdits.builder()
                .removeAll("a")
                .addLast("c", bytes("9"))
                .replaceFirst("b", bytes("B"), WhenAbsent.NOOP)
                .build()
                .apply(original);

        assertThat(keys(result)).containsExactly("b", "c");
        assertThat(values(result)).containsExactly("B", "9");
    }

    @Test
    void patchDoesNotMutateTheOriginalArray() {
        Header[] original = headers(header("a", "1"), header("b", "2"));
        Header[] snapshot = original.clone();

        HeaderEdits.builder().removeAll("a").addLast("c", bytes("9")).build().apply(original);

        assertThat(original).containsExactly(snapshot);
    }

    @Test
    void replaceWithReplacesHeadersWholesale() {
        Header[] original = headers(header("a", "1"), header("b", "2"));

        Header[] result = HeaderEdits.replaceWith(List.of(header("x", "9"), header("y", "8"))).apply(original);

        assertThat(keys(result)).containsExactly("x", "y");
        assertThat(HeaderEdits.replaceWith(List.of(header("x", "9"))).isKeep()).isFalse();
    }

    @Test
    void clearRemovesEverything() {
        Header[] original = headers(header("a", "1"), header("b", "2"));

        assertThat(HeaderEdits.clear().apply(original)).isEmpty();
    }

    @Test
    void nullHeaderKeyIsRejected() {
        assertThatThrownBy(() -> HeaderEdits.builder().removeAll(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> HeaderEdits.builder().addLast(null, bytes("1")))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void nullWhenAbsentIsRejected() {
        assertThatThrownBy(() -> HeaderEdits.builder().replaceFirst("a", bytes("1"), null))
                .isInstanceOf(NullPointerException.class);
    }

    // --- helpers ---

    private static Header header(String key, String value) {
        return new RecordHeader(key, bytes(value));
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static Header[] headers(Header... headers) {
        return headers;
    }

    private static List<String> keys(Header[] headers) {
        return Stream.of(headers).map(Header::key).toList();
    }

    private static List<String> values(Header[] headers) {
        return Stream.of(headers).map(h -> h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8)).toList();
    }
}
