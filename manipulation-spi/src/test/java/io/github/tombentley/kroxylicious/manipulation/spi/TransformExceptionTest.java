/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi;

import java.lang.reflect.Modifier;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link TransformException}: the two categories, the factories, and the unchecked nature of the
 * exception.
 */
class TransformExceptionTest {

    @Test
    void permanentFailuresAreCategorisedPermanent() {
        assertThat(TransformException.permanent("boom").category()).isEqualTo(TransformException.Category.PERMANENT);
    }

    @Test
    void dependencyFailuresAreCategorisedDependency() {
        assertThat(TransformException.dependency("boom").category()).isEqualTo(TransformException.Category.DEPENDENCY);
    }

    @Test
    void permanentWithCausePreservesMessageAndCause() {
        RuntimeException cause = new RuntimeException("root");
        TransformException e = TransformException.permanent("boom", cause);
        assertThat(e.getMessage()).isEqualTo("boom");
        assertThat(e.getCause()).isSameAs(cause);
        assertThat(e.category()).isEqualTo(TransformException.Category.PERMANENT);
    }

    @Test
    void dependencyWithCausePreservesMessageAndCause() {
        RuntimeException cause = new RuntimeException("root");
        TransformException e = TransformException.dependency("boom", cause);
        assertThat(e.getMessage()).isEqualTo("boom");
        assertThat(e.getCause()).isSameAs(cause);
        assertThat(e.category()).isEqualTo(TransformException.Category.DEPENDENCY);
    }

    @Test
    void factoriesRejectNullMessages() {
        assertThatThrownBy(() -> TransformException.permanent(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> TransformException.permanent(null, new RuntimeException()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> TransformException.dependency(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> TransformException.dependency(null, new RuntimeException()))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void factoriesRejectNullCauses() {
        assertThatThrownBy(() -> TransformException.permanent("boom", null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> TransformException.dependency("boom", null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void transformExceptionIsUncheckedAndNotExtensible() {
        // Steps are allowed to throw anything; the framework converts. Making this final keeps the set of
        // categories closed, so a flow can switch on category() without a default arm.
        assertThat(RuntimeException.class.isAssignableFrom(TransformException.class)).isTrue();
        assertThat(Modifier.isFinal(TransformException.class.getModifiers())).isTrue();
    }
}
