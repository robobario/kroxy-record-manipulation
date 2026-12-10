/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ErrorPolicyTest {

    @Test
    void parsesLowercaseWireSpellings() {
        assertThat(ErrorPolicy.Policy.fromWire("fail")).isEqualTo(ErrorPolicy.Policy.FAIL);
        assertThat(ErrorPolicy.Policy.fromWire("drop")).isEqualTo(ErrorPolicy.Policy.DROP);
        assertThat(ErrorPolicy.Policy.fromWire("respond")).isEqualTo(ErrorPolicy.Policy.RESPOND);
        assertThat(ErrorPolicy.Policy.fromWire("passthrough")).isEqualTo(ErrorPolicy.Policy.PASSTHROUGH);
    }

    @Test
    void parsesCaseInsensitively() {
        assertThat(ErrorPolicy.Policy.fromWire("FAIL")).isEqualTo(ErrorPolicy.Policy.FAIL);
        assertThat(ErrorPolicy.Policy.fromWire("Respond")).isEqualTo(ErrorPolicy.Policy.RESPOND);
        assertThat(ErrorPolicy.Policy.fromWire("Passthrough")).isEqualTo(ErrorPolicy.Policy.PASSTHROUGH);
    }

    @Test
    void rejectsUnknownPolicies() {
        assertThatThrownBy(() -> ErrorPolicy.Policy.fromWire("explode"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown onError policy 'explode'");
        assertThatThrownBy(() -> ErrorPolicy.Policy.fromWire(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown onError policy");
    }

    @Test
    void serializesToLowercaseWireSpelling() {
        assertThat(ErrorPolicy.Policy.FAIL.wire()).isEqualTo("fail");
        assertThat(ErrorPolicy.Policy.DROP.wire()).isEqualTo("drop");
        assertThat(ErrorPolicy.Policy.RESPOND.wire()).isEqualTo("respond");
        assertThat(ErrorPolicy.Policy.PASSTHROUGH.wire()).isEqualTo("passthrough");
    }

    @Test
    void failIsTheDefault() {
        assertThat(ErrorPolicy.fail().policy()).isEqualTo(ErrorPolicy.Policy.FAIL);
    }
}
