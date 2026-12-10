/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.config.ConfigParser;
import io.kroxylicious.proxy.config.Configuration;
import io.kroxylicious.proxy.config.NamedFilterDefinition;

import io.github.tombentley.kroxylicious.manipulation.filter.config.CompressionTarget;
import io.github.tombentley.kroxylicious.manipulation.filter.config.RecordManipulationConfig;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Parses a complete proxy configuration YAML through the proxy's own parser — the same path the deployed
 * proxy uses — and asserts this filter is discovered from its jar's service registration and that its
 * configuration block binds to {@link RecordManipulationConfig}.
 */
class PluginDiscoveryTest {

    @Test
    void parsesWholeProxyConfigAndDiscoversTheFilterType() {
        String yaml = """
                filterDefinitions:
                  - name: manipulate
                    type: io.github.tombentley.kroxylicious.manipulation.filter.RecordManipulation
                    config:
                      windowSize: 25
                      onError: { policy: respond }
                      manipulations:
                        - when: { direction: INTO_CLUSTER, inTopic: { withName: orders } }
                          then: { compressionType: zstd, shiftTimestampBy: 5m, steps: [] }
                defaultFilters: [ manipulate ]
                virtualClusters:
                  - name: default
                    targetCluster:
                      bootstrapServers: localhost:9092
                    gateways:
                      - name: mygateway
                        portIdentifiesNode:
                          bootstrapAddress: localhost:9192
                """;

        Configuration configuration = new ConfigParser().parseConfiguration(yaml);

        assertThat(configuration.filterDefinitions()).hasSize(1);
        NamedFilterDefinition definition = configuration.filterDefinitions().get(0);
        assertThat(definition.name()).isEqualTo("manipulate");
        assertThat(definition.type()).isEqualTo("io.github.tombentley.kroxylicious.manipulation.filter.RecordManipulation");
        assertThat(definition.config()).isInstanceOf(RecordManipulationConfig.class);
        var config = (RecordManipulationConfig) definition.config();
        assertThat(config.windowSize()).isEqualTo(25);
        assertThat(config.onError().policy().name()).isEqualTo("RESPOND");
        assertThat(config.manipulations()).hasSize(1);
        assertThat(config.manipulations().get(0).then().compressionType()).isEqualTo(CompressionTarget.ZSTD);
        assertThat(config.manipulations().get(0).then().shiftTimestampBy()).isEqualTo(java.time.Duration.ofMinutes(5));
    }

    @Test
    void theSimpleClassNameAlsoResolves() {
        // plugin names resolve from both the simple and the fully-qualified class name
        String yaml = """
                filterDefinitions:
                  - name: manipulate
                    type: RecordManipulation
                    config:
                      manipulations: []
                defaultFilters: [ manipulate ]
                virtualClusters:
                  - name: default
                    targetCluster:
                      bootstrapServers: localhost:9092
                    gateways:
                      - name: mygateway
                        portIdentifiesNode:
                          bootstrapAddress: localhost:9192
                """;

        Configuration configuration = new ConfigParser().parseConfiguration(yaml);

        assertThat(configuration.filterDefinitions().get(0).config()).isInstanceOf(RecordManipulationConfig.class);
    }
}
