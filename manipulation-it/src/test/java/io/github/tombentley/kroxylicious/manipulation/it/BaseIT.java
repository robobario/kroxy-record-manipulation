/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;

import io.kroxylicious.proxy.config.NamedFilterDefinition;
import io.kroxylicious.testing.integration.config.NamedFilterDefinitionBuilder;
import io.kroxylicious.testing.integration.tester.KroxyliciousTester;

import io.github.tombentley.kroxylicious.manipulation.filter.RecordManipulation;

import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG;

/**
 * Shared scaffolding for the integration tests. The tests run against a real (in-VM, KRaft) Kafka cluster with the
 * filter and its plugins on the classpath, behind a real in-process Kroxylicious proxy; the proxy configuration is
 * built the same way the deployed proxy builds it, so a green test means the whole path works end to end.
 *
 * <p>Clients produced by the tester flow through the proxy by default, so a produce followed by a consume exercises
 * both halves of the pipeline.</p>
 */
abstract class BaseIT {

    /** The name every test manipulation is given in the proxy configuration. */
    static final String MANIPULATION_NAME = "manipulation";

    /**
     * A filter definition for the manipulation filter with the given configuration map. The map is bound the same
     * way the proxy binds its YAML configuration (a Jackson {@code convertValue} with the proxy's ObjectMapper).
     * @param config the filter configuration
     * @return the filter definition
     */
    static NamedFilterDefinition manipulationFilter(Map<String, Object> config) {
        return new NamedFilterDefinitionBuilder(MANIPULATION_NAME, RecordManipulation.class.getName())
                .withConfig(config)
                .build();
    }

    /**
     * A {@code when} clause matching produce-side (into the cluster) records on the given topic.
     * @param topic the topic name
     * @return the when clause
     */
    static Map<String, Object> intoCluster(String topic) {
        return Map.of("direction", "INTO_CLUSTER", "inTopic", Map.of("withName", topic));
    }

    /**
     * A {@code when} clause matching fetch-side (out of the cluster) records on the given topic.
     * @param topic the topic name
     * @return the when clause
     */
    static Map<String, Object> outOfCluster(String topic) {
        return Map.of("direction", "OUT_OF_CLUSTER", "inTopic", Map.of("withName", topic));
    }

    /**
     * Consumes all records from the topic through the proxy, returning after one poll. Suitable for the
     * produce-then-consume round trips, where everything has already been written before the consume starts.
     * @param tester the tester running the proxy
     * @param topic the topic to consume
     * @return the records seen in the first poll
     */
    static ConsumerRecords<String, String> consumeAll(KroxyliciousTester tester, String topic) {
        try (var consumer = tester.consumer(consumerConfig())) {
            consumer.subscribe(Set.of(topic));
            return consumer.poll(Duration.ofSeconds(10));
        }
    }

    /**
     * Consumes from the topic through the proxy with a short poll, for assertions that nothing arrives. Shorter
     * than {@link #consumeAll} because an empty topic yields its records only when the poll times out; records,
     * when present, are returned as soon as they are fetched either way.
     * @param tester the tester running the proxy
     * @param topic the topic to consume
     * @return the records seen in the first short poll (empty when nothing is there)
     */
    static ConsumerRecords<String, String> consumeExpectingEmpty(KroxyliciousTester tester, String topic) {
        try (var consumer = tester.consumer(consumerConfig())) {
            consumer.subscribe(Set.of(topic));
            return consumer.poll(Duration.ofSeconds(3));
        }
    }

    /**
     * Consumes up to {@code expected} records from the topic through the proxy, polling until that many have been
     * seen or a bounded deadline passes. Bounded: never waits indefinitely.
     * @param tester the tester running the proxy
     * @param topic the topic to consume
     * @param expected the number of records to wait for
     * @return the records seen, in fetch order (per-partition order is preserved)
     */
    static List<ConsumerRecord<String, String>> consumeN(KroxyliciousTester tester, String topic, int expected) {
        try (var consumer = tester.consumer(consumerConfig())) {
            consumer.subscribe(Set.of(topic));
            List<ConsumerRecord<String, String>> out = new ArrayList<>();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (out.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(250)).forEach(out::add);
            }
            return out;
        }
    }

    private static Map<String, Object> consumerConfig() {
        return Map.of(GROUP_ID_CONFIG, UUID.randomUUID().toString(), AUTO_OFFSET_RESET_CONFIG, "earliest");
    }
}
