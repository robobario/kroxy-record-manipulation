/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.function.Predicate;
import java.util.stream.StreamSupport;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import io.kroxylicious.kafka.common.Uuid;
import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.message.FetchResponseData;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.kafka.common.message.ShareFetchResponseData;
import io.kroxylicious.kafka.common.protocol.Errors;
import io.kroxylicious.kafka.common.record.TimestampType;
import io.kroxylicious.kafka.common.record.internal.BaseRecords;
import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.MutableRecordBatch;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.Records;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.proxy.filter.metadata.TopicNameMappingException;
import io.kroxylicious.testing.filter.assertj.MockFilterContextAssert;
import io.kroxylicious.testing.filter.context.MockFilterContext;
import io.kroxylicious.testing.filter.record.RecordTestUtils;

import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.filter.config.StepConfig;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Behavioural tests for the filter: direction/topic/subject selection, passthrough semantics, the batch axis,
 * null-records partitions, and topic-id name-resolution failures.
 *
 * <p>Note: the same-thread executor runs the transform pipeline inline, and matched records are rewritten in
 * place, so every "expected original" value in these tests is captured <em>before</em> the filter is invoked.</p>
 */
class RecordManipulationFilterTest {

    private static final Header[] NO_HEADERS = new Header[0];
    private static final Executor INLINE = Runnable::run;
    private static final Direction INTO_CLUSTER = Direction.INTO_CLUSTER;
    private static final Direction OUT_OF_CLUSTER = Direction.OUT_OF_CLUSTER;
    private static final String TOPIC = "orders";
    private static final Uuid TOPIC_ID = new Uuid(7L, 7L);
    private static final Uuid OTHER_TOPIC_ID = new Uuid(9L, 9L);

    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void addMeterRegistry() {
        meterRegistry = new SimpleMeterRegistry();
        Metrics.globalRegistry.add(meterRegistry);
    }

    @AfterEach
    void removeMeterRegistry() {
        if (meterRegistry != null) {
            Metrics.globalRegistry.remove(meterRegistry);
        }
    }

    // --- Produce (direction INTO_CLUSTER) -----------------------------------------------------

    @Test
    void forwardsProduceRequestUnchangedWhenNoManipulationMatchesTopic() {
        var filter = filter(INTO_CLUSTER, TOPIC::equals, null);
        var request = produceRequest("some-other-topic", "a", "b");
        byte[] before = produceRecordsBytes(request);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class,
                        forwarded -> assertThat(produceRecordsBytes(forwarded)).isEqualTo(before)));
    }

    @Test
    void forwardsProduceRequestUnchangedWhenManipulationDirectionIsOut() {
        var filter = filter(OUT_OF_CLUSTER, TOPIC::equals, null);
        var request = produceRequest(TOPIC, "a", "b");
        byte[] before = produceRecordsBytes(request);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class,
                        forwarded -> assertThat(produceRecordsBytes(forwarded)).isEqualTo(before)));
    }

    @Test
    void matchingAllKeepManipulationProducesByteEqualRecords() {
        var filter = filter(INTO_CLUSTER, TOPIC::equals, List.of());
        var request = produceRequest(TOPIC, "a", "b");
        byte[] before = produceRecordsBytes(request);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class,
                        forwarded -> assertThat(produceRecordsBytes(forwarded)).isEqualTo(before)));
    }

    @Test
    void appliesBatchTimestampShiftToProduceRequest() {
        var filter = filter(INTO_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var request = produceRequest(TOPIC, "a", "b");
        long original = timestampOf(request);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class,
                        forwarded -> assertThat(recordTimestamps(forwarded.topicData().valuesList().get(0).partitionData().get(0).records()))
                                .containsExactly(original + Duration.ofMinutes(5).toMillis(), original + Duration.ofMinutes(5).toMillis())));
    }

    @Test
    void produceRecompressionRoundTripsThroughTheProxy() {
        var filter = filter(INTO_CLUSTER, TOPIC::equals, null, null, CompressionType.ZSTD);
        var request = produceRequest(TOPIC, "a", "b");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class, forwarded -> {
                    BaseRecords out = forwarded.topicData().valuesList().get(0).partitionData().get(0).records();
                    var batches = new ArrayList<MutableRecordBatch>();
                    ((MemoryRecords) out).batches().forEach(batches::add);
                    assertThat(batches).allSatisfy(batch -> assertThat(batch.compressionType()).isEqualTo(CompressionType.ZSTD));
                    assertThat(recordValues(out)).containsExactly("a", "b");
                }));
    }

    @Test
    void batchEditsComposeLastWriterWinsAcrossManipulations() {
        var first = new CompiledManipulation(Direction.INTO_CLUSTER, s -> true, TOPIC::equals, null,
                Duration.ofMinutes(5), new ErrorPolicy(ErrorPolicy.Policy.FAIL), List.of());
        var second = new CompiledManipulation(Direction.INTO_CLUSTER, s -> true, TOPIC::equals, null,
                Duration.ofMinutes(7), new ErrorPolicy(ErrorPolicy.Policy.FAIL), List.of());
        var filter = new RecordManipulationFilter(new Init(List.of(first, second), java.util.Map.of(), 50), INLINE);
        var request = produceRequest(TOPIC, "a");
        long original = timestampOf(request);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class,
                        forwarded -> assertThat(recordTimestamps(forwarded.topicData().valuesList().get(0).partitionData().get(0).records()))
                                .containsExactly(original + Duration.ofMinutes(7).toMillis())));
    }

    @Test
    void controlBatchIsCopiedThroughVerbatimWhileDataBatchIsTransformed() {
        MutableRecordBatch controlBatch = RecordTestUtils.abortTransactionControlBatch(0);
        byte[] originalControlBytes = batchBytes(controlBatch);
        MemoryRecords control = RecordTestUtils.memoryRecords(controlBatch);
        MemoryRecords data = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k".getBytes(UTF_8), "v".getBytes(UTF_8)));
        MemoryRecords input = concat(control, data);
        var filter = filter(INTO_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        List<Long> inputTimestamps = recordTimestamps(input);
        long shiftedData = inputTimestamps.get(1) + Duration.ofMinutes(5).toMillis();
        var request = produceRequestWithRecords(TOPIC, input);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class, forwarded -> {
                    BaseRecords out = forwarded.topicData().valuesList().get(0).partitionData().get(0).records();
                    var batches = new ArrayList<MutableRecordBatch>();
                    ((MemoryRecords) out).batches().forEach(batches::add);
                    assertThat(batches).hasSize(2);
                    assertThat(batches.get(0).isControlBatch()).isTrue();
                    assertThat(batchBytes(batches.get(0))).isEqualTo(originalControlBytes);
                    assertThat(batches.get(1).isControlBatch()).isFalse();
                    // the control marker record keeps its wire timestamp verbatim; only the data record is shifted
                    assertThat(recordTimestamps(out)).containsExactly(inputTimestamps.get(0), shiftedData);
                }));
    }

    @Test
    void legacyBatchWithBatchEditFailsClosedAndCountsTheError() {
        // Given a magic v1 (legacy) batch, which the encoder cannot edit
        MemoryRecords legacy = MemoryRecords.withRecords((byte) 1, 0L, Compression.NONE, TimestampType.CREATE_TIME,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)));
        var filter = filter(INTO_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var request = produceRequestWithRecords(TOPIC, legacy);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        // the filter must fail the whole message rather than forward a partition whose edit was silently dropped
        assertThat(stage).failsWithin(Duration.ZERO);
        var errors = Metrics.globalRegistry.find(ManipulationMetrics.ERRORS)
                .tag(ManipulationMetrics.VIRTUAL_CLUSTER_LABEL, MockFilterContext.DEFAULT_VIRTUAL_CLUSTER_NAME)
                .tag(ManipulationMetrics.DIRECTION_LABEL, "INTO_CLUSTER")
                .tag(ManipulationMetrics.POLICY_LABEL, "fail")
                .tag(ManipulationMetrics.CATEGORY_LABEL, "permanent")
                .counter();
        assertThat(errors).isNotNull();
        assertThat(errors.count()).isEqualTo(1.0);
    }

    @Test
    void produceWithNullRecordsPartitionPassesThrough() {
        var filter = filter(INTO_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var request = produceRequestWithNullRecords(TOPIC);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class,
                        forwarded -> assertThat(forwarded.topicData().valuesList().get(0).partitionData().get(0).records()).isNull()));
    }

    @Test
    void produceWithUnresolvableTopicIdLeavesTopicUntouchedAndCountsTheFailure() {
        var filter = filter(INTO_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var request = produceRequestWithTopicId(TOPIC_ID, "a");
        long original = timestampOf(request);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request)
                .withTopicNameError(TOPIC_ID, new TopicNameMappingException(Errors.UNKNOWN_TOPIC_ID))
                .build();
        double before = nameMappingFailures("INTO_CLUSTER");

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class,
                        forwarded -> assertThat(recordTimestamps(forwarded.topicData().valuesList().get(0).partitionData().get(0).records()))
                                .containsExactly(original)));
        assertThat(nameMappingFailures("INTO_CLUSTER")).isGreaterThan(before);
    }

    @Test
    void produceWithResolvableTopicIdAppliesManipulation() {
        var filter = filter(INTO_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var request = produceRequestWithTopicId(TOPIC_ID, "a");
        long original = timestampOf(request);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).withTopicName(TOPIC_ID, TOPIC).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class,
                        forwarded -> assertThat(recordTimestamps(forwarded.topicData().valuesList().get(0).partitionData().get(0).records()))
                                .containsExactly(original + Duration.ofMinutes(5).toMillis())));
    }

    // --- Fetch (direction OUT_OF_CLUSTER) -----------------------------------------------------

    @Test
    void appliesMatchingManipulationToFetchResponse() {
        var filter = filter(OUT_OF_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var response = fetchResponse(TOPIC, "a", "b");
        long original = timestampOf(response);
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).build();

        var stage = filter.onFetchResponse(FetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(FetchResponseData.class, forwarded -> {
                    BaseRecords out = forwarded.responses().get(0).partitions().get(0).records();
                    assertThat(recordTimestamps(out))
                            .containsExactly(original + Duration.ofMinutes(5).toMillis(), original + Duration.ofMinutes(5).toMillis());
                }));
    }

    @Test
    void fetchWithNullRecordsPartitionPassesThrough() {
        var filter = filter(OUT_OF_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var response = new FetchResponseData();
        response.responses().add(new FetchResponseData.FetchableTopicResponse()
                .setTopic(TOPIC)
                .setPartitions(List.of(new FetchResponseData.PartitionData()
                        .setPartitionIndex(3)
                        .setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code())
                        .setRecords(null))));
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).build();

        var stage = filter.onFetchResponse(FetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(FetchResponseData.class, forwarded -> {
                    var partition = forwarded.responses().get(0).partitions().get(0);
                    assertThat(partition.records()).isNull();
                    assertThat(partition.errorCode()).isEqualTo(Errors.NOT_LEADER_OR_FOLLOWER.code());
                }));
    }

    @Test
    void fetchWithUnresolvableTopicIdLeavesPartitionsUntouchedAndCountsTheFailure() {
        var filter = filter(OUT_OF_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var response = fetchResponseWithTopicId(TOPIC_ID, "a");
        long original = timestampOf(response);
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response)
                .withTopicNameError(TOPIC_ID, new TopicNameMappingException(Errors.UNKNOWN_TOPIC_ID))
                .build();
        double before = nameMappingFailures("OUT_OF_CLUSTER");

        var stage = filter.onFetchResponse(FetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(FetchResponseData.class,
                        forwarded -> assertThat(recordTimestamps(forwarded.responses().get(0).partitions().get(0).records()))
                                .containsExactly(original)));
        assertThat(nameMappingFailures("OUT_OF_CLUSTER")).isGreaterThan(before);
    }

    @Test
    void fetchWithResolvableTopicIdAppliesManipulation() {
        var filter = filter(OUT_OF_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var response = fetchResponseWithTopicId(TOPIC_ID, "a");
        long original = timestampOf(response);
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).withTopicName(TOPIC_ID, TOPIC).build();

        var stage = filter.onFetchResponse(FetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(FetchResponseData.class,
                        forwarded -> assertThat(recordTimestamps(forwarded.responses().get(0).partitions().get(0).records()))
                                .containsExactly(original + Duration.ofMinutes(5).toMillis())));
    }

    // --- ShareFetch (direction OUT_OF_CLUSTER) ---------------------------------------------

    @Test
    void appliesMatchingManipulationToShareFetchResponse() {
        var filter = filter(OUT_OF_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var response = shareFetchResponse(TOPIC_ID, "a", "b");
        long original = timestampOf(response);
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).withTopicName(TOPIC_ID, TOPIC).build();

        var stage = filter.onShareFetchResponse(ShareFetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(ShareFetchResponseData.class, forwarded -> {
                    BaseRecords out = forwarded.responses().valuesList().get(0).partitions().get(0).records();
                    assertThat(recordTimestamps(out))
                            .containsExactly(original + Duration.ofMinutes(5).toMillis(), original + Duration.ofMinutes(5).toMillis());
                }));
    }

    @Test
    void shareFetchWithNullRecordsPartitionPassesThrough() {
        var filter = filter(OUT_OF_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var response = new ShareFetchResponseData();
        response.responses().add(new ShareFetchResponseData.ShareFetchableTopicResponse()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ShareFetchResponseData.PartitionData()
                        .setPartitionIndex(3)
                        .setErrorCode(Errors.UNKNOWN_SERVER_ERROR.code())
                        .setRecords(null))));
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).withTopicName(TOPIC_ID, TOPIC).build();

        var stage = filter.onShareFetchResponse(ShareFetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(ShareFetchResponseData.class, forwarded -> {
                    var partition = forwarded.responses().valuesList().get(0).partitions().get(0);
                    assertThat(partition.records()).isNull();
                    assertThat(partition.errorCode()).isEqualTo(Errors.UNKNOWN_SERVER_ERROR.code());
                }));
    }

    @Test
    void shareFetchWithUnresolvableTopicIdLeavesPartitionsUntouchedAndCountsTheFailure() {
        var filter = filter(OUT_OF_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var response = shareFetchResponse(OTHER_TOPIC_ID, "a");
        long original = timestampOf(response);
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response)
                .withTopicNameError(OTHER_TOPIC_ID, new TopicNameMappingException(Errors.UNKNOWN_TOPIC_ID))
                .build();
        double before = nameMappingFailures("OUT_OF_CLUSTER");

        var stage = filter.onShareFetchResponse(ShareFetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(ShareFetchResponseData.class, forwarded -> {
                    var partition = forwarded.responses().valuesList().get(0).partitions().get(0);
                    // the partition is neither rewritten nor error-coded by the filter
                    assertThat(partition.errorCode()).isZero();
                    assertThat(recordTimestamps(partition.records())).containsExactly(original);
                }));
        assertThat(nameMappingFailures("OUT_OF_CLUSTER")).isGreaterThan(before);
    }

    @Test
    void shareFetchMixedResolvableAndUnresolvableTopicsOneAppliesOneIsUntouched() {
        var filter = filter(OUT_OF_CLUSTER, TOPIC::equals, null, Duration.ofMinutes(5));
        var response = new ShareFetchResponseData();
        response.responses().add(new ShareFetchResponseData.ShareFetchableTopicResponse()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ShareFetchResponseData.PartitionData().setRecords(records("a")))));
        response.responses().add(new ShareFetchResponseData.ShareFetchableTopicResponse()
                .setTopicId(OTHER_TOPIC_ID)
                .setPartitions(List.of(new ShareFetchResponseData.PartitionData().setRecords(records("b")))));
        long originalA = timestampOf(response);
        long originalB = recordTimestamps(response.responses().valuesList().get(1).partitions().get(0).records()).get(0);
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response)
                .withTopicName(TOPIC_ID, TOPIC)
                .withTopicNameError(OTHER_TOPIC_ID, new TopicNameMappingException(Errors.UNKNOWN_TOPIC_ID))
                .build();

        var stage = filter.onShareFetchResponse(ShareFetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(ShareFetchResponseData.class, forwarded -> {
                    assertThat(recordTimestamps(forwarded.responses().valuesList().get(0).partitions().get(0).records()))
                            .containsExactly(originalA + Duration.ofMinutes(5).toMillis());
                    assertThat(recordTimestamps(forwarded.responses().valuesList().get(1).partitions().get(0).records()))
                            .containsExactly(originalB);
                }));
    }

    // --- Metrics scaffolding -----------------------------------------------------------------

    @Test
    void recordsMetricCountsRecordsProcessed() {
        var filter = filter(INTO_CLUSTER, TOPIC::equals, List.of());
        var request = produceRequest(TOPIC, "a", "b", "c");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();
        double before = metricsCount(ManipulationMetrics.RECORDS, "INTO_CLUSTER");

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO);
        assertThat(metricsCount(ManipulationMetrics.RECORDS, "INTO_CLUSTER")).isGreaterThanOrEqualTo(before + 3);
    }

    // --- helpers -----------------------------------------------------------------------------

    private static RecordManipulationFilter filter(Direction direction, Predicate<String> topicMatcher,
                                                   List<StepConfig> steps) {
        return filter(direction, topicMatcher, steps, null, null);
    }

    private static RecordManipulationFilter filter(Direction direction, Predicate<String> topicMatcher,
                                                   List<StepConfig> steps, Duration shift) {
        return filter(direction, topicMatcher, steps, shift, null);
    }

    private static RecordManipulationFilter filter(Direction direction, Predicate<String> topicMatcher,
                                                   List<StepConfig> steps, Duration shift,
                                                   CompressionType compression) {
        var manipulation = new CompiledManipulation(direction, subject -> true, topicMatcher, compression, shift,
                new ErrorPolicy(ErrorPolicy.Policy.FAIL), steps == null ? List.of() : steps);
        return new RecordManipulationFilter(new Init(List.of(manipulation), java.util.Map.of(), 50), INLINE);
    }

    private static MemoryRecords records(String... values) {
        List<Record> records = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            records.add(RecordTestUtils.record(i, RecordTestUtils.DEFAULT_TIMESTAMP, null, values[i].getBytes(UTF_8), NO_HEADERS));
        }
        return RecordTestUtils.memoryRecords(records);
    }

    private static ProduceRequestData produceRequest(String topicName, String... values) {
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(topicName)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setRecords(records(values)))));
        return request;
    }

    private static ProduceRequestData produceRequestWithTopicId(Uuid topicId, String... values) {
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setTopicId(topicId)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setRecords(records(values)))));
        return request;
    }

    private static ProduceRequestData produceRequestWithRecords(String topicName, MemoryRecords memoryRecords) {
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(topicName)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setRecords(memoryRecords))));
        return request;
    }

    private static ProduceRequestData produceRequestWithNullRecords(String topicName) {
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(topicName)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setRecords(null))));
        return request;
    }

    private static FetchResponseData fetchResponse(String topicName, String... values) {
        var response = new FetchResponseData();
        response.responses().add(new FetchResponseData.FetchableTopicResponse()
                .setTopic(topicName)
                .setPartitions(List.of(new FetchResponseData.PartitionData().setRecords(records(values)))));
        return response;
    }

    private static FetchResponseData fetchResponseWithTopicId(Uuid topicId, String... values) {
        var response = new FetchResponseData();
        response.responses().add(new FetchResponseData.FetchableTopicResponse()
                .setTopicId(topicId)
                .setPartitions(List.of(new FetchResponseData.PartitionData().setRecords(records(values)))));
        return response;
    }

    private static ShareFetchResponseData shareFetchResponse(Uuid topicId, String... values) {
        var response = new ShareFetchResponseData();
        response.responses().add(new ShareFetchResponseData.ShareFetchableTopicResponse()
                .setTopicId(topicId)
                .setPartitions(List.of(new ShareFetchResponseData.PartitionData().setRecords(records(values)))));
        return response;
    }

    private static byte[] produceRecordsBytes(ProduceRequestData request) {
        return recordsBytes(request.topicData().stream()
                .flatMap(t -> t.partitionData().stream())
                .map(ProduceRequestData.PartitionProduceData::records)
                .filter(java.util.Objects::nonNull)
                .map(MemoryRecords.class::cast)
                .toList());
    }

    private static byte[] recordsBytes(List<MemoryRecords> memoryRecords) {
        int total = memoryRecords.stream().mapToInt(m -> m.buffer().remaining()).sum();
        ByteBuffer out = ByteBuffer.allocate(total);
        for (var m : memoryRecords) {
            out.put(m.buffer().duplicate());
        }
        return out.array();
    }

    private static byte[] bytes(MemoryRecords records) {
        ByteBuffer buffer = records.buffer().duplicate();
        byte[] array = new byte[buffer.remaining()];
        buffer.get(array);
        return array;
    }

    private static MemoryRecords concat(MemoryRecords first, MemoryRecords second) {
        ByteBuffer a = first.buffer();
        ByteBuffer b = second.buffer();
        ByteBuffer out = ByteBuffer.allocate(a.remaining() + b.remaining());
        out.put(a.duplicate());
        out.put(b.duplicate());
        out.flip();
        return MemoryRecords.readableRecords(out);
    }

    private static byte[] batchBytes(MutableRecordBatch batch) {
        var out = new io.kroxylicious.kafka.common.utils.ByteBufferOutputStream(batch.sizeInBytes());
        batch.writeTo(out);
        ByteBuffer buffer = out.buffer();
        buffer.flip();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }

    private static List<String> recordValues(BaseRecords records) {
        List<String> values = new ArrayList<>();
        StreamSupport.stream(((Records) records).records().spliterator(), false)
                .forEach(record -> values.add(RecordTestUtils.recordValueAsString(record)));
        return values;
    }

    private static List<Long> recordTimestamps(BaseRecords records) {
        List<Long> timestamps = new ArrayList<>();
        StreamSupport.stream(((Records) records).records().spliterator(), false)
                .forEach(record -> timestamps.add(record.timestamp()));
        return timestamps;
    }

    private static long timestampOf(ProduceRequestData request) {
        return recordTimestamps(request.topicData().valuesList().get(0).partitionData().get(0).records()).get(0);
    }

    private static long timestampOf(FetchResponseData response) {
        return recordTimestamps(response.responses().get(0).partitions().get(0).records()).get(0);
    }

    private static long timestampOf(ShareFetchResponseData response) {
        return recordTimestamps(response.responses().valuesList().get(0).partitions().get(0).records()).get(0);
    }

    private static double metricsCount(String name, String direction) {
        var counter = Metrics.globalRegistry.find(name)
                .tag(ManipulationMetrics.VIRTUAL_CLUSTER_LABEL, MockFilterContext.DEFAULT_VIRTUAL_CLUSTER_NAME)
                .tag(ManipulationMetrics.DIRECTION_LABEL, direction)
                .counter();
        return counter == null ? 0.0 : counter.count();
    }

    private static double nameMappingFailures(String direction) {
        return metricsCount(ManipulationMetrics.NAME_MAPPING_FAILURES, direction);
    }
}
