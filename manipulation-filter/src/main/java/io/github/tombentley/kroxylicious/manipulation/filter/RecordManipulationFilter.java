/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

import org.slf4j.Logger;

import io.micrometer.core.instrument.Counter;

import io.kroxylicious.identity.Identity;
import io.kroxylicious.kafka.common.Uuid;
import io.kroxylicious.kafka.common.message.FetchResponseData;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.kafka.common.message.ShareFetchResponseData;
import io.kroxylicious.kafka.common.record.internal.BaseRecords;
import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;
import io.kroxylicious.proxy.filter.FetchResponseFilter;
import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.ProduceRequestFilter;
import io.kroxylicious.proxy.filter.RequestFilterResult;
import io.kroxylicious.proxy.filter.ResponseFilterResult;
import io.kroxylicious.proxy.filter.ShareFetchResponseFilter;
import io.kroxylicious.proxy.filter.metadata.TopicNameMapping;

import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.records.BatchEdit;
import io.github.tombentley.kroxylicious.manipulation.records.BatchTransform;
import io.github.tombentley.kroxylicious.manipulation.records.RecordFrames;
import io.github.tombentley.kroxylicious.manipulation.records.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.records.TransformOptions;
import io.github.tombentley.kroxylicious.manipulation.spi.StepFailure;

import edu.umd.cs.findbugs.annotations.Nullable;

import static org.slf4j.LoggerFactory.getLogger;

/**
 * A filter that selects records ({@code when}) and rewrites them ({@code then}). Matching partitions are
 * transformed per partition by the records transform engine; unmatched records are forwarded verbatim.
 *
 * <p>Robustness rules carried into every message path (produce request, fetch response, share-fetch response):</p>
 * <ul>
 *   <li>a partition carrying {@code null} records (error results, abort markers on the produce path) is passed
 *       through untouched;</li>
 *   <li>when the proxy cannot resolve the name of a topic identified by id (produce v13+, fetch v13+), the
 *       affected topic is left untouched: the mapping failure is counted and logged, and the topic matches no
 *       manipulation;</li>
 *   <li>an unresolvable topic name never reaches a matcher predicate;</li>
 *   <li>control batches are always copied through verbatim;</li>
 *   <li>a manipulation with no batch edit and no steps is an all-keep manipulation: matched records pass
 *       through byte-for-byte;</li>
 *   <li>record-axis steps run as an ordered fold per record; a step that fails fails the whole partition
 *       (nothing partial is emitted), attributed to the failing step (pipeline index + plugin name);</li>
 * </ul>
 */
public final class RecordManipulationFilter implements
        ProduceRequestFilter,
        FetchResponseFilter,
        ShareFetchResponseFilter {

    private static final Logger LOGGER = getLogger(RecordManipulationFilter.class);

    private final Init init;

    private final TransformOptions options;

    /**
     * Creates the filter; called by {@code RecordManipulation#createFilter} once per connection.
     * @param init the compiled manipulations and services from initialization (never null)
     * @param executor the filter-dispatch executor of the connection (never null)
     * @throws NullPointerException if {@code init} or {@code executor} is null
     */
    public RecordManipulationFilter(Init init, Executor executor) {
        this.init = Objects.requireNonNull(init, "init must not be null");
        this.options = TransformOptions.builder()
                .executor(Objects.requireNonNull(executor, "executor must not be null"))
                .windowSize(init.windowSize())
                .build();
    }

    @Override
    public CompletionStage<RequestFilterResult> onProduceRequest(short apiVersion,
                                                                 RequestHeaderData header,
                                                                 ProduceRequestData request,
                                                                 FilterContext context) {
        List<Uuid> idsToResolve = request.topicData().stream()
                .filter(topicData -> isNameAbsent(topicData.name()))
                .map(ProduceRequestData.TopicProduceData::topicId)
                .filter(RecordManipulationFilter::isResolvableId)
                .distinct()
                .toList();
        return topicNames(context, idsToResolve).thenCompose(topicNameMapping -> {
            String clusterName = context.getVirtualClusterName();
            Identity subject = authenticatedSubject(context);
            List<PartitionWorkItem> workItems = new ArrayList<>();
            for (var topicData : request.topicData()) {
                String topicName = resolveTopicName(topicData.name(), topicData.topicId(), topicNameMapping,
                        Direction.INTO_CLUSTER, clusterName);
                if (topicName == null) {
                    continue;
                }
                List<CompiledManipulation> matching = matchingManipulations(Direction.INTO_CLUSTER, topicName, subject);
                if (matching.isEmpty()) {
                    continue;
                }
                for (var partitionData : topicData.partitionData()) {
                    BaseRecords records = partitionData.records();
                    if (records == null) {
                        // error/empty partitions carry no records; never inspect them
                        continue;
                    }
                    workItems.add(new PartitionWorkItem(topicName, records, matching, partitionData::setRecords));
                }
            }
            if (workItems.isEmpty()) {
                LOGGER.atDebug()
                        .addKeyValue("topics", () -> topicNames(request, topicNameMapping))
                        .log("ProduceRequest requires no manipulation");
                return context.forwardRequest(header, request);
            }
            LOGGER.atDebug()
                    .addKeyValue("topics", () -> topicNames(request, topicNameMapping))
                    .addKeyValue("workItems", workItems.size())
                    .log("ProduceRequest may require manipulation");
            return doWork(workItems, context::createByteBufferOutputStream, clusterName, Direction.INTO_CLUSTER)
                    .thenCompose(ignored -> context.forwardRequest(header, request));
        });
    }

    @Override
    public CompletionStage<ResponseFilterResult> onFetchResponse(short apiVersion,
                                                                 ResponseHeaderData header,
                                                                 FetchResponseData response,
                                                                 FilterContext context) {
        List<Uuid> idsToResolve = response.responses().stream()
                .filter(topicData -> isNameAbsent(topicData.topic()))
                .map(FetchResponseData.FetchableTopicResponse::topicId)
                .filter(RecordManipulationFilter::isResolvableId)
                .distinct()
                .toList();
        return topicNames(context, idsToResolve).thenCompose(topicNameMapping -> {
            String clusterName = context.getVirtualClusterName();
            Identity subject = authenticatedSubject(context);
            List<PartitionWorkItem> workItems = new ArrayList<>();
            for (var topicData : response.responses()) {
                String topicName = resolveTopicName(topicData.topic(), topicData.topicId(), topicNameMapping,
                        Direction.OUT_OF_CLUSTER, clusterName);
                if (topicName == null) {
                    continue;
                }
                List<CompiledManipulation> matching = matchingManipulations(Direction.OUT_OF_CLUSTER, topicName, subject);
                if (matching.isEmpty()) {
                    continue;
                }
                for (var partitionData : topicData.partitions()) {
                    BaseRecords records = partitionData.records();
                    if (records == null) {
                        // partitions carrying an error carry no records; never inspect them
                        continue;
                    }
                    workItems.add(new PartitionWorkItem(topicName, records, matching, partitionData::setRecords));
                }
            }
            if (workItems.isEmpty()) {
                LOGGER.atDebug()
                        .addKeyValue("topics", () -> topicNames(response, topicNameMapping))
                        .log("FetchResponse requires no manipulation");
                return context.forwardResponse(header, response);
            }
            LOGGER.atDebug()
                    .addKeyValue("topics", () -> topicNames(response, topicNameMapping))
                    .addKeyValue("workItems", workItems.size())
                    .log("FetchResponse may require manipulation");
            return doWork(workItems, context::createByteBufferOutputStream, clusterName, Direction.OUT_OF_CLUSTER)
                    .thenCompose(ignored -> context.forwardResponse(header, response));
        });
    }

    @Override
    public CompletionStage<ResponseFilterResult> onShareFetchResponse(short apiVersion,
                                                                      ResponseHeaderData header,
                                                                      ShareFetchResponseData response,
                                                                      FilterContext context) {
        // ShareFetch identifies topics by id only: every topic needs the mapping.
        List<Uuid> idsToResolve = response.responses().stream()
                .map(ShareFetchResponseData.ShareFetchableTopicResponse::topicId)
                .filter(RecordManipulationFilter::isResolvableId)
                .distinct()
                .toList();
        return topicNames(context, idsToResolve).thenCompose(topicNameMapping -> {
            String clusterName = context.getVirtualClusterName();
            Identity subject = authenticatedSubject(context);
            List<PartitionWorkItem> workItems = new ArrayList<>();
            for (var topicData : response.responses()) {
                String topicName = resolveTopicName(null, topicData.topicId(), topicNameMapping,
                        Direction.OUT_OF_CLUSTER, clusterName);
                if (topicName == null) {
                    continue;
                }
                List<CompiledManipulation> matching = matchingManipulations(Direction.OUT_OF_CLUSTER, topicName, subject);
                if (matching.isEmpty()) {
                    continue;
                }
                for (var partitionData : topicData.partitions()) {
                    BaseRecords records = partitionData.records();
                    if (records == null) {
                        // partitions carrying an error carry no records; never inspect them
                        continue;
                    }
                    workItems.add(new PartitionWorkItem(topicName, records, matching, partitionData::setRecords));
                }
            }
            if (workItems.isEmpty()) {
                LOGGER.atDebug()
                        .addKeyValue("topics", () -> topicNames(response, topicNameMapping))
                        .log("ShareFetchResponse requires no manipulation");
                return context.forwardResponse(header, response);
            }
            LOGGER.atDebug()
                    .addKeyValue("topics", () -> topicNames(response, topicNameMapping))
                    .addKeyValue("workItems", workItems.size())
                    .log("ShareFetchResponse may require manipulation");
            return doWork(workItems, context::createByteBufferOutputStream, clusterName, Direction.OUT_OF_CLUSTER)
                    .thenCompose(ignored -> context.forwardResponse(header, response));
        });
    }

    /**
     * Transforms each work item's records, writing the transformed records back into the message. Completes
     * exceptionally if any partition fails; the caller then fails the whole message rather than forward
     * anything partial.
     */
    private CompletionStage<Void> doWork(List<PartitionWorkItem> workItems,
                                         IntFunction<ByteBufferOutputStream> bufferFactory,
                                         String clusterName,
                                         Direction direction) {
        Counter recordsMeter = ManipulationMetrics.recordsCounter(clusterName, direction.name());
        List<CompletableFuture<Void>> partitions = new ArrayList<>(workItems.size());
        for (PartitionWorkItem workItem : workItems) {
            ByteBufferOutputStream out = bufferFactory.apply(Math.max(workItem.records().sizeInBytes(), 1));
            BatchTransform batchTransform = batchTransformFor(workItem.manipulations());
            RecordTransform recordTransform = recordTransformFor(workItem, direction, options.executor(), recordsMeter);
            ErrorPolicy terminalPolicy = workItem.manipulations().getLast().errorPolicy();
            CompletableFuture<Void> partition = CompletableFuture.<MemoryRecords> completedFuture(null)
                    // the async terminal must be invoked on the assembly executor
                    .thenComposeAsync(ignored -> RecordFrames.of(workItem.records())
                            .applyAsync(batchTransform, recordTransform, out, options), options.executor())
                    .whenComplete((result, throwable) -> {
                        if (throwable != null) {
                            StepFailure failure = stepFailureOf(throwable);
                            ErrorPolicy policy = failure != null
                                    ? policyFor(workItem, failure.stepIndex(), terminalPolicy)
                                    : terminalPolicy;
                            String category = failure != null
                                    ? failure.cause().category().name().toLowerCase(Locale.ROOT)
                                    : "permanent";
                            ManipulationMetrics.errorsCounter(clusterName, direction.name(), policy.policy().wire(), category)
                                    .increment();
                            LOGGER.atWarn()
                                    .addKeyValue("topic", workItem.topicName())
                                    .addKeyValue("direction", direction.name())
                                    .addKeyValue("stepIndex", failure != null ? failure.stepIndex() : null)
                                    .addKeyValue("plugin", failure != null ? failure.pluginName() : null)
                                    .log("Manipulation failed; failing the message");
                        }
                    })
                    .thenAccept(workItem.writeBack())
                    .toCompletableFuture();
            partitions.add(partition);
        }
        return CompletableFuture.allOf(partitions.toArray(new CompletableFuture[0]));
    }

    private List<CompiledManipulation> matchingManipulations(Direction direction, String topicName, Identity subject) {
        List<CompiledManipulation> matching = new ArrayList<>();
        for (var manipulation : init.compiledManipulations()) {
            if (manipulation.direction() != direction) {
                continue;
            }
            if (!manipulation.topicMatcher().test(topicName)) {
                continue;
            }
            if (!manipulation.subjectGuard().test(subject)) {
                continue;
            }
            matching.add(manipulation);
        }
        return matching;
    }

    /**
     * Composes the batch edits of the matching manipulations: last writer wins per axis (compression, timestamp
     * shift), consistent with scalar edit composition elsewhere.
     */
    private static BatchTransform batchTransformFor(List<CompiledManipulation> manipulations) {
        CompressionType compression = null;
        Duration shift = null;
        for (var manipulation : manipulations) {
            if (manipulation.compressionType() != null) {
                compression = manipulation.compressionType();
            }
            if (manipulation.shiftTimestampBy() != null) {
                shift = manipulation.shiftTimestampBy();
            }
        }
        BatchEdit.Builder builder = BatchEdit.builder();
        if (compression != null) {
            builder.compression(compression);
        }
        if (shift != null) {
            builder.shiftTimestamps(shift.toMillis());
        }
        BatchEdit batchEdit = builder.build();
        return batchEdit.isKeep() ? BatchTransform.keep() : batch -> batchEdit;
    }

    /**
     * The record axis: the ordered fold of the configured steps of every matching manipulation, run inside one
     * engine transform per record (one engine window slot per record, sequential steps per record).
     */
    private static RecordTransform recordTransformFor(PartitionWorkItem workItem,
                                                      Direction direction,
                                                      Executor executor,
                                                      Counter recordsMeter) {
        List<ConfiguredStep> pipeline = workItem.manipulations().stream()
                .flatMap(manipulation -> manipulation.steps().stream())
                .toList();
        return RecordFold.create(pipeline, direction, executor, recordsMeter);
    }

    private static @Nullable StepFailure stepFailureOf(Throwable throwable) {
        // the engine and the fold wrap failures in completion exceptions; walk the cause chain, with a cap in
        // case a plugin wired a cycle into its cause chain
        Throwable t = throwable;
        for (int depth = 0; t != null && depth < 50; depth++, t = t.getCause()) {
            if (t instanceof FoldFailureException fold) {
                return fold.failure();
            }
        }
        return null;
    }

    private static ErrorPolicy policyFor(PartitionWorkItem workItem, int stepIndex, ErrorPolicy fallback) {
        List<ConfiguredStep> pipeline = workItem.manipulations().stream()
                .flatMap(manipulation -> manipulation.steps().stream())
                .toList();
        if (stepIndex >= 0 && stepIndex < pipeline.size()) {
            return pipeline.get(stepIndex).errorPolicy();
        }
        return fallback;
    }

    private CompletionStage<TopicNameMapping> topicNames(FilterContext context, List<Uuid> idsToResolve) {
        return idsToResolve.isEmpty()
                ? CompletableFuture.completedStage(TopicNameMapping.EMPTY)
                : context.topicNames(idsToResolve);
    }

    @Nullable
    private static String resolveTopicName(@Nullable String name,
                                           @Nullable Uuid topicId,
                                           TopicNameMapping topicNameMapping,
                                           Direction direction,
                                           String clusterName) {
        if (!isNameAbsent(name)) {
            return name;
        }
        String resolved = topicId == null ? null : topicNameMapping.topicNames().get(topicId);
        if (resolved == null) {
            // Unresolvable: match no manipulation. Never touch the record; count it and move on.
            ManipulationMetrics.nameMappingFailuresCounter(clusterName, direction.name()).increment();
            LOGGER.atWarn()
                    .addKeyValue("topicId", topicId)
                    .addKeyValue("direction", direction.name())
                    .log("Could not resolve topic name for topic id; the topic will be left untouched");
        }
        return resolved;
    }

    private static boolean isNameAbsent(@Nullable String name) {
        return name == null || name.isEmpty();
    }

    private static boolean isResolvableId(@Nullable Uuid topicId) {
        // ZERO_UUID means "no topic id set" (older protocol versions); there is nothing to resolve
        return topicId != null && !Uuid.ZERO_UUID.equals(topicId);
    }

    @SuppressWarnings("removal") // FilterContext#authenticatedSubject returns the deprecated Subject; it implements Identity
    private static Identity authenticatedSubject(FilterContext context) {
        return context.authenticatedSubject();
    }

    private static String topicNames(ProduceRequestData request, TopicNameMapping topicNameMapping) {
        return request.topicData().stream().map(td -> topicNameOrId(td.name(), td.topicId(), topicNameMapping)).collect(Collectors.joining(","));
    }

    private static String topicNames(FetchResponseData response, TopicNameMapping topicNameMapping) {
        return response.responses().stream().map(td -> topicNameOrId(td.topic(), td.topicId(), topicNameMapping)).collect(Collectors.joining(","));
    }

    private static String topicNames(ShareFetchResponseData response, TopicNameMapping topicNameMapping) {
        return response.responses().stream().map(td -> topicNameOrId(null, td.topicId(), topicNameMapping)).collect(Collectors.joining(","));
    }

    private static String topicNameOrId(@Nullable String name, @Nullable Uuid topicId, TopicNameMapping topicNameMapping) {
        if (!isNameAbsent(name)) {
            return name;
        }
        String resolved = topicId == null ? null : topicNameMapping.topicNames().get(topicId);
        return resolved != null ? resolved : String.valueOf(topicId);
    }
}
