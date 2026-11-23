/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.systemtests.utils;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.systemtests.KafkaVersions;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.LongPredicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Share group dead-letter queues (KIP-1191) as ducktape's {@code ShareConsumerDLQTest}
 * (tests/kafkatest/tests/client/share_consumer_dlq_test.py) sets them up and checks them: DLQ
 * topics, the group's DLQ and delivery-limit configs, reading a DLQ topic back with a verifiable
 * consumer, and the per-partition routing of DLQ records ({@code source partition % DLQ partitions}).
 */
public final class ShareGroupDlqUtils {
    private static final Duration CONFIG_TIMEOUT = Duration.ofSeconds(20);

    private ShareGroupDlqUtils() {
    }

    /**
     * Skips the test unless the cluster runs 4.4 or later, then raises {@code share.version} to 2,
     * the level that turns dead-letter queues on. ducktape formats the cluster with it; here the
     * image formats with its own defaults, so it is set through the Admin API instead.
     */
    public static void enableDeadLetterQueues(ClusterInstance cluster) throws InterruptedException {
        BrokerFeatures.assumeMetadataVersionAtLeast(cluster, MetadataVersion.IBP_4_4_IV0);
        BrokerFeatures.setFeatureLevel(cluster, "share.version", (short) 2);
    }

    /** A topic share groups may write DLQ records to ({@code errors.deadletterqueue.group.enable}). */
    public static void createDlqTopic(ClusterInstance cluster, String name, int partitions, short replicationFactor) throws Exception {
        cluster.createTopic(name, partitions, replicationFactor, Map.of("errors.deadletterqueue.group.enable", "true"));
    }

    /**
     * Points the group's dead-letter queue at {@code dlqTopic}, with the original key and value
     * copied into DLQ records or not ({@code null} leaves the broker default, no copy), and sets
     * {@code share.auto.offset.reset} to earliest, ducktape's setup_dlq_group_config.
     */
    public static void setDlqGroupConfig(ClusterInstance cluster, String groupId, String dlqTopic, Boolean copyRecord)
        throws InterruptedException {
        Map<String, String> configs = new HashMap<>();
        configs.put("share.auto.offset.reset", "earliest");
        configs.put("errors.deadletterqueue.topic.name", dlqTopic);
        if (copyRecord != null) {
            configs.put("errors.deadletterqueue.copy.record.enable", String.valueOf(copyRecord));
        }
        setGroupConfigs(cluster, groupId, configs);
    }

    /** How often a record may be delivered before the group gives up on it ({@code share.delivery.count.limit}). */
    public static void setDeliveryCountLimit(ClusterInstance cluster, String groupId, int limit) throws InterruptedException {
        setGroupConfigs(cluster, groupId, Map.of("share.delivery.count.limit", String.valueOf(limit)));
    }

    private static void setGroupConfigs(ClusterInstance cluster, String groupId, Map<String, String> configs)
        throws InterruptedException {
        ConfigResource group = new ConfigResource(ConfigResource.Type.GROUP, groupId);
        List<AlterConfigOp> ops = configs.entrySet().stream()
            .map(e -> new AlterConfigOp(new ConfigEntry(e.getKey(), e.getValue()), AlterConfigOp.OpType.SET))
            .collect(Collectors.toList());
        WaitUtils.waitFor(() -> {
            try (Admin admin = cluster.admin()) {
                admin.incrementalAlterConfigs(Map.of(group, ops)).all().get();
                return true;
            } catch (ExecutionException e) {
                return false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }, CONFIG_TIMEOUT, configs + " to be set on group " + groupId);
    }

    /**
     * The records of {@code dlqTopic}, read from the beginning by a verifiable consumer in its own
     * group until at least {@code min} have arrived, as {@code record_data} events (key, value,
     * partition, offset). ducktape's read_dlq_topic.
     */
    public static List<Map<String, Object>> readDlqTopic(ClusterInstance cluster, String dlqTopic, String groupId, int min,
                                                         Duration timeout) throws InterruptedException {
        try (KafkaClientToolContainer consumer = KafkaClientToolContainer.verifiableConsumer(cluster, KafkaVersions.targetImage(),
                "dlq-verifier", dlqTopic, groupId + "-dlq-verifier")
            .withArgs("--verbose")) {
            consumer.start();
            consumer.waitUntil(() -> consumer.events("record_data").size() >= min, timeout,
                min + " records from DLQ topic " + dlqTopic);
            consumer.terminate(Duration.ofSeconds(30));
            return consumer.events("record_data");
        }
    }

    /** The values of {@code readDlqTopic} records, as strings, sorted, so duplicates count. */
    public static List<String> sortedRecordValues(List<Map<String, Object>> records) {
        return records.stream().map(record -> String.valueOf(record.get("value"))).sorted().collect(Collectors.toList());
    }

    /** The values of {@code readDlqTopic} records, as strings. */
    public static Set<String> recordValues(List<Map<String, Object>> records) {
        return records.stream().map(record -> String.valueOf(record.get("value"))).collect(Collectors.toSet());
    }

    /** Records per partition of a fresh {@code topic}: each partition's latest offset. */
    public static Map<Integer, Long> partitionCounts(ClusterInstance cluster, String topic) throws Exception {
        try (Admin admin = cluster.admin()) {
            int partitions = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().size();
            Map<TopicPartition, OffsetSpec> latest = IntStream.range(0, partitions)
                .boxed()
                .collect(Collectors.toMap(p -> new TopicPartition(topic, p), p -> OffsetSpec.latest()));
            return admin.listOffsets(latest).all().get().entrySet().stream()
                .collect(Collectors.toMap(e -> e.getKey().partition(), e -> e.getValue().offset()));
        }
    }

    /**
     * Per source partition, how many of the producer's acked records satisfy {@code dlqOffset}
     * (by their offset in that partition), e.g. every record for REJECT, or those whose
     * {@code offset % 3 != 2} for the reject/release/accept pattern.
     */
    public static Map<Integer, Long> dlqCountsBySourcePartition(KafkaClientToolContainer producer, LongPredicate dlqOffset) {
        Map<Integer, Long> counts = new HashMap<>();
        for (Map<String, Object> ack : producer.events("producer_send_success")) {
            int partition = ((Number) ack.get("partition")).intValue();
            if (dlqOffset.test(((Number) ack.get("offset")).longValue())) {
                counts.merge(partition, 1L, Long::sum);
            }
        }
        return counts;
    }

    /** The values of the producer's acked records whose offset satisfies {@code dlqOffset}. */
    public static Set<String> dlqValues(KafkaClientToolContainer producer, LongPredicate dlqOffset) {
        Set<String> values = new HashSet<>();
        for (Map<String, Object> ack : producer.events("producer_send_success")) {
            if (dlqOffset.test(((Number) ack.get("offset")).longValue())) {
                values.add(String.valueOf(ack.get("value")));
            }
        }
        return values;
    }

    /** Expected records per DLQ partition: source partition {@code p} routes to {@code p % dlqPartitions}. */
    @SafeVarargs
    public static Map<Integer, Long> expectedDlqPartitionCounts(int dlqPartitions, Map<Integer, Long>... bySourcePartition) {
        Map<Integer, Long> expected = new HashMap<>();
        for (Map<Integer, Long> counts : bySourcePartition) {
            counts.forEach((partition, count) -> expected.merge(partition % dlqPartitions, count, Long::sum));
        }
        return expected;
    }

    /** ducktape's assert_dlq_partition_counts. */
    public static void assertDlqPartitionCounts(ClusterInstance cluster, String dlqTopic, Map<Integer, Long> expected) throws Exception {
        Map<Integer, Long> actual = partitionCounts(cluster, dlqTopic);
        Set<Integer> partitions = new HashSet<>(expected.keySet());
        partitions.addAll(actual.keySet());
        for (int partition : partitions) {
            assertEquals(expected.getOrDefault(partition, 0L), actual.getOrDefault(partition, 0L),
                "Records in DLQ topic " + dlqTopic + " partition " + partition);
        }
    }
}
