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
package org.apache.kafka.systemtests.client;

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Param;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.systemtests.utils.ShareGroupDlqUtils;
import org.apache.kafka.systemtests.utils.VerifiableClientUtils;
import org.apache.kafka.systemtests.utils.VerifiableShareConsumerGroup;
import org.apache.kafka.systemtests.utils.WaitUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Port of ducktape's {@code ShareConsumerDLQTest} (tests/kafkatest/tests/client/share_consumer_dlq_test.py):
 * share group dead-letter queues (KIP-1191) on 3 brokers and one controller, isolated and
 * combined. A verifiable share consumer acknowledges every record of a 50-record topic with
 * REJECT, RELEASE (until the lowered delivery limit runs out) or a reject/release/accept cycle by
 * offset, and the DLQ topic, read back with a verifiable consumer, must hold exactly the records
 * that were given up on, with or without their original value, in partition
 * {@code source partition % DLQ partitions}.
 *
 * <p>Dead-letter queues need {@code share.version} 2, which exists from 4.4 on, so every test
 * skips against older brokers. ducktape bootstraps the feature at format time; here it is raised
 * through the Admin API once the cluster is up.
 */
class ShareConsumerDlqST {
    private static final String TOPIC = "dlq-source-topic";
    private static final String TOPIC_MULTI = "dlq-source-multi";
    private static final String TOPIC_MULTI_A = "dlq-source-multi-a";
    private static final String TOPIC_MULTI_B = "dlq-source-multi-b";
    private static final short REPLICATION_FACTOR = 3;
    private static final String GROUP = "dlq-test-group";
    private static final int MESSAGES = 50;
    private static final int DELIVERY_COUNT_LIMIT = 2;
    // ducktape's default_timeout_sec for this class.
    private static final Duration TIMEOUT = Duration.ofSeconds(180);

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 1)
    @Timeout(900)
    void testSinglePartitionDlqReject(ClusterInstance cluster) throws Exception {
        ShareGroupDlqUtils.enableDeadLetterQueues(cluster);
        String dlqTopic = "dlq.reject-single";
        cluster.createTopic(TOPIC, 1, (short) 1);
        ShareGroupDlqUtils.createDlqTopic(cluster, dlqTopic, 1, (short) 1);
        ShareGroupDlqUtils.setDlqGroupConfig(cluster, GROUP, dlqTopic, null);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC, 500)
                 .withArgs("--max-messages", String.valueOf(MESSAGES));
             VerifiableShareConsumerGroup consumer = new VerifiableShareConsumerGroup(cluster, "share-consumer", 1, TOPIC, GROUP)
                 .acknowledgementMode("sync").ackPattern("reject")) {
            producer.start();
            VerifiableClientUtils.awaitAckedTotal(producer, MESSAGES, TIMEOUT);
            consumer.start();
            consumer.awaitMembers(1, TIMEOUT);
            WaitUtils.waitFor(() -> consumer.totalRejected() >= MESSAGES, TIMEOUT, "every record to be rejected");
            producer.terminate(TIMEOUT);
            consumer.stopAll();
        }

        List<Map<String, Object>> dlqRecords = ShareGroupDlqUtils.readDlqTopic(cluster, dlqTopic, GROUP, MESSAGES, TIMEOUT);
        assertEquals(MESSAGES, dlqRecords.size(), "Records in the DLQ topic");
        assertTrue(dlqRecords.stream().allMatch(record -> record.get("value") == null),
            "DLQ records carry a value although copy-record is disabled");
    }

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 1)
    @Timeout(900)
    void testSinglePartitionDlqRelease(ClusterInstance cluster) throws Exception {
        ShareGroupDlqUtils.enableDeadLetterQueues(cluster);
        String dlqTopic = "dlq.release-single";
        cluster.createTopic(TOPIC, 1, (short) 1);
        ShareGroupDlqUtils.createDlqTopic(cluster, dlqTopic, 1, (short) 1);
        ShareGroupDlqUtils.setDlqGroupConfig(cluster, GROUP, dlqTopic, null);
        ShareGroupDlqUtils.setDeliveryCountLimit(cluster, GROUP, DELIVERY_COUNT_LIMIT);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC, 500)
                 .withArgs("--max-messages", String.valueOf(MESSAGES));
             VerifiableShareConsumerGroup consumer = new VerifiableShareConsumerGroup(cluster, "share-consumer", 1, TOPIC, GROUP)
                 .acknowledgementMode("sync").ackPattern("release")) {
            producer.start();
            VerifiableClientUtils.awaitAckedTotal(producer, MESSAGES, TIMEOUT);
            consumer.start();
            consumer.awaitMembers(1, TIMEOUT);
            producer.terminate(TIMEOUT);

            List<Map<String, Object>> dlqRecords = ShareGroupDlqUtils.readDlqTopic(cluster, dlqTopic, GROUP, MESSAGES, TIMEOUT.multipliedBy(2));
            assertEquals(MESSAGES, dlqRecords.size(), "Records in the DLQ topic");
            consumer.stopAll();
        }
    }

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 1)
    @Timeout(900)
    void testSinglePartitionDlqMixed(ClusterInstance cluster) throws Exception {
        ShareGroupDlqUtils.enableDeadLetterQueues(cluster);
        String dlqTopic = "dlq.mixed-single";
        cluster.createTopic(TOPIC, 1, (short) 1);
        ShareGroupDlqUtils.createDlqTopic(cluster, dlqTopic, 1, (short) 1);
        ShareGroupDlqUtils.setDlqGroupConfig(cluster, GROUP, dlqTopic, true);
        ShareGroupDlqUtils.setDeliveryCountLimit(cluster, GROUP, DELIVERY_COUNT_LIMIT);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC, 500)
                 .withArgs("--max-messages", String.valueOf(MESSAGES));
             VerifiableShareConsumerGroup consumer = new VerifiableShareConsumerGroup(cluster, "share-consumer", 1, TOPIC, GROUP)
                 .acknowledgementMode("sync").ackPattern("reject", "release", "accept")) {
            producer.start();
            VerifiableClientUtils.awaitAckedTotal(producer, MESSAGES, TIMEOUT);
            consumer.start();
            consumer.awaitMembers(1, TIMEOUT);
            Set<String> expectedDlqValues = ShareGroupDlqUtils.dlqValues(producer, offset -> offset % 3 != 2);
            long expectedAccepted = MESSAGES - expectedDlqValues.size();
            WaitUtils.waitFor(() -> consumer.totalAccepted() >= expectedAccepted, TIMEOUT, "every accept-pattern record to be accepted");
            producer.terminate(TIMEOUT);

            List<Map<String, Object>> dlqRecords = ShareGroupDlqUtils.readDlqTopic(cluster, dlqTopic, GROUP,
                expectedDlqValues.size(), TIMEOUT.multipliedBy(2));
            assertEquals(expectedDlqValues.size(), dlqRecords.size(), "Records in the DLQ topic");
            assertEquals(expectedDlqValues, ShareGroupDlqUtils.recordValues(dlqRecords), "DLQ record values against the produced ones (copy-record enabled)");
            consumer.stopAll();
        }
    }

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 1,
        parameters = @ClusterParameter(name = "dlqPartitions", values = {"3", "1"}))
    @Timeout(900)
    void testMultiPartitionDlqReject(ClusterInstance cluster, @Param("dlqPartitions") int dlqPartitions) throws Exception {
        ShareGroupDlqUtils.enableDeadLetterQueues(cluster);
        String dlqTopic = "dlq.reject-multi-partition-" + dlqPartitions;
        cluster.createTopic(TOPIC_MULTI, 3, REPLICATION_FACTOR);
        ShareGroupDlqUtils.createDlqTopic(cluster, dlqTopic, dlqPartitions, REPLICATION_FACTOR);
        ShareGroupDlqUtils.setDlqGroupConfig(cluster, GROUP, dlqTopic, null);
        Map<Integer, Long> dlqBySourcePartition;
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC_MULTI, 500)
                 .withArgs("--max-messages", String.valueOf(MESSAGES));
             VerifiableShareConsumerGroup consumer = new VerifiableShareConsumerGroup(cluster, "share-consumer", 1, TOPIC_MULTI, GROUP)
                 .acknowledgementMode("sync").ackPattern("reject")) {
            producer.start();
            VerifiableClientUtils.awaitAckedTotal(producer, MESSAGES, TIMEOUT);
            consumer.start();
            consumer.awaitMembers(1, TIMEOUT);
            WaitUtils.waitFor(() -> consumer.totalRejected() >= MESSAGES, TIMEOUT, "every record to be rejected");
            producer.terminate(TIMEOUT);
            consumer.stopAll();
            dlqBySourcePartition = ShareGroupDlqUtils.dlqCountsBySourcePartition(producer, offset -> true);
        }

        List<Map<String, Object>> dlqRecords = ShareGroupDlqUtils.readDlqTopic(cluster, dlqTopic, GROUP, MESSAGES, TIMEOUT);
        assertEquals(MESSAGES, dlqRecords.size(), "Records in the DLQ topic");
        ShareGroupDlqUtils.assertDlqPartitionCounts(cluster, dlqTopic,
            ShareGroupDlqUtils.expectedDlqPartitionCounts(dlqPartitions, dlqBySourcePartition));
    }

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 1)
    @Timeout(900)
    void testMultiPartitionDlqRelease(ClusterInstance cluster) throws Exception {
        ShareGroupDlqUtils.enableDeadLetterQueues(cluster);
        String dlqTopic = "dlq.release-multi-partition";
        int dlqPartitions = 3;
        cluster.createTopic(TOPIC_MULTI, 3, REPLICATION_FACTOR);
        ShareGroupDlqUtils.createDlqTopic(cluster, dlqTopic, dlqPartitions, REPLICATION_FACTOR);
        ShareGroupDlqUtils.setDlqGroupConfig(cluster, GROUP, dlqTopic, null);
        ShareGroupDlqUtils.setDeliveryCountLimit(cluster, GROUP, DELIVERY_COUNT_LIMIT);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC_MULTI, 500)
                 .withArgs("--max-messages", String.valueOf(MESSAGES));
             VerifiableShareConsumerGroup consumer = new VerifiableShareConsumerGroup(cluster, "share-consumer", 1, TOPIC_MULTI, GROUP)
                 .acknowledgementMode("sync").ackPattern("release")) {
            producer.start();
            VerifiableClientUtils.awaitAckedTotal(producer, MESSAGES, TIMEOUT);
            consumer.start();
            consumer.awaitMembers(1, TIMEOUT);
            producer.terminate(TIMEOUT);

            List<Map<String, Object>> dlqRecords = ShareGroupDlqUtils.readDlqTopic(cluster, dlqTopic, GROUP, MESSAGES, TIMEOUT.multipliedBy(2));
            assertEquals(MESSAGES, dlqRecords.size(), "Records in the DLQ topic");
            ShareGroupDlqUtils.assertDlqPartitionCounts(cluster, dlqTopic, ShareGroupDlqUtils.expectedDlqPartitionCounts(dlqPartitions,
                ShareGroupDlqUtils.dlqCountsBySourcePartition(producer, offset -> true)));
            consumer.stopAll();
        }
    }

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 1)
    @Timeout(900)
    void testMultiPartitionDlqMixed(ClusterInstance cluster) throws Exception {
        ShareGroupDlqUtils.enableDeadLetterQueues(cluster);
        String dlqTopic = "dlq.mixed-multi-partition";
        int dlqPartitions = 3;
        cluster.createTopic(TOPIC_MULTI, 3, REPLICATION_FACTOR);
        ShareGroupDlqUtils.createDlqTopic(cluster, dlqTopic, dlqPartitions, REPLICATION_FACTOR);
        ShareGroupDlqUtils.setDlqGroupConfig(cluster, GROUP, dlqTopic, true);
        ShareGroupDlqUtils.setDeliveryCountLimit(cluster, GROUP, DELIVERY_COUNT_LIMIT);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC_MULTI, 500)
                 .withArgs("--max-messages", String.valueOf(MESSAGES));
             VerifiableShareConsumerGroup consumer = new VerifiableShareConsumerGroup(cluster, "share-consumer", 1, TOPIC_MULTI, GROUP)
                 .acknowledgementMode("sync").ackPattern("reject", "release", "accept")) {
            producer.start();
            VerifiableClientUtils.awaitAckedTotal(producer, MESSAGES, TIMEOUT);
            consumer.start();
            consumer.awaitMembers(1, TIMEOUT);
            // offset % 3 per partition: each partition's offsets start at 0.
            Set<String> expectedDlqValues = ShareGroupDlqUtils.dlqValues(producer, offset -> offset % 3 != 2);
            long expectedAccepted = MESSAGES - expectedDlqValues.size();
            WaitUtils.waitFor(() -> consumer.totalAccepted() >= expectedAccepted, TIMEOUT, "every accept-pattern record to be accepted");
            producer.terminate(TIMEOUT);

            List<Map<String, Object>> dlqRecords = ShareGroupDlqUtils.readDlqTopic(cluster, dlqTopic, GROUP,
                expectedDlqValues.size(), TIMEOUT.multipliedBy(2));
            assertEquals(expectedDlqValues.size(), dlqRecords.size(), "Records in the DLQ topic");
            assertEquals(expectedDlqValues, ShareGroupDlqUtils.recordValues(dlqRecords), "DLQ record values against the produced ones (copy-record enabled)");
            ShareGroupDlqUtils.assertDlqPartitionCounts(cluster, dlqTopic, ShareGroupDlqUtils.expectedDlqPartitionCounts(dlqPartitions,
                ShareGroupDlqUtils.dlqCountsBySourcePartition(producer, offset -> offset % 3 != 2)));
            consumer.stopAll();
        }
    }

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 1)
    @Timeout(900)
    void testMultiTopicDlqReject(ClusterInstance cluster) throws Exception {
        ShareGroupDlqUtils.enableDeadLetterQueues(cluster);
        String dlqTopic = "dlq.reject-multi-topic";
        int dlqPartitions = 3;
        cluster.createTopic(TOPIC_MULTI_A, 3, REPLICATION_FACTOR);
        cluster.createTopic(TOPIC_MULTI_B, 2, REPLICATION_FACTOR);
        ShareGroupDlqUtils.createDlqTopic(cluster, dlqTopic, dlqPartitions, REPLICATION_FACTOR);
        ShareGroupDlqUtils.setDlqGroupConfig(cluster, GROUP, dlqTopic, null);
        Map<Integer, Long> dlqA;
        Map<Integer, Long> dlqB;
        try (KafkaClientToolContainer producerA = VerifiableClientUtils.verifiableProducer(cluster, "verifiable-producer-a", TOPIC_MULTI_A, 500)
                 .withArgs("--max-messages", String.valueOf(MESSAGES));
             KafkaClientToolContainer producerB = VerifiableClientUtils.verifiableProducer(cluster, "verifiable-producer-b", TOPIC_MULTI_B, 500)
                 .withArgs("--max-messages", String.valueOf(MESSAGES));
             VerifiableShareConsumerGroup consumerA = new VerifiableShareConsumerGroup(cluster, "share-consumer-a", 1, TOPIC_MULTI_A, GROUP)
                 .acknowledgementMode("sync").ackPattern("reject");
             VerifiableShareConsumerGroup consumerB = new VerifiableShareConsumerGroup(cluster, "share-consumer-b", 1, TOPIC_MULTI_B, GROUP)
                 .acknowledgementMode("sync").ackPattern("reject")) {
            producerA.start();
            producerB.start();
            VerifiableClientUtils.awaitAckedTotal(producerA, MESSAGES, TIMEOUT);
            VerifiableClientUtils.awaitAckedTotal(producerB, MESSAGES, TIMEOUT);
            consumerA.start();
            consumerB.start();
            consumerA.awaitMembers(1, TIMEOUT);
            consumerB.awaitMembers(1, TIMEOUT);
            WaitUtils.waitFor(() -> consumerA.totalRejected() >= MESSAGES, TIMEOUT, "every record on topic A to be rejected");
            WaitUtils.waitFor(() -> consumerB.totalRejected() >= MESSAGES, TIMEOUT, "every record on topic B to be rejected");
            producerA.terminate(TIMEOUT);
            producerB.terminate(TIMEOUT);
            consumerA.stopAll();
            consumerB.stopAll();
            dlqA = ShareGroupDlqUtils.dlqCountsBySourcePartition(producerA, offset -> true);
            dlqB = ShareGroupDlqUtils.dlqCountsBySourcePartition(producerB, offset -> true);
        }

        List<Map<String, Object>> dlqRecords = ShareGroupDlqUtils.readDlqTopic(cluster, dlqTopic, GROUP, 2 * MESSAGES, TIMEOUT);
        assertEquals(2 * MESSAGES, dlqRecords.size(), "Records in the DLQ topic");
        ShareGroupDlqUtils.assertDlqPartitionCounts(cluster, dlqTopic, ShareGroupDlqUtils.expectedDlqPartitionCounts(dlqPartitions, dlqA, dlqB));
    }

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 1)
    @Timeout(900)
    void testMultiTopicDlqRelease(ClusterInstance cluster) throws Exception {
        ShareGroupDlqUtils.enableDeadLetterQueues(cluster);
        String dlqTopic = "dlq.release-multi-topic";
        int dlqPartitions = 3;
        cluster.createTopic(TOPIC_MULTI_A, 3, REPLICATION_FACTOR);
        cluster.createTopic(TOPIC_MULTI_B, 2, REPLICATION_FACTOR);
        ShareGroupDlqUtils.createDlqTopic(cluster, dlqTopic, dlqPartitions, REPLICATION_FACTOR);
        ShareGroupDlqUtils.setDlqGroupConfig(cluster, GROUP, dlqTopic, null);
        ShareGroupDlqUtils.setDeliveryCountLimit(cluster, GROUP, DELIVERY_COUNT_LIMIT);
        try (KafkaClientToolContainer producerA = VerifiableClientUtils.verifiableProducer(cluster, "verifiable-producer-a", TOPIC_MULTI_A, 500)
                 .withArgs("--max-messages", String.valueOf(MESSAGES));
             KafkaClientToolContainer producerB = VerifiableClientUtils.verifiableProducer(cluster, "verifiable-producer-b", TOPIC_MULTI_B, 500)
                 .withArgs("--max-messages", String.valueOf(MESSAGES));
             VerifiableShareConsumerGroup consumerA = new VerifiableShareConsumerGroup(cluster, "share-consumer-a", 1, TOPIC_MULTI_A, GROUP)
                 .acknowledgementMode("sync").ackPattern("release");
             VerifiableShareConsumerGroup consumerB = new VerifiableShareConsumerGroup(cluster, "share-consumer-b", 1, TOPIC_MULTI_B, GROUP)
                 .acknowledgementMode("sync").ackPattern("release")) {
            producerA.start();
            producerB.start();
            VerifiableClientUtils.awaitAckedTotal(producerA, MESSAGES, TIMEOUT);
            VerifiableClientUtils.awaitAckedTotal(producerB, MESSAGES, TIMEOUT);
            consumerA.start();
            consumerB.start();
            consumerA.awaitMembers(1, TIMEOUT);
            consumerB.awaitMembers(1, TIMEOUT);
            producerA.terminate(TIMEOUT);
            producerB.terminate(TIMEOUT);

            List<Map<String, Object>> dlqRecords = ShareGroupDlqUtils.readDlqTopic(cluster, dlqTopic, GROUP, 2 * MESSAGES,
                TIMEOUT.multipliedBy(2));
            assertEquals(2 * MESSAGES, dlqRecords.size(), "Records in the DLQ topic");
            ShareGroupDlqUtils.assertDlqPartitionCounts(cluster, dlqTopic, ShareGroupDlqUtils.expectedDlqPartitionCounts(dlqPartitions,
                ShareGroupDlqUtils.dlqCountsBySourcePartition(producerA, offset -> true),
                ShareGroupDlqUtils.dlqCountsBySourcePartition(producerB, offset -> true)));
            consumerA.stopAll();
            consumerB.stopAll();
        }
    }
}
