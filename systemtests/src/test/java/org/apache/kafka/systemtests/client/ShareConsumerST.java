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
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.ClusterSystemTests;
import org.apache.kafka.common.test.api.Param;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.systemtests.utils.BrokerFailureUtils;
import org.apache.kafka.systemtests.utils.VerifiableClientUtils;
import org.apache.kafka.systemtests.utils.VerifiableShareConsumerGroup;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;

import static org.apache.kafka.systemtests.utils.VerifiableShareConsumerGroup.DEFAULT_TIMEOUT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Port of ducktape's {@code ShareConsumerTest} (tests/kafkatest/tests/client/share_consumer_test.py):
 * a share group of three verifiable share consumers on 3 brokers and one controller, consuming
 * while a verifiable producer writes, and while brokers or the consumers themselves are bounced
 * or fail. Every record the producer got acknowledged must have been consumed at least once.
 *
 * <p>Same matrices as the original. ducktape's {@code enable_assignment_batching=False} rows
 * (KIP-1263) are the configurations with the {@code assignmentBatching=false} parameter, whose
 * brokers set the group assignment intervals to 0; a broker without KIP-1263 ignores those
 * properties. The share-group state topic accepts writes with one in-sync replica (the runtime default, as in ducktape),
 * so the group keeps working with two of the three brokers down. The dead-letter queue tests
 * (share_consumer_dlq_test.py) need share.version 2, which no release has yet.
 */
class ShareConsumerST {
    private static final String TOPIC1 = "test_topic1";
    private static final String TOPIC2 = "test_topic2";
    private static final int TOPIC2_PARTITIONS = 3;
    private static final short TOPIC2_REPLICATION_FACTOR = 3;
    private static final String GROUP = "test_group_id";
    private static final int CONSUMERS = 3;
    private static final Duration PRODUCER_STOP_GRACE = Duration.ofSeconds(30);

    @ClusterSystemTests({
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            parameters = @ClusterParameter(name = "assignmentBatching", values = "true")),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.consumer.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.streams.assignment.interval.ms", value = "0")
            },
            parameters = @ClusterParameter(name = "assignmentBatching", values = "false"))
    })
    @Timeout(1200)
    void testShareSingleTopicPartition(ClusterInstance cluster) throws Exception {
        int messages = 100_000;
        cluster.createTopic(TOPIC1, 1, (short) 1);
        VerifiableShareConsumerGroup.setOffsetResetEarliest(cluster, GROUP);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC1, 500)
                 .withArgs("--max-messages", String.valueOf(messages));
             VerifiableShareConsumerGroup consumers = new VerifiableShareConsumerGroup(cluster, "share-consumer", CONSUMERS, TOPIC1, GROUP)) {
            VerifiableClientUtils.AckTracker acks = VerifiableClientUtils.trackAcks(producer);
            producer.start();
            consumers.start();
            consumers.awaitMembers(CONSUMERS, DEFAULT_TIMEOUT);
            consumers.awaitAcknowledged(messages, DEFAULT_TIMEOUT);

            producer.waitForExit(PRODUCER_STOP_GRACE);
            long acked = acks.finalAcked(PRODUCER_STOP_GRACE);
            assertTrue(consumers.totalConsumed() >= acked, consumers.totalConsumed() + " records consumed, fewer than the " + acked + " acked");
            assertEquals(acked, consumers.totalAcknowledgedSuccessfully(), "Records acknowledged by the group");
            for (int idx = 1; idx <= CONSUMERS; idx++) {
                assertTrue(consumers.consumedBy(idx) > 0, "Share consumer " + idx + " consumed nothing");
                assertTrue(consumers.acknowledgedSuccessfullyBy(idx) > 0, "Share consumer " + idx + " acknowledged nothing");
            }
            consumers.stopAll();
        }
    }

    @ClusterSystemTests({
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            parameters = @ClusterParameter(name = "assignmentBatching", values = "true")),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.consumer.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.streams.assignment.interval.ms", value = "0")
            },
            parameters = @ClusterParameter(name = "assignmentBatching", values = "false"))
    })
    @Timeout(1200)
    void testShareMultiplePartitions(ClusterInstance cluster) throws Exception {
        int messages = 1_000_000;
        cluster.createTopic(TOPIC2, TOPIC2_PARTITIONS, TOPIC2_REPLICATION_FACTOR);
        VerifiableShareConsumerGroup.setOffsetResetEarliest(cluster, GROUP);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC2, 5000)
                 .withArgs("--max-messages", String.valueOf(messages));
             VerifiableShareConsumerGroup consumers = new VerifiableShareConsumerGroup(cluster, "share-consumer", CONSUMERS, TOPIC2, GROUP)) {
            VerifiableClientUtils.AckTracker acks = VerifiableClientUtils.trackAcks(producer);
            producer.start();
            consumers.start();
            consumers.awaitMembers(CONSUMERS, DEFAULT_TIMEOUT);
            consumers.awaitAcknowledged(messages, DEFAULT_TIMEOUT);

            producer.waitForExit(PRODUCER_STOP_GRACE);
            long acked = acks.finalAcked(PRODUCER_STOP_GRACE);
            assertTrue(consumers.totalConsumed() >= acked, consumers.totalConsumed() + " records consumed, fewer than the " + acked + " acked");
            assertEquals(acked, consumers.totalAcknowledgedSuccessfully(), "Records acknowledged by the group");
            for (int idx = 1; idx <= CONSUMERS; idx++) {
                assertTrue(consumers.consumedBy(idx) > 0, "Share consumer " + idx + " consumed nothing");
                assertTrue(consumers.acknowledgedSuccessfullyBy(idx) > 0, "Share consumer " + idx + " acknowledged nothing");
            }
            consumers.stopAll();
        }
    }

    @ClusterSystemTests(value = {
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            parameters = @ClusterParameter(name = "assignmentBatching", values = "true")),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.consumer.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.streams.assignment.interval.ms", value = "0")
            },
            parameters = @ClusterParameter(name = "assignmentBatching", values = "false"))
    }, parameters = @ClusterParameter(name = "cleanShutdown", values = {"true", "false"}))
    @Timeout(1800)
    void testBrokerRollingBounce(ClusterInstance cluster, @Param("cleanShutdown") boolean cleanShutdown) throws Exception {
        cluster.createTopic(TOPIC2, TOPIC2_PARTITIONS, TOPIC2_REPLICATION_FACTOR);
        VerifiableShareConsumerGroup.setOffsetResetEarliest(cluster, GROUP);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC2, 500);
             VerifiableShareConsumerGroup consumers = new VerifiableShareConsumerGroup(cluster, "share-consumer", CONSUMERS, TOPIC2, GROUP)) {
            VerifiableClientUtils.AckTracker acks = VerifiableClientUtils.trackAcks(producer);
            producer.start();
            VerifiableClientUtils.awaitAcked(producer, 1000, DEFAULT_TIMEOUT);
            consumers.start();
            consumers.awaitMembers(CONSUMERS, DEFAULT_TIMEOUT);
            consumers.awaitConsumed(1, DEFAULT_TIMEOUT);

            BrokerFailureUtils.rollingRestartBrokers(cluster, TOPIC2, TOPIC2_PARTITIONS, TOPIC2_REPLICATION_FACTOR, cleanShutdown);

            consumers.awaitConsumed(1000, DEFAULT_TIMEOUT);
            producer.terminate(PRODUCER_STOP_GRACE);
            long acked = acks.finalAcked(PRODUCER_STOP_GRACE);
            consumers.awaitUniqueConsumed(acked, DEFAULT_TIMEOUT);
            consumers.stopAll();
        }
    }

    @ClusterSystemTests(value = {
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            parameters = @ClusterParameter(name = "assignmentBatching", values = "true")),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.consumer.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.streams.assignment.interval.ms", value = "0")
            },
            parameters = @ClusterParameter(name = "assignmentBatching", values = "false"))
    }, parameters = {
        @ClusterParameter(name = "cleanShutdown", values = {"true", "false"}),
        @ClusterParameter(name = "failedBrokers", values = {"1", "2"})
    })
    @Timeout(1800)
    void testBrokerFailure(ClusterInstance cluster, @Param("cleanShutdown") boolean cleanShutdown,
                           @Param("failedBrokers") int failedBrokers) throws Exception {
        cluster.createTopic(TOPIC2, TOPIC2_PARTITIONS, TOPIC2_REPLICATION_FACTOR);
        VerifiableShareConsumerGroup.setOffsetResetEarliest(cluster, GROUP);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC2, 500);
             VerifiableShareConsumerGroup consumers = new VerifiableShareConsumerGroup(cluster, "share-consumer", CONSUMERS, TOPIC2, GROUP)) {
            VerifiableClientUtils.AckTracker acks = VerifiableClientUtils.trackAcks(producer);
            producer.start();
            VerifiableClientUtils.awaitAcked(producer, 1000, DEFAULT_TIMEOUT);
            consumers.start();
            consumers.awaitMembers(CONSUMERS, DEFAULT_TIMEOUT);

            BrokerFailureUtils.failBrokers(cluster, TOPIC2, TOPIC2_PARTITIONS, TOPIC2_REPLICATION_FACTOR, failedBrokers, cleanShutdown);

            consumers.awaitConsumed(1000, DEFAULT_TIMEOUT);
            producer.terminate(PRODUCER_STOP_GRACE);
            long acked = acks.finalAcked(PRODUCER_STOP_GRACE);
            consumers.awaitUniqueConsumed(acked, DEFAULT_TIMEOUT);
            consumers.stopAll();
        }
    }

    @ClusterSystemTests(value = {
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            parameters = @ClusterParameter(name = "assignmentBatching", values = "true")),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.consumer.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.streams.assignment.interval.ms", value = "0")
            },
            parameters = @ClusterParameter(name = "assignmentBatching", values = "false"))
    }, parameters = {
        @ClusterParameter(name = "cleanShutdown", values = {"true", "false"}),
        @ClusterParameter(name = "bounceMode", values = {"all", "rolling"})
    })
    @Timeout(2400)
    void testShareConsumerBounce(ClusterInstance cluster, @Param("cleanShutdown") boolean cleanShutdown,
                                 @Param("bounceMode") String bounceMode) throws Exception {
        cluster.createTopic(TOPIC2, TOPIC2_PARTITIONS, TOPIC2_REPLICATION_FACTOR);
        VerifiableShareConsumerGroup.setOffsetResetEarliest(cluster, GROUP);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC2, 500);
             VerifiableShareConsumerGroup consumers = new VerifiableShareConsumerGroup(cluster, "share-consumer", CONSUMERS, TOPIC2, GROUP)) {
            VerifiableClientUtils.AckTracker acks = VerifiableClientUtils.trackAcks(producer);
            producer.start();
            VerifiableClientUtils.awaitAcked(producer, 1000, DEFAULT_TIMEOUT);
            consumers.start();
            consumers.awaitMembers(CONSUMERS, DEFAULT_TIMEOUT);

            if ("all".equals(bounceMode)) {
                consumers.bounceAll(5, cleanShutdown, DEFAULT_TIMEOUT);
            } else {
                consumers.rollingBounce(5, cleanShutdown, DEFAULT_TIMEOUT);
            }

            producer.terminate(PRODUCER_STOP_GRACE);
            long acked = acks.finalAcked(PRODUCER_STOP_GRACE);
            consumers.awaitUniqueConsumed(acked, DEFAULT_TIMEOUT);
            consumers.stopAll();
        }
    }

    @ClusterSystemTests(value = {
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            parameters = @ClusterParameter(name = "assignmentBatching", values = "true")),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.consumer.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.streams.assignment.interval.ms", value = "0")
            },
            parameters = @ClusterParameter(name = "assignmentBatching", values = "false"))
    }, parameters = {
        @ClusterParameter(name = "cleanShutdown", values = {"true", "false"}),
        @ClusterParameter(name = "failedConsumers", values = {"1", "2"})
    })
    @Timeout(1800)
    void testShareConsumerFailure(ClusterInstance cluster, @Param("cleanShutdown") boolean cleanShutdown,
                                  @Param("failedConsumers") int failedConsumers) throws Exception {
        cluster.createTopic(TOPIC2, TOPIC2_PARTITIONS, TOPIC2_REPLICATION_FACTOR);
        VerifiableShareConsumerGroup.setOffsetResetEarliest(cluster, GROUP);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC2, 500);
             VerifiableShareConsumerGroup consumers = new VerifiableShareConsumerGroup(cluster, "share-consumer", CONSUMERS, TOPIC2, GROUP)) {
            VerifiableClientUtils.AckTracker acks = VerifiableClientUtils.trackAcks(producer);
            producer.start();
            VerifiableClientUtils.awaitAcked(producer, 1000, DEFAULT_TIMEOUT);
            consumers.start();
            consumers.awaitMembers(CONSUMERS, DEFAULT_TIMEOUT);

            consumers.failMembers(failedConsumers, cleanShutdown, DEFAULT_TIMEOUT);

            consumers.awaitConsumed(1000, DEFAULT_TIMEOUT);
            producer.terminate(PRODUCER_STOP_GRACE);
            long acked = acks.finalAcked(PRODUCER_STOP_GRACE);
            consumers.awaitUniqueConsumed(acked, DEFAULT_TIMEOUT);
            consumers.stopAll();
        }
    }
}
