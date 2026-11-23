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

import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.ClusterSystemTests;
import org.apache.kafka.common.test.api.Param;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.systemtests.utils.VerifiableClientUtils;
import org.apache.kafka.systemtests.utils.VerifiableConsumerGroup;
import org.apache.kafka.systemtests.utils.WaitUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * Port of ducktape's {@code OffsetValidationTest} and {@code AssignmentValidationTest}
 * (tests/kafkatest/tests/client/consumer_test.py): a group of three verifiable consumers on a
 * 2-broker cluster with one controller, while a verifiable producer writes at 500 records/s.
 * Members and brokers are bounced, killed and fenced, and the group's delivery, commits and
 * rebalances are checked by {@link VerifiableConsumerGroup}, the port of ducktape's
 * VerifiableConsumer event handlers.
 *
 * <p>Same matrices as the original, over the classic and consumer group protocols. ducktape's
 * {@code enable_assignment_batching=False} rows (KIP-1263) are the configurations with the
 * {@code assignmentBatching=false} parameter, whose brokers set the group assignment intervals to
 * 0; a broker without KIP-1263 ignores those properties.
 */
class ConsumerGroupST {
    private static final String TOPIC = "test_topic";
    private static final String GROUP = "test_group_id";
    private static final int CONSUMERS = 3;
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private static final Duration STABILIZE_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration PRODUCE_TIMEOUT = Duration.ofSeconds(30);

    @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1,
        parameters = @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"}))
    @Timeout(1200)
    void testBrokerRollingBounce(ClusterInstance cluster, @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 2);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC, 500);
             VerifiableConsumerGroup consumers = new VerifiableConsumerGroup(cluster, "consumer", CONSUMERS, TOPIC, GROUP).groupProtocol(groupProtocol).clientConfig("metadata.recovery.strategy", "none")) {
            producer.start();
            VerifiableClientUtils.awaitAcked(producer, 1000, PRODUCE_TIMEOUT);
            consumers.start();
            consumers.awaitAllMembers();
            consumers.awaitStabilized(1, STABILIZE_TIMEOUT);
            int rebalances = consumers.numRebalances();

            consumers.rollingBounceBrokers(5);

            assertEquals(0, consumers.numRebalances() - rebalances, "Broker rolling bounce caused unexpected group rebalances");
            consumers.stopAll();
            assertEquals(consumers.totalConsumed(), consumers.position(PARTITION), "Total consumed records did not match the consumed position");
        }
    }

    @ClusterSystemTests(value = {
        @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1, parameters = {
            @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"}),
            @ClusterParameter(name = "assignmentBatching", values = "true")}),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.consumer.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.streams.assignment.interval.ms", value = "0")
            },
            parameters = {
                @ClusterParameter(name = "groupProtocol", values = "consumer"),
                @ClusterParameter(name = "assignmentBatching", values = "false")
            })
    }, parameters = @ClusterParameter(name = "bounceMode", values = {"all", "rolling"}))
    @Timeout(1800)
    void testConsumerBounce(ClusterInstance cluster, @Param("groupProtocol") String groupProtocol,
                            @Param("bounceMode") String bounceMode) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 2);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC, 500);
             VerifiableConsumerGroup consumers = new VerifiableConsumerGroup(cluster, "consumer", CONSUMERS, TOPIC, GROUP).groupProtocol(groupProtocol)) {
            producer.start();
            VerifiableClientUtils.awaitAcked(producer, 1000, PRODUCE_TIMEOUT);
            consumers.start();
            consumers.awaitAllMembers();

            if ("all".equals(bounceMode)) {
                consumers.bounceAll(0, 5, true);
            } else {
                consumers.rollingBounce(0, 5, true);
            }

            consumers.stopAll();
            assertEquals(consumers.totalConsumed(), consumers.position(PARTITION), "Total consumed records did not match the consumed position");
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1, parameters = {
        @ClusterParameter(name = "staticMembership", values = {"true", "false"}),
        @ClusterParameter(name = "bounceMode", values = {"all", "rolling"})})
    @Timeout(1800)
    void testStaticConsumerBounceWithEagerAssignment(ClusterInstance cluster, @Param("staticMembership") boolean staticMembership,
                                                     @Param("bounceMode") String bounceMode) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 2);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC, 500);
             VerifiableConsumerGroup consumers = new VerifiableConsumerGroup(cluster, "consumer", CONSUMERS, TOPIC, GROUP).groupProtocol(VerifiableConsumerGroup.CLASSIC)
                 .staticMembership(staticMembership)) {
            producer.start();
            VerifiableClientUtils.awaitAcked(producer, 1000, PRODUCE_TIMEOUT);
            consumers.start();
            consumers.awaitAllMembers();
            int revokesBefore = consumers.numRevokesForAlive(1);

            if ("all".equals(bounceMode)) {
                consumers.bounceAll(1, 5, true);
            } else {
                consumers.rollingBounce(1, 5, true);
            }

            int revokes = consumers.numRevokesForAlive(1) - revokesBefore;
            if (staticMembership) {
                assertEquals(0, revokes, "Bouncing static members revoked the partitions of the member kept alive");
            } else {
                assertNotEquals(0, revokes, "Bouncing dynamic members with eager assignment did not revoke anything");
            }
            consumers.stopAll();
            assertEquals(consumers.totalConsumed(), consumers.position(PARTITION), "Total consumed records did not match the consumed position");
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1, parameters = {
        @ClusterParameter(name = "bounceMode", values = {"all", "rolling"}),
        @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"})})
    @Timeout(1200)
    void testStaticConsumerPersistedAfterRejoin(ClusterInstance cluster, @Param("bounceMode") String bounceMode,
                                                @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 2);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC, 500);
             VerifiableConsumerGroup consumers = new VerifiableConsumerGroup(cluster, "consumer", CONSUMERS, TOPIC, GROUP).groupProtocol(groupProtocol).staticMembership(true)) {
            producer.start();
            VerifiableClientUtils.awaitAcked(producer, 1000, PRODUCE_TIMEOUT);
            consumers.start();
            consumers.awaitAllMembers();

            if ("all".equals(bounceMode)) {
                consumers.bounceAll(0, 1, true);
            } else {
                consumers.rollingBounce(0, 1, true);
            }
            consumers.rollingBounceBrokers(1);
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1, parameters = {
        @ClusterParameter(name = "conflictConsumers", values = {"1", "2"}),
        @ClusterParameter(name = "fencingStage", values = {"stable", "all"}),
        @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"})})
    @Timeout(1200)
    void testFencingStaticConsumer(ClusterInstance cluster, @Param("conflictConsumers") int conflictConsumers,
                                   @Param("fencingStage") String fencingStage, @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 2);
        try (KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC, 500);
             VerifiableConsumerGroup consumers = new VerifiableConsumerGroup(cluster, "consumer", CONSUMERS, TOPIC, GROUP).groupProtocol(groupProtocol).staticMembership(true);
             VerifiableConsumerGroup conflicting = new VerifiableConsumerGroup(cluster, "conflict-consumer", conflictConsumers, TOPIC, GROUP)
                 .groupProtocol(groupProtocol).staticMembership(true)) {
            producer.start();
            VerifiableClientUtils.awaitAcked(producer, 1000, Duration.ofSeconds(120));

            if ("stable".equals(fencingStage)) {
                consumers.start();
                consumers.awaitMembers(CONSUMERS);
                consumers.awaitStabilized(1, Duration.ofSeconds(120));
                int rebalances = consumers.numRebalances();
                conflicting.start();

                if (VerifiableConsumerGroup.CLASSIC.equals(groupProtocol)) {
                    // The classic coordinator lets the newcomers in and fences the old members.
                    conflicting.awaitMembers(conflictConsumers);
                    consumers.awaitMembers(CONSUMERS - conflictConsumers);
                    WaitUtils.waitFor(() -> consumers.deadMembers() == conflictConsumers, Duration.ofSeconds(10),
                        "the fenced consumers to stop");
                } else {
                    // The consumer protocol rejects the newcomers instead.
                    WaitUtils.waitFor(() -> conflicting.shutdownCompleteMembers() == conflictConsumers
                        && conflicting.deadMembers() == conflictConsumers, Duration.ofSeconds(60), "the conflicting consumers to be fenced");
                    consumers.awaitConsumed(1);
                    assertEquals(rebalances, consumers.numRebalances(), "Static members joining with an instance id in use caused a rebalance");
                    assertEquals(CONSUMERS, consumers.joinedMembers(), "Not every original member stayed in the group");
                    assertEquals(0, conflicting.joinedMembers(), "A conflicting member joined the group");

                    consumers.stopAll();
                    WaitUtils.waitFor(() -> consumers.deadMembers() == CONSUMERS, Duration.ofSeconds(60), "the consumers to shut down");
                    WaitUtils.waitFor(() -> consumers.groupState().filter(GroupState.EMPTY::equals).isPresent(), Duration.ofSeconds(60),
                        "the consumers to be removed from the group");
                    conflicting.start();
                    conflicting.awaitMembers(conflictConsumers);
                }
            } else {
                consumers.start();
                conflicting.start();
                WaitUtils.waitFor(() -> consumers.joinedMembers() + conflicting.joinedMembers() == CONSUMERS, Duration.ofSeconds(60),
                    CONSUMERS + " joined members across both groups");
                WaitUtils.waitFor(() -> consumers.deadMembers() + conflicting.deadMembers() == conflictConsumers, Duration.ofSeconds(60),
                    conflictConsumers + " fenced members across both groups");
            }
        }
    }

    @ClusterSystemTests(value = {
        @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1, parameters = {
            @ClusterParameter(name = "enableAutocommit", values = {"true", "false"}),
            @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"}),
            @ClusterParameter(name = "assignmentBatching", values = "true")}),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.consumer.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.streams.assignment.interval.ms", value = "0")
            },
            parameters = {
                @ClusterParameter(name = "enableAutocommit", values = "true"),
                @ClusterParameter(name = "groupProtocol", values = "consumer"),
                @ClusterParameter(name = "assignmentBatching", values = "false")
            })
    })
    @Timeout(1200)
    void testConsumerFailure(ClusterInstance cluster, @Param("enableAutocommit") boolean enableAutocommit,
                             @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 2);
        try (VerifiableConsumerGroup consumers = new VerifiableConsumerGroup(cluster, "consumer", CONSUMERS, TOPIC, GROUP).groupProtocol(groupProtocol).enableAutocommit(enableAutocommit);
             KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC, 500)) {
            consumers.start();
            consumers.awaitAllMembers();
            consumers.awaitStabilized(1, STABILIZE_TIMEOUT);
            int owner = consumers.owner(PARTITION).orElseThrow();
            producer.start();
            VerifiableClientUtils.awaitAcked(producer, 1000, PRODUCE_TIMEOUT);

            consumers.stopMember(owner, true);
            WaitUtils.waitFor(() -> consumers.joinedMembers() == CONSUMERS - 1 && consumers.owner(PARTITION).isPresent(),
                Duration.ofSeconds(60), "the partition to move to another member");
            consumers.awaitConsumed(1000);

            consumers.stopAll();
            assertEquals(consumers.totalConsumed(), consumers.position(PARTITION), "Total consumed records did not match the consumed position");
            if (!enableAutocommit) {
                assertEquals(consumers.position(PARTITION), consumers.lastCommit(PARTITION),
                    "Last committed offset did not match the last consumed position");
            }
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1, parameters = {
        @ClusterParameter(name = "cleanShutdown", values = {"true", "false"}),
        @ClusterParameter(name = "enableAutocommit", values = {"true", "false"}),
        @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"})})
    @Timeout(1200)
    void testBrokerFailure(ClusterInstance cluster, @Param("cleanShutdown") boolean cleanShutdown,
                           @Param("enableAutocommit") boolean enableAutocommit, @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 2);
        try (VerifiableConsumerGroup consumers = new VerifiableConsumerGroup(cluster, "consumer", CONSUMERS, TOPIC, GROUP).groupProtocol(groupProtocol).enableAutocommit(enableAutocommit);
             KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC, 500)) {
            producer.start();
            consumers.start();
            consumers.awaitAllMembers();
            consumers.awaitStabilized(1, STABILIZE_TIMEOUT);
            int rebalances = consumers.numRebalances();

            ContainerClusterInstance containerCluster = (ContainerClusterInstance) cluster;
            int broker = containerCluster.brokerIds().stream().min(Integer::compare).orElseThrow();
            if (cleanShutdown) {
                containerCluster.shutdownBroker(broker);
            } else {
                containerCluster.killBroker(broker);
            }
            consumers.awaitConsumed(1000);

            assertEquals(rebalances, consumers.numRebalances(), "Broker failure caused a rebalance");
            consumers.stopAll();
            assertEquals(consumers.totalConsumed(), consumers.position(PARTITION), "Total consumed records did not match the consumed position");
            if (!enableAutocommit) {
                assertEquals(consumers.position(PARTITION), consumers.lastCommit(PARTITION),
                    "Last committed offset did not match the last consumed position");
            }
        }
    }

    @ClusterSystemTests(value = {
        @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1, parameters = {
            @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"}),
            @ClusterParameter(name = "assignmentBatching", values = "true")}),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.consumer.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.streams.assignment.interval.ms", value = "0")
            },
            parameters = {
                @ClusterParameter(name = "groupProtocol", values = "consumer"),
                @ClusterParameter(name = "assignmentBatching", values = "false")
            })
    })
    @Timeout(1200)
    void testGroupConsumption(ClusterInstance cluster, @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 2);
        try (VerifiableConsumerGroup consumers = new VerifiableConsumerGroup(cluster, "consumer", CONSUMERS, TOPIC, GROUP).groupProtocol(groupProtocol);
             KafkaClientToolContainer producer = VerifiableClientUtils.verifiableProducer(cluster, TOPIC, 500)) {
            producer.start();
            for (int started = 1; started <= CONSUMERS; started++) {
                consumers.startMember(started);
                consumers.awaitMembers(started);
                consumers.awaitConsumed(1);
            }
            for (int stopped = 1; stopped <= CONSUMERS; stopped++) {
                consumers.stopMember(stopped, true);
                if (stopped < CONSUMERS) {
                    consumers.awaitMembers(CONSUMERS - stopped);
                    consumers.awaitConsumed(1);
                }
            }

            assertEquals(consumers.totalConsumed(), consumers.position(PARTITION), "Total consumed records did not match the consumed position");
            assertEquals(consumers.position(PARTITION), consumers.lastCommit(PARTITION),
                "Last committed offset did not match the last consumed position");
        }
    }

    /** ducktape's {@code AssignmentValidationTest}: 6 partitions, no producer. */
    @ClusterSystemTests(value = {
        @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1, parameters = {
            @ClusterParameter(name = "groupProtocol", values = "classic"),
            @ClusterParameter(name = "assignor", values = {
                "org.apache.kafka.clients.consumer.RangeAssignor",
                "org.apache.kafka.clients.consumer.RoundRobinAssignor",
                "org.apache.kafka.clients.consumer.StickyAssignor",
                "org.apache.kafka.clients.consumer.CooperativeStickyAssignor"})}),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1, parameters = {
            @ClusterParameter(name = "groupProtocol", values = "consumer"),
            @ClusterParameter(name = "assignor", values = {"range", "uniform"}),
            @ClusterParameter(name = "assignmentBatching", values = "true")}),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 2, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.consumer.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.streams.assignment.interval.ms", value = "0")
            },
            parameters = {
                @ClusterParameter(name = "groupProtocol", values = "consumer"),
                @ClusterParameter(name = "assignor", values = {"range", "uniform"}),
                @ClusterParameter(name = "assignmentBatching", values = "false")
            })
    })
    @Timeout(1200)
    void testValidAssignment(ClusterInstance cluster, @Param("groupProtocol") String groupProtocol,
                             @Param("assignor") String assignor) throws Exception {
        int partitions = 6;
        cluster.createTopic(TOPIC, partitions, (short) 1);
        VerifiableConsumerGroup group = new VerifiableConsumerGroup(cluster, "consumer", CONSUMERS, TOPIC, GROUP).groupProtocol(groupProtocol);
        if (VerifiableConsumerGroup.CLASSIC.equals(groupProtocol)) {
            group.assignmentStrategy(assignor);
        } else {
            group.remoteAssignor(assignor);
        }
        try (VerifiableConsumerGroup consumers = group) {
            for (int started = 1; started <= CONSUMERS; started++) {
                consumers.startMember(started);
                consumers.awaitMembers(started);
                int members = started;
                WaitUtils.waitFor(() -> consumers.validAssignment(partitions), Duration.ofSeconds(30),
                    "a valid assignment of " + partitions + " partitions with " + members + " members");
            }
        }
    }
}
