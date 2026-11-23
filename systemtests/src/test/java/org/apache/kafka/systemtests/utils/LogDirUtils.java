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
import org.apache.kafka.clients.admin.DescribeReplicaLogDirsResult.ReplicaLogDirInfo;
import org.apache.kafka.common.TopicPartitionReplica;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.container.ContainerClusterInstance;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Log directory placement and failure, for brokers created with {@code disksPerBroker > 1}: the
 * pieces of ducktape's log_dir_failure_test.
 */
public final class LogDirUtils {
    private static final Duration MOVE_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration FAILOVER_TIMEOUT = Duration.ofSeconds(60);

    private LogDirUtils() {
    }

    /**
     * Moves every replica of a partition to log directory {@code dirIndex} of its broker and waits
     * until the move is done. ducktape relies on where Kafka happens to place partitions; here the
     * test states it.
     */
    public static void moveReplicas(ClusterInstance cluster, String topic, int partition, int dirIndex) throws InterruptedException {
        String dir = ((ContainerClusterInstance) cluster).logDirs().get(dirIndex);
        List<TopicPartitionReplica> replicas = BrokerFailureUtils.partitionReplicas(cluster, topic, partition).stream()
            .map(brokerId -> new TopicPartitionReplica(topic, partition, brokerId))
            .collect(Collectors.toList());
        try (Admin admin = cluster.admin()) {
            admin.alterReplicaLogDirs(replicas.stream().collect(Collectors.toMap(Function.identity(), replica -> dir))).all().get();
        } catch (ExecutionException e) {
            throw new RuntimeException("Could not move " + topic + "-" + partition + " to " + dir, e.getCause());
        }
        WaitUtils.waitFor(() -> {
            try (Admin admin = cluster.admin()) {
                Map<TopicPartitionReplica, ReplicaLogDirInfo> info = admin.describeReplicaLogDirs(replicas).all().get();
                return info.values().stream().allMatch(i -> dir.equals(i.getCurrentReplicaLogDir()) && i.getFutureReplicaLogDir() == null);
            } catch (ExecutionException e) {
                return false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }, MOVE_TIMEOUT, topic + "-" + partition + " to be in " + dir + " on every replica");
    }

    /**
     * Fails log directory {@code dirIndex} of {@code brokerId}, optionally bounces the broker, and
     * waits for what ducktape checks: the broker no longer leads {@code topic}-0 and leaves its ISR,
     * while it stays up.
     */
    public static void failLogDirAndWaitForFailover(ClusterInstance cluster, int brokerId, int dirIndex, String topic,
                                                    boolean bounce) throws InterruptedException {
        ContainerClusterInstance containerCluster = (ContainerClusterInstance) cluster;
        containerCluster.failLogDir(brokerId, dirIndex);
        if (bounce) {
            containerCluster.shutdownBroker(brokerId);
            containerCluster.startBroker(brokerId);
            containerCluster.waitForReadyBrokers();
        }
        WaitUtils.waitFor(() -> {
            try {
                return BrokerFailureUtils.partitionLeader(cluster, topic, 0) != brokerId;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }, FAILOVER_TIMEOUT, "broker " + brokerId + " to give up leadership of " + topic + "-0");
        assertTrue(BrokerFailureUtils.aliveBrokerIds(cluster).contains(brokerId), "Broker " + brokerId + " should still be online");
        WaitUtils.waitFor(() -> !BrokerFailureUtils.partitionIsr(cluster, topic, 0).contains(brokerId), FAILOVER_TIMEOUT,
            "broker " + brokerId + " to leave the ISR of " + topic + "-0");
    }

    /**
     * Shuts down every broker but {@code brokerId} and waits until it is the only in-sync replica
     * of {@code topic}-0, the second half of ducktape's test.
     */
    public static void stopOtherBrokersAndWaitForSoleIsr(ClusterInstance cluster, int brokerId, String topic) throws InterruptedException {
        ContainerClusterInstance containerCluster = (ContainerClusterInstance) cluster;
        for (int other : containerCluster.brokerIds()) {
            if (other != brokerId) {
                containerCluster.shutdownBroker(other);
            }
        }
        BrokerFailureUtils.waitForIsr(cluster, topic, 0, Set.of(brokerId));
    }
}
