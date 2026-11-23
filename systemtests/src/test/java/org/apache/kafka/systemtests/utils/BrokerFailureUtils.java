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
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.common.test.container.KafkaNetworkFaults;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/**
 * Broker failures as ducktape's core tests drive them ({@code clean_shutdown}, {@code hard_shutdown},
 * {@code clean_bounce}, {@code hard_bounce} in replication_test.py), aimed at the leader of a
 * partition, which is re-resolved before every round so a bounce chases the leadership around.
 */
public final class BrokerFailureUtils {
    private static final Logger LOG = LoggerFactory.getLogger(BrokerFailureUtils.class);
    // ducktape's bounces restart the leader five times.
    private static final int BOUNCES = 5;
    private static final Duration LEADER_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration FENCING_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration ISR_TIMEOUT = Duration.ofSeconds(60);

    public enum FailureMode {
        /** SIGTERM to the leader, which stays down. */
        CLEAN_SHUTDOWN,
        /** SIGKILL to the leader, which stays down. */
        HARD_SHUTDOWN,
        /** The leader is stopped with SIGTERM and started again, five times. */
        CLEAN_BOUNCE,
        /** The leader is killed with SIGKILL, fenced by the controller and started again, five times. */
        HARD_BOUNCE
    }

    private BrokerFailureUtils() {
    }

    /** Applies {@code failureMode} to the leader of {@code topic}'s partition 0. */
    public static void failLeader(ClusterInstance cluster, String topic, FailureMode failureMode) throws InterruptedException {
        ContainerClusterInstance containerCluster = (ContainerClusterInstance) cluster;
        switch (failureMode) {
            case CLEAN_SHUTDOWN:
                containerCluster.shutdownBroker(partitionLeader(cluster, topic, 0));
                break;
            case HARD_SHUTDOWN:
                containerCluster.killBroker(partitionLeader(cluster, topic, 0));
                break;
            case CLEAN_BOUNCE:
                for (int i = 0; i < BOUNCES; i++) {
                    int leader = partitionLeader(cluster, topic, 0);
                    containerCluster.shutdownBroker(leader);
                    containerCluster.startBroker(leader);
                    containerCluster.waitForReadyBrokers();
                }
                break;
            case HARD_BOUNCE:
                for (int i = 0; i < BOUNCES; i++) {
                    int leader = partitionLeader(cluster, topic, 0);
                    containerCluster.killBroker(leader);
                    // ducktape sleeps out broker.session.timeout.ms; this waits for its effect.
                    waitForFencedAfterKill(containerCluster, leader);
                    containerCluster.startBroker(leader);
                    containerCluster.waitForReadyBrokers();
                }
                break;
            default:
                throw new IllegalArgumentException("Unknown failure mode " + failureMode);
        }
    }

    /**
     * Restarts every broker in turn, ducktape's {@code bounce_brokers}: cleanly, or killed, fenced
     * and started again; after each, waits until no partition is under-replicated.
     */
    public static void bounceAllBrokers(ClusterInstance cluster, boolean clean) throws InterruptedException {
        ContainerClusterInstance containerCluster = (ContainerClusterInstance) cluster;
        for (int broker : new TreeSet<>(containerCluster.brokerIds())) {
            if (clean) {
                containerCluster.shutdownBroker(broker);
            } else {
                containerCluster.killBroker(broker);
                waitForFencedAfterKill(containerCluster, broker);
            }
            containerCluster.startBroker(broker);
            containerCluster.waitForReadyBrokers();
            waitForNoUnderReplicatedPartitions(cluster);
        }
    }

    /**
     * ducktape's {@code restart_cluster} after a configuration change (e.g. the security rolling
     * upgrade's {@code bounce}): every broker in turn is re-created with the cluster's current
     * listener plan and environment, and after each the cluster has to be fully replicated again,
     * which ducktape approximates with a sleep after each broker.
     */
    public static void rollingRestartWithCurrentConfig(ClusterInstance cluster) throws InterruptedException {
        ContainerClusterInstance containerCluster = (ContainerClusterInstance) cluster;
        for (int broker : new TreeSet<>(containerCluster.brokerIds())) {
            LOG.info("Rolling restart: broker {} with listeners {}", broker, containerCluster.listeners().protocolMapForLog());
            containerCluster.restartBroker(broker);
            containerCluster.waitForReadyBrokers();
            waitForNoUnderReplicatedPartitions(cluster);
        }
    }

    /**
     * share_consumer_test's rolling_bounce_brokers: restarts each broker in turn, cleanly or
     * killed, and after each waits until every partition of {@code topic} has
     * {@code replicationFactor} in-sync replicas again.
     */
    public static void rollingRestartBrokers(ClusterInstance cluster, String topic, int partitions, int replicationFactor,
                                             boolean clean) throws InterruptedException {
        ContainerClusterInstance containerCluster = (ContainerClusterInstance) cluster;
        for (int broker : new TreeSet<>(containerCluster.brokerIds())) {
            if (clean) {
                containerCluster.shutdownBroker(broker);
            } else {
                containerCluster.killBroker(broker);
            }
            containerCluster.startBroker(broker);
            containerCluster.waitForReadyBrokers();
            for (int partition = 0; partition < partitions; partition++) {
                waitForIsrSize(cluster, topic, partition, replicationFactor);
            }
        }
    }

    /**
     * share_consumer_test's fail_brokers: stops the first {@code count} brokers for good, cleanly
     * or killed, waiting after each until {@code topic}'s ISRs have shrunk by one more, then until
     * every partition has a leader.
     */
    public static void failBrokers(ClusterInstance cluster, String topic, int partitions, int replicationFactor, int count,
                                   boolean clean) throws InterruptedException {
        ContainerClusterInstance containerCluster = (ContainerClusterInstance) cluster;
        List<Integer> brokers = new ArrayList<>(new TreeSet<>(containerCluster.brokerIds()));
        for (int i = 0; i < count; i++) {
            if (clean) {
                containerCluster.shutdownBroker(brokers.get(i));
            } else {
                containerCluster.killBroker(brokers.get(i));
            }
            for (int partition = 0; partition < partitions; partition++) {
                waitForIsrSize(cluster, topic, partition, replicationFactor - (i + 1));
            }
        }
        for (int partition = 0; partition < partitions; partition++) {
            partitionLeader(cluster, topic, partition);
        }
    }

    /** Waits until every partition of every topic, internal ones included, has its full ISR. */
    public static void waitForNoUnderReplicatedPartitions(ClusterInstance cluster) throws InterruptedException {
        WaitUtils.waitFor(() -> {
            try (Admin admin = cluster.admin()) {
                Set<String> topics = admin.listTopics(new ListTopicsOptions().listInternal(true)).names().get();
                return admin.describeTopics(topics).allTopicNames().get().values().stream()
                    .flatMap(topic -> topic.partitions().stream())
                    .allMatch(partition -> partition.isr().size() == partition.replicas().size());
            } catch (ExecutionException e) {
                return false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }, ISR_TIMEOUT, "no under-replicated partitions");
    }

    /** The current leader of a partition, waiting for one to be elected if there is none. */
    public static int partitionLeader(ClusterInstance cluster, String topic, int partition) throws InterruptedException {
        int[] leader = {-1};
        WaitUtils.waitFor(() -> {
            try (Admin admin = cluster.admin()) {
                Node node = admin.describeTopics(List.of(topic)).allTopicNames().get()
                    .get(topic).partitions().get(partition).leader();
                leader[0] = node == null || node.isEmpty() ? -1 : node.id();
                return leader[0] >= 0;
            } catch (ExecutionException e) {
                return false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }, LEADER_TIMEOUT, "a leader for " + topic + "-" + partition);
        return leader[0];
    }

    /** A replica of the partition other than its current leader. */
    public static int partitionFollower(ClusterInstance cluster, String topic, int partition) throws InterruptedException {
        int leader = partitionLeader(cluster, topic, partition);
        return partitionReplicas(cluster, topic, partition).stream().filter(id -> id != leader).findFirst()
            .orElseThrow(() -> new IllegalStateException(topic + "-" + partition + " has no follower"));
    }

    /** The replicas assigned to a partition. */
    public static List<Integer> partitionReplicas(ClusterInstance cluster, String topic, int partition) {
        try (Admin admin = cluster.admin()) {
            return admin.describeTopics(List.of(topic)).allTopicNames().get()
                .get(topic).partitions().get(partition).replicas().stream().map(Node::id).collect(Collectors.toList());
        } catch (ExecutionException e) {
            throw new RuntimeException("Could not describe " + topic, e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while describing " + topic, e);
        }
    }

    /** The in-sync replicas of a partition, or an empty set while the metadata cannot be read. */
    public static Set<Integer> partitionIsr(ClusterInstance cluster, String topic, int partition) {
        try (Admin admin = cluster.admin()) {
            return admin.describeTopics(List.of(topic)).allTopicNames().get()
                .get(topic).partitions().get(partition).isr().stream().map(Node::id).collect(Collectors.toSet());
        } catch (ExecutionException e) {
            return Set.of();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Set.of();
        }
    }

    /** Waits until the partition's ISR is exactly {@code expected}. */
    public static void waitForIsr(ClusterInstance cluster, String topic, int partition, Set<Integer> expected) throws InterruptedException {
        WaitUtils.waitFor(() -> partitionIsr(cluster, topic, partition).equals(expected), ISR_TIMEOUT,
            "ISR of " + topic + "-" + partition + " to become " + expected);
    }

    /** Waits until the partition's ISR has {@code size} members. */
    public static void waitForIsrSize(ClusterInstance cluster, String topic, int partition, int size) throws InterruptedException {
        WaitUtils.waitFor(() -> partitionIsr(cluster, topic, partition).size() == size, ISR_TIMEOUT,
            size + " in-sync replicas for " + topic + "-" + partition);
    }

    /** Waits until a broker other than {@code previous} leads the partition, and returns it. */
    public static int waitForNewLeader(ClusterInstance cluster, String topic, int partition, int previous) throws InterruptedException {
        int[] leader = {-1};
        WaitUtils.waitFor(() -> {
            try {
                leader[0] = partitionLeader(cluster, topic, partition);
                return leader[0] != previous;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }, LEADER_TIMEOUT, "a leader of " + topic + "-" + partition + " other than " + previous);
        return leader[0];
    }

    /**
     * After a hard kill, waits until the controller has fenced {@code brokerId}, unless the kill
     * took the KRaft quorum's majority down with it: a combined node that was the only controller
     * (or one of two) leaves nobody to fence it, so it is just started again, as ducktape does
     * after sleeping out the session timeout.
     */
    private static void waitForFencedAfterKill(ContainerClusterInstance cluster, int brokerId) throws InterruptedException {
        Set<Integer> controllers = cluster.controllerIds();
        boolean quorumSurvives = !controllers.contains(brokerId) || controllers.size() - 1 > controllers.size() / 2;
        if (quorumSurvives) {
            waitForFenced(cluster, brokerId);
        }
    }

    /** Waits until the controller has fenced {@code brokerId}. */
    public static void waitForFenced(ClusterInstance cluster, int brokerId) throws InterruptedException {
        WaitUtils.waitFor(() -> !aliveBrokerIds(cluster).contains(brokerId), FENCING_TIMEOUT,
            "the controller to fence broker " + brokerId);
    }

    /** The cluster's network faults, see {@link KafkaNetworkFaults}. */
    public static KafkaNetworkFaults networkFaults(ClusterInstance cluster) {
        return ((ContainerClusterInstance) cluster).networkFaults();
    }

    /** Brokers the controller considers alive: describeCluster leaves fenced brokers out. */
    public static Set<Integer> aliveBrokerIds(ClusterInstance cluster) {
        try (Admin admin = cluster.admin()) {
            return admin.describeCluster().nodes().get().stream().map(Node::id).collect(Collectors.toSet());
        } catch (ExecutionException e) {
            return Set.of(-1);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Set.of(-1);
        }
    }
}
