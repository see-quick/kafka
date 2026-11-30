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
package org.apache.kafka.systemtests.core;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.systemtests.utils.BrokerFailureUtils;
import org.apache.kafka.systemtests.utils.ClientUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The container runtime's network faults acting on replication: latency, a bandwidth limit and
 * cut connections to a leader through Toxiproxy, and a leader partitioned from the cluster network.
 */
class NetworkFaultST {
    private static final String TOPIC = "network-fault-topic";
    private static final short REPLICATION_FACTOR = 3;
    private static final Map<String, String> TOPIC_CONFIG = Map.of("min.insync.replicas", "2");
    private static final int RECORDS = 100;
    private static final Duration LATENCY = Duration.ofSeconds(2);
    private static final long BANDWIDTH_KB_PER_SEC = 100;
    private static final int LARGE_RECORDS = 20;
    private static final int LARGE_RECORD_BYTES = 50 * 1024;

    // An acks=all record is acknowledged only once the followers have fetched it from the leader,
    // and every fetch response from the leader now arrives LATENCY late.
    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1, networkFaults = true)
    @Timeout(300)
    void testLatencyToLeaderDelaysAcks(ClusterInstance cluster) throws Exception {
        cluster.createTopic(TOPIC, 1, REPLICATION_FACTOR, TOPIC_CONFIG);
        int leader = BrokerFailureUtils.partitionLeader(cluster, TOPIC, 0);

        BrokerFailureUtils.networkFaults(cluster).addLatency(leader, LATENCY);
        Duration delayed = ClientUtils.timeAcksAll(cluster, TOPIC, 1, 100);
        assertTrue(delayed.compareTo(LATENCY) >= 0, "acks=all took " + delayed + ", expected at least " + LATENCY);

        BrokerFailureUtils.networkFaults(cluster).clearToxics(leader);
        Duration normal = ClientUtils.timeAcksAll(cluster, TOPIC, 1, 100);
        assertTrue(normal.compareTo(LATENCY) < 0, "acks=all took " + normal + " after the latency was removed");
    }

    // The followers replicate LARGE_RECORDS * LARGE_RECORD_BYTES (1000 KB) at BANDWIDTH_KB_PER_SEC
    // each, so acks=all needs about 10 s; half of that is asserted to leave room for the toxic's
    // burst and the record overhead.
    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1, networkFaults = true)
    @Timeout(300)
    void testBandwidthLimitOnLeaderSlowsReplication(ClusterInstance cluster) throws Exception {
        cluster.createTopic(TOPIC, 1, REPLICATION_FACTOR, TOPIC_CONFIG);
        int leader = BrokerFailureUtils.partitionLeader(cluster, TOPIC, 0);
        var expected = Duration.ofSeconds(LARGE_RECORDS * LARGE_RECORD_BYTES / 1024 / BANDWIDTH_KB_PER_SEC / 2);

        BrokerFailureUtils.networkFaults(cluster).limitBandwidth(leader, BANDWIDTH_KB_PER_SEC);
        Duration limited = ClientUtils.timeAcksAll(cluster, TOPIC, LARGE_RECORDS, LARGE_RECORD_BYTES);
        assertTrue(limited.compareTo(expected) >= 0, "acks=all took " + limited + ", expected at least " + expected);

        BrokerFailureUtils.networkFaults(cluster).clearToxics(leader);
        Duration normal = ClientUtils.timeAcksAll(cluster, TOPIC, LARGE_RECORDS, LARGE_RECORD_BYTES);
        assertTrue(normal.compareTo(expected) < 0, "acks=all took " + normal + " after the limit was removed");
    }

    // A short replica.lag.time.max.ms, so the leader drops followers that cannot fetch within seconds.
    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1, networkFaults = true,
        serverProperties = @ClusterConfigProperty(key = "replica.lag.time.max.ms", value = "5000"))
    @Timeout(300)
    void testCutConnectionsToLeaderShrinksIsr(ClusterInstance cluster) throws Exception {
        cluster.createTopic(TOPIC, 1, REPLICATION_FACTOR, TOPIC_CONFIG);
        int leader = BrokerFailureUtils.partitionLeader(cluster, TOPIC, 0);

        BrokerFailureUtils.networkFaults(cluster).cutConnections(leader);
        // Followers that stop fetching only leave the ISR once they fall behind, so the leader needs new data.
        ClientUtils.produceMessages(cluster, TOPIC, 0, RECORDS, Map.of(ProducerConfig.ACKS_CONFIG, "1"));
        BrokerFailureUtils.waitForIsr(cluster, TOPIC, 0, Set.of(leader));

        BrokerFailureUtils.networkFaults(cluster).restoreConnections(leader);
        BrokerFailureUtils.waitForIsrSize(cluster, TOPIC, 0, REPLICATION_FACTOR);
    }

    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1)
    @Timeout(300)
    void testIsolatedLeaderIsFencedAndReplaced(ClusterInstance cluster) throws Exception {
        cluster.createTopic(TOPIC, 1, REPLICATION_FACTOR, TOPIC_CONFIG);
        int leader = BrokerFailureUtils.partitionLeader(cluster, TOPIC, 0);

        BrokerFailureUtils.networkFaults(cluster).isolate(leader);
        BrokerFailureUtils.waitForFenced(cluster, leader);
        BrokerFailureUtils.waitForNewLeader(cluster, TOPIC, 0, leader);

        BrokerFailureUtils.networkFaults(cluster).reconnect(leader);
        BrokerFailureUtils.waitForIsrSize(cluster, TOPIC, 0, REPLICATION_FACTOR);
    }
}
