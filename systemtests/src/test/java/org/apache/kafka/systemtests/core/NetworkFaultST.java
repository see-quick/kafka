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

import java.util.Map;
import java.util.Set;

/**
 * The container runtime's network faults acting on replication: connections to a leader cut
 * through Toxiproxy, and a leader partitioned from the cluster network.
 */
class NetworkFaultST {
    private static final String TOPIC = "network-fault-topic";
    private static final short REPLICATION_FACTOR = 3;
    private static final Map<String, String> TOPIC_CONFIG = Map.of("min.insync.replicas", "2");
    private static final int RECORDS = 100;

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
