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

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.AutoStart;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Param;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.systemtests.utils.ControllerUtils;
import org.apache.kafka.systemtests.utils.EndToEndUtils;
import org.apache.kafka.systemtests.utils.KRaftUtils;

import org.junit.jupiter.api.Timeout;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ThreadLocalRandom;

/**
 * ducktape's quorum_reconfiguration_test and snapshot_test: a dynamic controller quorum grows by
 * a controller started after the cluster and loses its leader, and nodes rebuild their metadata
 * from a snapshot after their data was wiped, with produce/consume validation around each.
 */
class KRaftST {
    private static final String TOPIC = "test_topic";
    private static final String TOPIC_PREFIX = "test_topic_";
    private static final int PARTITIONS = 3;
    private static final short REPLICATION_FACTOR = 3;
    private static final Map<String, String> MIN_ISR_1 = Map.of("min.insync.replicas", "1");
    private static final Map<String, String> MIN_ISR_2 = Map.of("min.insync.replicas", "2");
    private static final int ACTIVE_CONTROLLER = 0;
    private static final int INACTIVE_CONTROLLER = 1;

    /**
     * test_combined_mode_reconfig: two combined nodes and two broker-only nodes, controller 0
     * standalone; node 1 is started later, added as a voter, then the leader is removed.
     */
    @ClusterSystemTest(types = Type.CO_KRAFT, brokers = 4, controllers = 2, standalone = true, autoStart = AutoStart.NO)
    @Timeout(600)
    void testCombinedModeReconfig(ClusterInstance cluster) throws Exception {
        var containerCluster = (ContainerClusterInstance) cluster;
        containerCluster.startWithoutNodes(Set.of(INACTIVE_CONTROLLER));
        cluster.createTopic(TOPIC, PARTITIONS, REPLICATION_FACTOR, MIN_ISR_1);

        Set<Integer> brokerOnlyIds = Set.of(2, 3);
        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of(), false, c -> performReconfig(c, brokerOnlyIds));
    }

    /** test_isolated_mode_reconfig: the same with two isolated controllers and three brokers. */
    @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 2, standalone = true, autoStart = AutoStart.NO)
    @Timeout(600)
    void testIsolatedModeReconfig(ClusterInstance cluster) throws Exception {
        var containerCluster = (ContainerClusterInstance) cluster;
        containerCluster.startWithoutNodes(Set.of(INACTIVE_CONTROLLER));
        cluster.createTopic(TOPIC, PARTITIONS, REPLICATION_FACTOR, MIN_ISR_1);

        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of(), false, c -> performReconfig(c, cluster.brokerIds()));
    }

    /**
     * ducktape's perform_reconfig: the standalone controller is the leader and only voter, the
     * second controller starts as an observer, becomes a voter, then the leader is removed and
     * stays on as an observer.
     */
    private static void performReconfig(ClusterInstance cluster, Set<Integer> brokerOnlyIds) throws Exception {
        ControllerUtils.waitForQuorum(cluster, ACTIVE_CONTROLLER, Set.of(ACTIVE_CONTROLLER), brokerOnlyIds);

        ControllerUtils.startController(cluster, INACTIVE_CONTROLLER);
        ControllerUtils.waitForQuorum(cluster, ACTIVE_CONTROLLER, Set.of(ACTIVE_CONTROLLER), with(brokerOnlyIds, INACTIVE_CONTROLLER));

        ControllerUtils.addController(cluster, INACTIVE_CONTROLLER);
        ControllerUtils.waitForQuorum(cluster, ACTIVE_CONTROLLER, Set.of(ACTIVE_CONTROLLER, INACTIVE_CONTROLLER), brokerOnlyIds);

        ControllerUtils.removeController(cluster, ACTIVE_CONTROLLER);
        ControllerUtils.waitForQuorum(cluster, INACTIVE_CONTROLLER, Set.of(INACTIVE_CONTROLLER), with(brokerOnlyIds, ACTIVE_CONTROLLER));
    }

    private static Set<Integer> with(Set<Integer> ids, int id) {
        Set<Integer> result = new HashSet<>(ids);
        result.add(id);
        return result;
    }

    /**
     * snapshot_test.test_broker: with the metadata log rolling, snapshotting and deleting its
     * first segment quickly, a broker is killed, wiped and started three times, so it loads a
     * snapshot, a snapshot plus later records, and finally serves a topic placed on it alone.
     */
    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 3,
        serverProperties = {
            @ClusterConfigProperty(key = "metadata.log.segment.ms", value = "10000"),
            @ClusterConfigProperty(key = "metadata.max.retention.bytes", value = "2048"),
            @ClusterConfigProperty(key = "metadata.log.max.record.bytes.between.snapshots", value = "2048")
        },
        parameters = @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"}))
    @Timeout(900)
    void testBrokerSnapshot(ClusterInstance cluster, @Param("groupProtocol") String groupProtocol) throws Exception {
        int topicsCreated = setUpSnapshots(cluster);
        List<Integer> brokers = List.copyOf(new TreeSet<>(cluster.brokerIds()));

        KRaftUtils.cleanAndRestartNode(cluster, randomOf(brokers), c -> { });

        int created = topicsCreated;
        KRaftUtils.cleanAndRestartNode(cluster, randomOf(brokers), c -> KRaftUtils.createTopics(c, TOPIC_PREFIX, created, 10, REPLICATION_FACTOR, MIN_ISR_2));
        topicsCreated += 10;

        int broker = randomOf(brokers);
        KRaftUtils.cleanAndRestartNode(cluster, broker, c -> { });
        String brokerTopic = TOPIC_PREFIX + topicsCreated;
        cluster.createTopicWithAssignment(brokerTopic, Map.of(0, List.of(broker)), MIN_ISR_1);
        EndToEndUtils.produceConsumeValidate(cluster, brokerTopic, Map.of(), false, groupProtocol, c -> { });
    }

    /**
     * snapshot_test.test_controller: every controller in turn is killed, wiped and started, once
     * as is and once with topics created while it is down, so the whole quorum rebuilds from
     * snapshots and catches up; a new topic then serves a producer and consumer.
     */
    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 3,
        serverProperties = {
            @ClusterConfigProperty(key = "metadata.log.segment.ms", value = "10000"),
            @ClusterConfigProperty(key = "metadata.max.retention.bytes", value = "2048"),
            @ClusterConfigProperty(key = "metadata.log.max.record.bytes.between.snapshots", value = "2048")
        },
        parameters = @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"}))
    @Timeout(900)
    void testControllerSnapshot(ClusterInstance cluster, @Param("groupProtocol") String groupProtocol) throws Exception {
        int topicsCreated = setUpSnapshots(cluster);
        Set<Integer> controllers = new TreeSet<>(cluster.controllerIds());

        for (int controller : controllers) {
            KRaftUtils.cleanAndRestartNode(cluster, controller, c -> { });
        }
        for (int controller : controllers) {
            int created = topicsCreated;
            KRaftUtils.cleanAndRestartNode(cluster, controller, c -> KRaftUtils.createTopics(c, TOPIC_PREFIX, created, 5, REPLICATION_FACTOR, MIN_ISR_2));
            topicsCreated += 5;
        }

        String topic = TOPIC_PREFIX + topicsCreated;
        cluster.createTopic(topic, PARTITIONS, REPLICATION_FACTOR, MIN_ISR_2);
        EndToEndUtils.produceConsumeValidate(cluster, topic, Map.of(), false, groupProtocol, c -> { });
    }

    /** snapshot_test.setUp: ten topics, then a snapshot and a deleted first segment on every controller. */
    private static int setUpSnapshots(ClusterInstance cluster) throws Exception {
        cluster.createTopic(TOPIC, PARTITIONS, REPLICATION_FACTOR, MIN_ISR_2);
        KRaftUtils.createTopics(cluster, TOPIC_PREFIX, 0, 10, REPLICATION_FACTOR, MIN_ISR_2);
        KRaftUtils.waitForSnapshotsOnControllers(cluster);
        return 10;
    }

    private static int randomOf(List<Integer> ids) {
        return ids.get(ThreadLocalRandom.current().nextInt(ids.size()));
    }
}
