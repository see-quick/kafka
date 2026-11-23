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
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.systemtests.utils.ControllerUtils;

import org.junit.jupiter.api.Timeout;

import java.util.Set;
import java.util.stream.Collectors;

/**
 * A dynamic KRaft controller quorum (KIP-853), in both of its start modes. With
 * {@code @ClusterSystemTest(standalone = true)} the cluster starts with controller 0 as its only
 * voter and the other controllers as observers; they are added as voters and one is removed again.
 * With {@code initialControllers = true} every controller is a voter from the start
 * ({@code kafka-storage format --initial-controllers}); the active controller is removed and added
 * back. Metadata changes keep going through in between.
 */
class DynamicQuorumST {
    private static final int PARTITIONS = 3;
    private static final short REPLICATION_FACTOR = 3;

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 3, standalone = true)
    @Timeout(300)
    void testAddAndRemoveControllers(ClusterInstance cluster) throws Exception {
        ControllerUtils.waitForVoters(cluster, Set.of(0));
        cluster.createTopic("before-reconfiguration", PARTITIONS, REPLICATION_FACTOR);

        ControllerUtils.addController(cluster, 1);
        ControllerUtils.addController(cluster, 2);
        ControllerUtils.waitForVoters(cluster, Set.of(0, 1, 2));
        cluster.createTopic("three-voters", PARTITIONS, REPLICATION_FACTOR);

        ControllerUtils.removeController(cluster, 0);
        ControllerUtils.waitForVoters(cluster, Set.of(1, 2));
        cluster.createTopic("after-removal", PARTITIONS, REPLICATION_FACTOR);
    }

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 3, initialControllers = true)
    @Timeout(300)
    void testRemoveAndReAddActiveController(ClusterInstance cluster) throws Exception {
        Set<Integer> allControllers = Set.of(0, 1, 2);
        ControllerUtils.waitForVoters(cluster, allControllers);
        cluster.createTopic("initial-voters", PARTITIONS, REPLICATION_FACTOR);

        int active = ControllerUtils.activeController(cluster);
        ControllerUtils.removeController(cluster, active);
        ControllerUtils.waitForVoters(cluster, allControllers.stream().filter(id -> id != active).collect(Collectors.toSet()));
        ControllerUtils.waitForNewActiveController(cluster, active);
        cluster.createTopic("after-removal", PARTITIONS, REPLICATION_FACTOR);

        // The removed controller keeps running as an observer, with the directory id it was formatted with.
        ControllerUtils.addController(cluster, active);
        ControllerUtils.waitForVoters(cluster, allControllers);
        cluster.createTopic("after-re-add", PARTITIONS, REPLICATION_FACTOR);
    }
}
