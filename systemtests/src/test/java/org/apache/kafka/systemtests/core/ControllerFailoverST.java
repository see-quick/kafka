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

/**
 * Failover of the active KRaft controller: with the active controller stopped, another one takes
 * over and metadata changes still go through; started again over its data, the old one catches up.
 * In a combined cluster the stopped node's broker goes down and comes back with it.
 */
class ControllerFailoverST {
    private static final int PARTITIONS = 3;
    // Two of the three brokers survive in a combined cluster.
    private static final short REPLICATION_FACTOR = 2;

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 3)
    @Timeout(300)
    void testCleanControllerFailover(ClusterInstance cluster) throws Exception {
        int previous = ControllerUtils.activeController(cluster);
        ControllerUtils.stopController(cluster, previous, false);
        ControllerUtils.waitForNewActiveController(cluster, previous);
        cluster.createTopic("after-failover", PARTITIONS, REPLICATION_FACTOR);

        ControllerUtils.startController(cluster, previous);
        ControllerUtils.waitForVotersCaughtUp(cluster);
        cluster.createTopic("after-recovery", PARTITIONS, REPLICATION_FACTOR);
    }

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 3)
    @Timeout(300)
    void testHardControllerFailover(ClusterInstance cluster) throws Exception {
        int previous = ControllerUtils.activeController(cluster);
        ControllerUtils.stopController(cluster, previous, true);
        ControllerUtils.waitForNewActiveController(cluster, previous);
        cluster.createTopic("after-failover", PARTITIONS, REPLICATION_FACTOR);

        ControllerUtils.startController(cluster, previous);
        ControllerUtils.waitForVotersCaughtUp(cluster);
        cluster.createTopic("after-recovery", PARTITIONS, REPLICATION_FACTOR);
    }
}
