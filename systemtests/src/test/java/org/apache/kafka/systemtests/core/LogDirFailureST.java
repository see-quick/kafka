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
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.systemtests.utils.BrokerFailureUtils;
import org.apache.kafka.systemtests.utils.EndToEndUtils;
import org.apache.kafka.systemtests.utils.LogDirUtils;

import org.junit.jupiter.api.Timeout;

import java.util.Map;

/**
 * Port of ducktape's {@code LogDirFailureTest.test_replication_with_disk_failure}
 * (tests/kafkatest/tests/core/log_dir_failure_test.py): 3 brokers with two log directories each,
 * test_topic_1 (and __consumer_offsets) in the first, test_topic_2 in the second. With traffic on
 * test_topic_2, the second log directory of its leader or of a follower is made read-only, the
 * broker optionally bounced; the broker must give up leadership and leave the ISR of test_topic_2
 * yet stay online, and every acked record must be consumed. Then all other brokers are shut down,
 * and test_topic_1, whose directory is healthy, must keep working with that broker as its only
 * in-sync replica.
 *
 * <p>Server properties as in the original: {@code log.roll.ms=3000} so the broker opens a new
 * segment, and so notices the read-only directory, within seconds.
 */
class LogDirFailureST {
    private static final String TOPIC_1 = "test_topic_1";
    private static final String TOPIC_2 = "test_topic_2";
    private static final String OFFSETS_TOPIC = "__consumer_offsets";
    private static final short REPLICATION_FACTOR = 3;
    private static final int HEALTHY_DIR = 0;
    private static final int FAILED_DIR = 1;

    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1, disksPerBroker = 2, serverProperties = {
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "log.flush.interval.messages", value = "5"),
        @ClusterConfigProperty(key = "replica.high.watermark.checkpoint.interval.ms", value = "60000"),
        @ClusterConfigProperty(key = "log.roll.ms", value = "3000")
    })
    @Timeout(600)
    void testLeaderDiskFailure(ClusterInstance cluster) throws Exception {
        cluster.createTopic(TOPIC_1, 1, REPLICATION_FACTOR, Map.of("min.insync.replicas", "1"));
        cluster.createTopic(TOPIC_2, 1, REPLICATION_FACTOR, Map.of("min.insync.replicas", "2"));
        LogDirUtils.moveReplicas(cluster, TOPIC_1, 0, HEALTHY_DIR);
        LogDirUtils.moveReplicas(cluster, TOPIC_2, 0, FAILED_DIR);
        int broker = BrokerFailureUtils.partitionLeader(cluster, TOPIC_2, 0);

        EndToEndUtils.produceConsumeValidate(cluster, TOPIC_2, Map.of(), false, c -> {
            LogDirUtils.moveReplicas(c, OFFSETS_TOPIC, 0, HEALTHY_DIR);
            LogDirUtils.failLogDirAndWaitForFailover(c, broker, FAILED_DIR, TOPIC_2, false);
        });
        EndToEndUtils.produceConsumeValidate(cluster, TOPIC_1, Map.of(), false,
            c -> LogDirUtils.stopOtherBrokersAndWaitForSoleIsr(c, broker, TOPIC_1));
    }

    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1, disksPerBroker = 2, serverProperties = {
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "log.flush.interval.messages", value = "5"),
        @ClusterConfigProperty(key = "replica.high.watermark.checkpoint.interval.ms", value = "60000"),
        @ClusterConfigProperty(key = "log.roll.ms", value = "3000")
    })
    @Timeout(600)
    void testLeaderDiskFailureWithBounce(ClusterInstance cluster) throws Exception {
        cluster.createTopic(TOPIC_1, 1, REPLICATION_FACTOR, Map.of("min.insync.replicas", "1"));
        cluster.createTopic(TOPIC_2, 1, REPLICATION_FACTOR, Map.of("min.insync.replicas", "2"));
        LogDirUtils.moveReplicas(cluster, TOPIC_1, 0, HEALTHY_DIR);
        LogDirUtils.moveReplicas(cluster, TOPIC_2, 0, FAILED_DIR);
        int broker = BrokerFailureUtils.partitionLeader(cluster, TOPIC_2, 0);

        EndToEndUtils.produceConsumeValidate(cluster, TOPIC_2, Map.of(), false, c -> {
            LogDirUtils.moveReplicas(c, OFFSETS_TOPIC, 0, HEALTHY_DIR);
            LogDirUtils.failLogDirAndWaitForFailover(c, broker, FAILED_DIR, TOPIC_2, true);
        });
        EndToEndUtils.produceConsumeValidate(cluster, TOPIC_1, Map.of(), false,
            c -> LogDirUtils.stopOtherBrokersAndWaitForSoleIsr(c, broker, TOPIC_1));
    }

    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1, disksPerBroker = 2, serverProperties = {
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "log.flush.interval.messages", value = "5"),
        @ClusterConfigProperty(key = "replica.high.watermark.checkpoint.interval.ms", value = "60000"),
        @ClusterConfigProperty(key = "log.roll.ms", value = "3000")
    })
    @Timeout(600)
    void testFollowerDiskFailure(ClusterInstance cluster) throws Exception {
        cluster.createTopic(TOPIC_1, 1, REPLICATION_FACTOR, Map.of("min.insync.replicas", "1"));
        cluster.createTopic(TOPIC_2, 1, REPLICATION_FACTOR, Map.of("min.insync.replicas", "2"));
        LogDirUtils.moveReplicas(cluster, TOPIC_1, 0, HEALTHY_DIR);
        LogDirUtils.moveReplicas(cluster, TOPIC_2, 0, FAILED_DIR);
        int broker = BrokerFailureUtils.partitionFollower(cluster, TOPIC_2, 0);

        EndToEndUtils.produceConsumeValidate(cluster, TOPIC_2, Map.of(), false, c -> {
            LogDirUtils.moveReplicas(c, OFFSETS_TOPIC, 0, HEALTHY_DIR);
            LogDirUtils.failLogDirAndWaitForFailover(c, broker, FAILED_DIR, TOPIC_2, false);
        });
        EndToEndUtils.produceConsumeValidate(cluster, TOPIC_1, Map.of(), false,
            c -> LogDirUtils.stopOtherBrokersAndWaitForSoleIsr(c, broker, TOPIC_1));
    }

    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1, disksPerBroker = 2, serverProperties = {
        @ClusterConfigProperty(key = "offsets.topic.num.partitions", value = "1"),
        @ClusterConfigProperty(key = "log.flush.interval.messages", value = "5"),
        @ClusterConfigProperty(key = "replica.high.watermark.checkpoint.interval.ms", value = "60000"),
        @ClusterConfigProperty(key = "log.roll.ms", value = "3000")
    })
    @Timeout(600)
    void testFollowerDiskFailureWithBounce(ClusterInstance cluster) throws Exception {
        cluster.createTopic(TOPIC_1, 1, REPLICATION_FACTOR, Map.of("min.insync.replicas", "1"));
        cluster.createTopic(TOPIC_2, 1, REPLICATION_FACTOR, Map.of("min.insync.replicas", "2"));
        LogDirUtils.moveReplicas(cluster, TOPIC_1, 0, HEALTHY_DIR);
        LogDirUtils.moveReplicas(cluster, TOPIC_2, 0, FAILED_DIR);
        int broker = BrokerFailureUtils.partitionFollower(cluster, TOPIC_2, 0);

        EndToEndUtils.produceConsumeValidate(cluster, TOPIC_2, Map.of(), false, c -> {
            LogDirUtils.moveReplicas(c, OFFSETS_TOPIC, 0, HEALTHY_DIR);
            LogDirUtils.failLogDirAndWaitForFailover(c, broker, FAILED_DIR, TOPIC_2, true);
        });
        EndToEndUtils.produceConsumeValidate(cluster, TOPIC_1, Map.of(), false,
            c -> LogDirUtils.stopOtherBrokersAndWaitForSoleIsr(c, broker, TOPIC_1));
    }
}
