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
import org.apache.kafka.common.test.api.AutoStart;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.systemtests.KafkaVersions;
import org.apache.kafka.systemtests.utils.ShareGroupDlqUtils;
import org.apache.kafka.systemtests.utils.TieredStorageUtils;
import org.apache.kafka.systemtests.utils.VerifiableClientUtils;
import org.apache.kafka.systemtests.utils.VerifiableShareConsumerGroup;
import org.apache.kafka.systemtests.utils.WaitUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Port of ducktape's {@code ShareConsumerDLQTieredStorageTest}
 * (tests/kafkatest/tests/client/share_consumer_dlq_tiered_storage_test.py): a share group rejects
 * records that tiered storage has already offloaded and deleted locally, and with copy-record on,
 * the DLQ records carry the original values only if the broker read them back from remote
 * storage. One broker on {@code LocalTieredStorage}, isolated and combined.
 *
 * <p>Like the other DLQ tests these need {@code share.version} 2 and skip against images older
 * than 4.4, checked on the image before the cluster starts, since an older broker cannot load the
 * LocalTieredStorage built from this checkout. The remote storage task and log retention checks run every 500 ms, as in ducktape.
 */
class ShareConsumerDlqTieredStorageST {
    private static final String GROUP = "dlq-tiered-test-group";
    private static final int RECORDS = 10;
    private static final Duration TIMEOUT = Duration.ofSeconds(180);

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 1, controllers = 1, tieredStorage = true, autoStart = AutoStart.NO,
        serverProperties = {
            @ClusterConfigProperty(key = "remote.log.manager.task.interval.ms", value = "500"),
            @ClusterConfigProperty(key = "rlmm.config.remote.log.metadata.topic.num.partitions", value = "1"),
            @ClusterConfigProperty(key = "log.retention.check.interval.ms", value = "500"),
            @ClusterConfigProperty(key = "log.initial.task.delay.ms", value = "100")
        })
    @Timeout(900)
    void testTieredTopicDlqReject(ClusterInstance cluster) throws Exception {
        // The brokers load LocalTieredStorage from this checkout, which a broker older than 4.4
        // cannot even start with, so the version is checked on the image before the cluster starts.
        KafkaVersions.assumeImageVersionAtLeast(cluster, 4, 4);
        cluster.start();
        cluster.waitForReadyBrokers();
        ShareGroupDlqUtils.enableDeadLetterQueues(cluster);
        String dlqTopic = "dlq.tiered-reject";
        String sourceTopic = "dlq-tiered-source";
        ShareGroupDlqUtils.createDlqTopic(cluster, dlqTopic, 1, (short) 1);
        TieredStorageUtils.createRemoteStorageTopic(cluster, sourceTopic, 45_000, 5_000);
        ShareGroupDlqUtils.setDlqGroupConfig(cluster, GROUP, dlqTopic, true);

        List<String> produced = VerifiableClientUtils.produce(cluster, sourceTopic, RECORDS, TIMEOUT);
        TieredStorageUtils.awaitTieredUpTo(cluster, sourceTopic, 0, RECORDS - 1, TIMEOUT);

        try (VerifiableShareConsumerGroup consumer = new VerifiableShareConsumerGroup(cluster, "share-consumer", 1, sourceTopic, GROUP)
                 .acknowledgementMode("sync").ackPattern("reject")) {
            consumer.start();
            consumer.awaitMembers(1, TIMEOUT);
            WaitUtils.waitFor(() -> consumer.totalRejected() >= RECORDS, TIMEOUT, "every record to be rejected");
            consumer.stopAll();
        }

        List<Map<String, Object>> dlqRecords = ShareGroupDlqUtils.readDlqTopic(cluster, dlqTopic, GROUP, RECORDS, TIMEOUT);
        assertEquals(RECORDS, dlqRecords.size(), "Records in the DLQ topic");
        assertEquals(produced.stream().sorted().toList(), ShareGroupDlqUtils.sortedRecordValues(dlqRecords),
            "DLQ record values against the produced ones, read back from remote storage");
    }

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 1, controllers = 1, tieredStorage = true, autoStart = AutoStart.NO,
        serverProperties = {
            @ClusterConfigProperty(key = "remote.log.manager.task.interval.ms", value = "500"),
            @ClusterConfigProperty(key = "rlmm.config.remote.log.metadata.topic.num.partitions", value = "1"),
            @ClusterConfigProperty(key = "log.retention.check.interval.ms", value = "500"),
            @ClusterConfigProperty(key = "log.initial.task.delay.ms", value = "100")
        })
    @Timeout(900)
    void testMixedTieredAndLocalDlqReject(ClusterInstance cluster) throws Exception {
        // The brokers load LocalTieredStorage from this checkout, which a broker older than 4.4
        // cannot even start with, so the version is checked on the image before the cluster starts.
        KafkaVersions.assumeImageVersionAtLeast(cluster, 4, 4);
        cluster.start();
        cluster.waitForReadyBrokers();
        ShareGroupDlqUtils.enableDeadLetterQueues(cluster);
        String dlqTopic = "dlq.mixed-tiered-reject";
        String sourceTopic = "dlq-mixed-tiered-source";
        ShareGroupDlqUtils.createDlqTopic(cluster, dlqTopic, 1, (short) 1);
        TieredStorageUtils.createRemoteStorageTopic(cluster, sourceTopic, 45_000, 10_000);
        ShareGroupDlqUtils.setDlqGroupConfig(cluster, GROUP, dlqTopic, true);

        List<String> produced = new ArrayList<>(VerifiableClientUtils.produce(cluster, sourceTopic, RECORDS, TIMEOUT));
        TieredStorageUtils.awaitTieredUpTo(cluster, sourceTopic, 0, RECORDS - 1, TIMEOUT);
        produced.addAll(VerifiableClientUtils.produce(cluster, sourceTopic, RECORDS, TIMEOUT));
        int total = 2 * RECORDS;

        try (VerifiableShareConsumerGroup consumer = new VerifiableShareConsumerGroup(cluster, "share-consumer", 1, sourceTopic, GROUP)
                 .acknowledgementMode("sync").ackPattern("reject")) {
            consumer.start();
            consumer.awaitMembers(1, TIMEOUT);
            WaitUtils.waitFor(() -> consumer.totalRejected() >= total, TIMEOUT, "every record to be rejected");
            assertTrue(TieredStorageUtils.earliestLocalOffset(cluster, sourceTopic, 0) < total - 1,
                "The second, local-only batch was tiered before it was rejected");
            consumer.stopAll();
        }

        List<Map<String, Object>> dlqRecords = ShareGroupDlqUtils.readDlqTopic(cluster, dlqTopic, GROUP, total, TIMEOUT);
        assertEquals(total, dlqRecords.size(), "Records in the DLQ topic");
        assertEquals(produced.stream().sorted().toList(), ShareGroupDlqUtils.sortedRecordValues(dlqRecords),
            "DLQ record values against the produced ones, from remote and local storage");
    }
}
