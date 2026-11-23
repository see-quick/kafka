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

package org.apache.kafka.systemtests.upgrade;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.systemtests.KafkaVersions;
import org.apache.kafka.systemtests.utils.ClientUtils;

import org.junit.jupiter.api.Timeout;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * Rolling upgrade from each older release to the image under test. The cluster starts on the
 * older image; every broker is then re-created on {@link KafkaVersions#targetImage()} over its own
 * data, one at a time, while the topic written beforehand must stay readable and writable.
 *
 * <p>Which older releases: the Docker Hub images of {@link KafkaVersions#CROSS_VERSION_TEST_VERSIONS},
 * or the {@link KafkaVersions#IMAGES_PROPERTY} images when set, e.g. builds of
 * previous releases on the same base image as the image under test.
 */
public class UpgradeST {

    private static final int NUM_MESSAGES = 500;
    private static final int NUM_PARTITIONS = 3;

    static String[] upgradeFromImages() {
        return KafkaVersions.crossVersionImages();
    }

    @Timeout(600)
    @ClusterSystemTest(
        brokers = 3,
        controllers = 3,
        types = {Type.KRAFT, Type.CO_KRAFT},
        containerImageSource = "upgradeFromImages",
        respectImageOverride = false
    )
    void testRollingUpgrade(ClusterInstance cluster) throws InterruptedException {
        ContainerClusterInstance containers = assertInstanceOf(ContainerClusterInstance.class, cluster,
            "Upgrades replace container images, so this only runs on container clusters");
        String fromImage = cluster.config().containerImage().orElse("unknown");
        String toImage = KafkaVersions.targetImage();
        String topicName = "upgrade-test";

        cluster.createTopic(topicName, NUM_PARTITIONS, (short) 3);
        ClientUtils.produceMessages(cluster, topicName, 0, NUM_MESSAGES);

        for (int brokerId : cluster.brokerIds()) {
            containers.replaceBroker(brokerId, toImage);
            cluster.waitForReadyBrokers();
            // Traffic against a mixed-version cluster, not only before and after.
            ClientUtils.produceMessages(cluster, topicName, NUM_MESSAGES * (brokerId + 1), NUM_MESSAGES);
        }

        int expectedTotal = NUM_MESSAGES * (cluster.brokerIds().size() + 1);
        List<ConsumerRecord<String, String>> records = ClientUtils.consumeMessages(
            cluster, topicName, NUM_PARTITIONS, expectedTotal, 60_000L);
        assertEquals(expectedTotal, records.size(),
            "Expected every message written before and during the upgrade from " + fromImage + " to " + toImage);
    }
}
