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
package org.apache.kafka.systemtests.streams;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.KafkaStreamsContainer;
import org.apache.kafka.systemtests.KafkaVersions;
import org.apache.kafka.systemtests.utils.ClientUtils;
import org.apache.kafka.systemtests.utils.TestJars;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Port of ducktape's {@code StreamsBrokerCompatibility}
 * (tests/kafkatest/tests/streams/streams_broker_compatibility_test.py): the Streams app of the
 * version under test, {@code org.apache.kafka.streams.tests.BrokerCompatibilityTest}, has to
 * produce, process and consume a record through a single broker of every older release, with and
 * without exactly-once v2.
 *
 * <p>As in the original, the brokers are the cross-version releases plus the version under test,
 * while the app always runs on the image under test ({@link KafkaVersions#targetImage()}). The
 * original's broker override {@code group.streams.topology.description.plugin.class} is left out:
 * it only matters to brokers from 4.4 on and names a test plugin no image ships.
 *
 * <p>The app exits 0 even when it failed (it prints the error and returns), so, like ducktape, a
 * pass also requires the result on the sink topic, read here by the test JVM.
 */
class StreamsBrokerCompatibilityST {
    private static final String APP = "org.apache.kafka.streams.tests.BrokerCompatibilityTest";
    private static final String SOURCE_TOPIC = "brokerCompatibilitySourceTopic";
    private static final String SINK_TOPIC = "brokerCompatibilitySinkTopic";
    private static final Duration APP_TIMEOUT = Duration.ofMinutes(3);

    static String[] brokerImages() {
        return KafkaVersions.crossVersionAndTargetImages();
    }

    @ClusterSystemTest(types = {Type.CO_KRAFT}, brokers = 1, containerImageSource = "brokerImages", respectImageOverride = false)
    @Timeout(300)
    void testCompatibleBrokersEosDisabled(ClusterInstance cluster) throws Exception {
        runBrokerCompatibility(cluster, "at_least_once");
    }

    @ClusterSystemTest(types = {Type.CO_KRAFT}, brokers = 1, containerImageSource = "brokerImages", respectImageOverride = false)
    @Timeout(300)
    void testCompatibleBrokersEosV2Enabled(ClusterInstance cluster) throws Exception {
        runBrokerCompatibility(cluster, "exactly_once_v2");
    }

    private void runBrokerCompatibility(ClusterInstance cluster, String processingGuarantee) throws Exception {
        cluster.createTopic(SOURCE_TOPIC, 1, (short) 1);
        cluster.createTopic(SINK_TOPIC, 1, (short) 1);

        TestJars.requireStreamsTestJarsMatch(KafkaVersions.targetImage());
        try (KafkaStreamsContainer app = KafkaStreamsContainer.forCluster(cluster, KafkaVersions.targetImage(), "broker-compatibility")
                .withMainClass(APP)
                .withArgs(processingGuarantee)
                // Same overrides as ducktape's StreamsBrokerCompatibilityService.
                .withProperty("replication.factor", "1")
                .withProperty("acceptable.recovery.lag", String.valueOf(Long.MAX_VALUE))
                .withProperty("session.timeout.ms", "10000")) {
            app.start();
            long exitCode = app.waitForExit(APP_TIMEOUT);
            String output = app.stdout() + app.stderr();
            assertEquals(0, exitCode, "Streams app exited with " + exitCode + ":\n" + output);
            assertTrue(app.stdout().contains("close Kafka Streams"), "Streams app never got its result:\n" + output);
            assertFalse(app.stderr().contains("FATAL"), "Streams app died:\n" + output);
            assertFalse(app.stderr().contains("Non-Streams exception"), "Streams app's own clients failed:\n" + output);
        }

        Map<String, String> consumerConfig = "exactly_once_v2".equals(processingGuarantee)
            ? Map.of(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed")
            : Map.of();
        List<ConsumerRecord<String, String>> records = ClientUtils.consumeMessages(cluster, SINK_TOPIC, 1, 1, 30_000L, consumerConfig);
        assertTrue(records.stream().anyMatch(r -> "key".equals(r.key()) && "1".equals(r.value())),
            "Expected the count key=1 on " + SINK_TOPIC + ", got " + records);
    }
}
