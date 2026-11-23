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

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.ClusterSystemTests;
import org.apache.kafka.common.test.api.Param;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.common.test.container.KafkaStreamsContainer;
import org.apache.kafka.systemtests.KafkaVersions;
import org.apache.kafka.systemtests.utils.StreamsSmokeUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;

import static org.apache.kafka.systemtests.utils.StreamsSmokeUtils.PROCESSED;
import static org.apache.kafka.systemtests.utils.StreamsSmokeUtils.RESULT_VERIFICATION;
import static org.apache.kafka.systemtests.utils.StreamsSmokeUtils.RUNNING;
import static org.apache.kafka.systemtests.utils.StreamsSmokeUtils.SUCCESS;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Port of ducktape's {@code StreamsSmokeTest.test_streams}
 * (tests/kafkatest/tests/streams/streams_smoke_test.py): a driver generates data while three
 * processors take turns processing it, the first two stopped (or killed, {@code crash}) while work
 * is left, and the driver then verifies every result topic. Combined KRaft, three brokers on one
 * controller, the BaseStreamsTest broker overrides.
 *
 * <p>Same matrix as the original, minus its duplicates: the second {@code @matrix} repeats rows of
 * the first except for {@code enable_assignment_batching=False}, which are the configurations with
 * {@code assignmentBatching=false} (group assignment intervals 0). The {@code transactional} rows
 * (KIP-892 transactional state stores) need Kafka 4.4 and skip on older images.
 * {@code test_old_client_not_solicited_for_topology_push} is
 * {@link #testOldClientNotSolicitedForTopologyPush}, skipped on images older than 4.4.
 *
 * <p>The apps come from the Streams test jars ({@code -PkafkaSystemTestsStreamsTestJar}), which must
 * match the image's release.
 */
class StreamsSmokeST {
    private static final Duration FIRST_RUNNING = Duration.ofSeconds(60);
    private static final Duration LATER_RUNNING = Duration.ofSeconds(120);
    private static final Duration PROCESSING = Duration.ofSeconds(30);
    private static final Duration DRIVER_EXIT = Duration.ofMinutes(24);
    private static final String TOPOLOGY_PUSH_REQUESTED = "Requested topology description push at topology epoch";

    @ClusterSystemTests(value = {
        @ClusterSystemTest(types = Type.CO_KRAFT, brokers = 3, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.streams.min.session.timeout.ms", value = "10000"),
                @ClusterConfigProperty(key = "group.streams.session.timeout.ms", value = "10000"),
                @ClusterConfigProperty(key = "group.streams.topology.description.plugin.class",
                    value = "org.apache.kafka.server.streams.InMemoryTopologyDescriptionPlugin")
            },
            parameters = {
                @ClusterParameter(name = "processingGuarantee", values = {"exactly_once_v2", "at_least_once"}),
                @ClusterParameter(name = "groupProtocol", values = {"classic", "streams"}),
                @ClusterParameter(name = "assignmentBatching", values = "true"),
                @ClusterParameter(name = "transactional", values = "false")
            }),
        @ClusterSystemTest(types = Type.CO_KRAFT, brokers = 3, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.streams.min.session.timeout.ms", value = "10000"),
                @ClusterConfigProperty(key = "group.streams.session.timeout.ms", value = "10000"),
                @ClusterConfigProperty(key = "group.streams.topology.description.plugin.class",
                    value = "org.apache.kafka.server.streams.InMemoryTopologyDescriptionPlugin"),
                @ClusterConfigProperty(key = "group.consumer.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"),
                @ClusterConfigProperty(key = "group.streams.assignment.interval.ms", value = "0")
            },
            parameters = {
                @ClusterParameter(name = "processingGuarantee", values = "exactly_once_v2"),
                @ClusterParameter(name = "groupProtocol", values = "streams"),
                @ClusterParameter(name = "assignmentBatching", values = "false"),
                @ClusterParameter(name = "transactional", values = "false")
            }),
        @ClusterSystemTest(types = Type.CO_KRAFT, brokers = 3, controllers = 1,
            serverProperties = {
                @ClusterConfigProperty(key = "group.streams.min.session.timeout.ms", value = "10000"),
                @ClusterConfigProperty(key = "group.streams.session.timeout.ms", value = "10000"),
                @ClusterConfigProperty(key = "group.streams.topology.description.plugin.class",
                    value = "org.apache.kafka.server.streams.InMemoryTopologyDescriptionPlugin")
            },
            parameters = {
                @ClusterParameter(name = "processingGuarantee", values = "exactly_once_v2"),
                @ClusterParameter(name = "groupProtocol", values = "streams"),
                @ClusterParameter(name = "assignmentBatching", values = "true"),
                @ClusterParameter(name = "transactional", values = "true")
            })
    }, parameters = @ClusterParameter(name = "crash", values = {"true", "false"}))
    @Timeout(1800)
    void testStreams(ClusterInstance cluster, @Param("processingGuarantee") String processingGuarantee,
                     @Param("groupProtocol") String groupProtocol, @Param("transactional") boolean transactional,
                     @Param("crash") boolean crash) throws Exception {
        if (transactional) {
            KafkaVersions.assumeImageVersionAtLeast(cluster, 4, 4);
        }
        StreamsSmokeUtils.createTopics(cluster);

        try (KafkaStreamsContainer driver = StreamsSmokeUtils.driver(cluster);
             KafkaStreamsContainer processor1 = StreamsSmokeUtils.processor(cluster, "smoke-processor-1", processingGuarantee, groupProtocol, transactional);
             KafkaStreamsContainer processor2 = StreamsSmokeUtils.processor(cluster, "smoke-processor-2", processingGuarantee, groupProtocol, transactional);
             KafkaStreamsContainer processor3 = StreamsSmokeUtils.processor(cluster, "smoke-processor-3", processingGuarantee, groupProtocol, transactional)) {
            processor1.start();
            processor1.awaitPrinted(RUNNING, FIRST_RUNNING);
            driver.start();
            processor1.awaitPrinted(PROCESSED, PROCESSING);
            // Done processing already would invalidate the test.
            assertFalse(driver.printed(RESULT_VERIFICATION), "The driver finished before processor 1 was stopped");
            processor1.stopApp(!crash);

            processor2.start();
            processor2.awaitPrinted(RUNNING, LATER_RUNNING);
            processor2.awaitPrinted(PROCESSED, PROCESSING);
            assertFalse(driver.printed(RESULT_VERIFICATION), "The driver finished before processor 2 was stopped");
            processor2.stopApp(!crash);

            processor3.start();
            processor3.awaitPrinted(RUNNING, LATER_RUNNING);
            // There should still be some data left for this processor to work on.
            processor3.awaitPrinted(PROCESSED, PROCESSING);

            driver.waitForExit(DRIVER_EXIT);
            processor3.stopApp(true);
            assertTrue(driver.printed(SUCCESS), "The driver's verification did not succeed, see streams-smoke-driver.log");
        }
    }

    /**
     * A pre-KIP-1331 Streams client (4.3) on the streams group protocol against brokers with the
     * topology description plugin: its StreamsGroupHeartbeat negotiates down to version 0, so no
     * broker may ever solicit a topology description push from it. Needs brokers of 4.4 or newer.
     */
    @ClusterSystemTest(types = Type.CO_KRAFT, brokers = 3, controllers = 1,
        serverProperties = {
            @ClusterConfigProperty(key = "group.streams.min.session.timeout.ms", value = "10000"),
            @ClusterConfigProperty(key = "group.streams.session.timeout.ms", value = "10000"),
            @ClusterConfigProperty(key = "group.streams.topology.description.plugin.class",
                value = "org.apache.kafka.server.streams.InMemoryTopologyDescriptionPlugin")
        })
    @Timeout(1800)
    void testOldClientNotSolicitedForTopologyPush(ClusterInstance cluster) throws Exception {
        KafkaVersions.assumeImageVersionAtLeast(cluster, 4, 4);
        StreamsSmokeUtils.createTopics(cluster);

        try (KafkaStreamsContainer driver = StreamsSmokeUtils.driver(cluster);
             KafkaStreamsContainer processor = StreamsSmokeUtils.processor43(cluster, "smoke-processor-4-3")) {
            processor.start();
            processor.awaitPrinted(RUNNING, FIRST_RUNNING);
            driver.start();
            processor.awaitPrinted(PROCESSED, PROCESSING);

            driver.waitForExit(DRIVER_EXIT);
            processor.stopApp(true);
            assertTrue(driver.printed(SUCCESS), "The driver's verification did not succeed, see streams-smoke-driver.log");
        }

        // The group coordinator can be on any broker, so every broker's log is checked.
        var instance = (ContainerClusterInstance) cluster;
        for (int brokerId : instance.brokerIds()) {
            assertFalse(instance.nodeLogs(brokerId).contains(TOPOLOGY_PUSH_REQUESTED),
                "Broker " + brokerId + " solicited a topology description push from a pre-KIP-1331 Streams client");
        }
    }
}
