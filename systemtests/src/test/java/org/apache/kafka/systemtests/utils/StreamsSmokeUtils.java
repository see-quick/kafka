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
package org.apache.kafka.systemtests.utils;

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.common.test.container.KafkaStreamsContainer;
import org.apache.kafka.systemtests.KafkaVersions;

import java.util.List;

/**
 * ducktape's Streams smoke test services (tests/kafkatest/services/streams.py):
 * {@code StreamsSmokeTestDriverService} generates the data and verifies the results,
 * {@code StreamsSmokeTestJobRunnerService} processes it. Both run
 * {@code org.apache.kafka.streams.tests.StreamsSmokeTest} with the properties of
 * {@code StreamsSmokeTestBaseService.prop_file}, on the cluster's image.
 */
public final class StreamsSmokeUtils {
    /** What a processor prints once its Streams instance runs. */
    public static final String RUNNING = "REBALANCING -> RUNNING";
    /** What a processor prints while it processes records. */
    public static final String PROCESSED = "processed";
    /** What the driver prints once it started verifying, i.e. all data was processed. */
    public static final String RESULT_VERIFICATION = "Result Verification";
    /** What the driver prints when the verification passed. */
    public static final String SUCCESS = "SUCCESS";

    // BaseStreamsTest's topics for the smoke test, 5 partitions, replication factor 1.
    private static final List<String> TOPICS = List.of("echo", "data", "min", "min-suppressed", "min-raw", "max", "sum",
        "sws-raw", "sws-suppressed", "dif", "cnt", "avg", "wcnt", "tagg");
    private static final String APP = "org.apache.kafka.streams.tests.StreamsSmokeTest";
    // The 4.3 Streams test jar (and the TestUtils shim), passed by the systemTest task.
    private static final String STREAMS_TEST_JAR_4_3_PROPERTY = "kafka.systemtests.streams.test.jar.4.3";

    private StreamsSmokeUtils() {
    }

    public static void createTopics(ClusterInstance cluster) throws InterruptedException {
        for (String topic : TOPICS) {
            cluster.createTopic(topic, 5, (short) 1);
        }
    }

    /** The driver: generates the data, then verifies every result topic and exits. */
    public static KafkaStreamsContainer driver(ClusterInstance cluster) {
        return app(cluster, "smoke-driver", "run", "at_least_once", "classic", false);
    }

    /** A processor ({@code StreamsSmokeTestJobRunnerService}) named {@code name}. */
    public static KafkaStreamsContainer processor(ClusterInstance cluster, String name, String processingGuarantee,
                                                  String groupProtocol, boolean transactional) {
        return app(cluster, name, "process", processingGuarantee, groupProtocol, transactional);
    }

    /**
     * A processor of Kafka 4.3 ({@code set_version(LATEST_4_3)} in ducktape): the 4.3 image from
     * {@link KafkaVersions#versionImages()} (any 4.3.x, including one mapped
     * with {@code -PkafkaSystemTestsImages}) and the 4.3
     * Streams test jar, at least once over the streams group protocol, as
     * {@code test_old_client_not_solicited_for_topology_push} runs it. The image needs libstdc++
     * for RocksDB, which the published Alpine {@code apache/kafka} 4.3 images lack, so they cannot
     * run a Streams app with state stores: map an image that has it.
     */
    public static KafkaStreamsContainer processor43(ClusterInstance cluster, String name) {
        String[] images = KafkaVersions.crossVersionImagesByMinor(4, 3);
        if (images.length == 0) {
            throw new IllegalStateException("No Kafka 4.3 image in " + KafkaVersions.versionImages()
                + "; map one with -PkafkaSystemTestsImages=4.3.x=<image>");
        }
        return app(cluster, images[0], name, "process", "at_least_once", "streams", false)
            .withTestJarsFrom(STREAMS_TEST_JAR_4_3_PROPERTY);
    }

    private static KafkaStreamsContainer app(ClusterInstance cluster, String name, String command, String processingGuarantee,
                                             String groupProtocol, boolean transactional) {
        String image = ((ContainerClusterInstance) cluster).image();
        TestJars.requireStreamsTestJarsMatch(image);
        return app(cluster, image, name, command, processingGuarantee, groupProtocol, transactional);
    }

    private static KafkaStreamsContainer app(ClusterInstance cluster, String image, String name, String command,
                                             String processingGuarantee, String groupProtocol, boolean transactional) {
        KafkaStreamsContainer app = KafkaStreamsContainer.forCluster(cluster, image, name)
            .withMainClass(APP)
            .withArgs(command)
            .withProperty("processing.guarantee", processingGuarantee)
            .withProperty("group.protocol", groupProtocol)
            .withProperty("num.stream.threads", "3")
            .withProperty("replication.factor", "3")
            .withProperty("num.standby.replicas", "2")
            .withProperty("buffered.records.per.partition", "100")
            .withProperty("commit.interval.ms", "1000")
            .withProperty("auto.offset.reset", "earliest")
            .withProperty("acks", "all")
            // A one-shot assignment.
            .withProperty("acceptable.recovery.lag", String.valueOf(Long.MAX_VALUE))
            // Back to 10s for tests, see KIP-735.
            .withProperty("session.timeout.ms", "10000");
        if (transactional) {
            app.withProperty("enable.transactional.statestores", "true");
        }
        return app;
    }
}
