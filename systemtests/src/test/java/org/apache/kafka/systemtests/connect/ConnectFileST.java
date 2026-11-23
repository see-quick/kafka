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
package org.apache.kafka.systemtests.connect;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.TestUtils;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.common.test.container.ContainerKerberosManager;
import org.apache.kafka.common.test.container.KafkaConnectContainer;
import org.apache.kafka.systemtests.utils.ClientUtils;

import org.junit.jupiter.api.Timeout;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Port of ducktape's {@code ConnectStandaloneFileTest.test_file_source_and_sink}
 * (tests/kafkatest/tests/connect/connect_test.py): one standalone worker runs the file source,
 * another the file sink, and data appended to the input file has to reach the output file, also
 * across a restart of both workers, and land in the topic in the configured converter's format.
 *
 * <p>The topic name reaches both connectors through a {@code FileConfigProvider} reference, as in
 * the original, so config providers are covered too.
 *
 * <p>The SASL_SSL variant matches the original's security setup: GSSAPI against Kafka's MiniKdc
 * (see {@link ContainerKerberosManager} for how it compares with ducktape's), for the workers,
 * their producers, consumers and admin clients, and between the brokers.
 */
class ConnectFileST {
    private static final String JSON_CONVERTER = "org.apache.kafka.connect.json.JsonConverter";
    private static final String STRING_CONVERTER = "org.apache.kafka.connect.storage.StringConverter";

    private static final String TOPIC = "test";
    private static final String INPUT_FILE = "/tmp/connect.input";
    private static final String OUTPUT_FILE = "/tmp/connect.output";
    private static final String EXTERNAL_CONFIG_FILE = "/tmp/connect-external.properties";
    private static final String TOPIC_REFERENCE = "${file:" + EXTERNAL_CONFIG_FILE + ":topic.external}";

    private static final List<String> FIRST_INPUT = List.of("foo", "bar", "baz");
    private static final List<String> SECOND_INPUT = List.of("razz", "ma", "tazz");
    private static final long OUTPUT_TIMEOUT_MS = 60_000;

    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 1)
    @Timeout(300)
    void testFileSourceAndSinkJsonWithSchemas(ClusterInstance cluster) throws Exception {
        runFileSourceAndSink(cluster, JSON_CONVERTER, true,
            line -> "{\"schema\":{\"type\":\"string\",\"optional\":false},\"payload\":\"" + line + "\"}");
    }

    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 1)
    @Timeout(300)
    void testFileSourceAndSinkJsonWithoutSchemas(ClusterInstance cluster) throws Exception {
        runFileSourceAndSink(cluster, JSON_CONVERTER, false, line -> "\"" + line + "\"");
    }

    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 1)
    @Timeout(300)
    void testFileSourceAndSinkString(ClusterInstance cluster) throws Exception {
        runFileSourceAndSink(cluster, STRING_CONVERTER, true, UnaryOperator.identity());
    }

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 1, brokerSecurityProtocol = SecurityProtocol.SASL_SSL,
        serverProperties = {
            @ClusterConfigProperty(key = "sasl.enabled.mechanisms", value = "GSSAPI"),
            // interbroker_security_protocol=security_protocol and interbroker_sasl_mechanism=GSSAPI in ducktape.
            @ClusterConfigProperty(key = "inter.broker.listener.name", value = ContainerClusterInstance.NETWORK_LISTENER),
            @ClusterConfigProperty(key = "sasl.mechanism.inter.broker.protocol", value = "GSSAPI")
        })
    @Timeout(300)
    void testFileSourceAndSinkSaslSslGssapi(ClusterInstance cluster) throws Exception {
        runFileSourceAndSink(cluster, JSON_CONVERTER, true,
            line -> "{\"schema\":{\"type\":\"string\",\"optional\":false},\"payload\":\"" + line + "\"}");
    }

    /**
     * As in the original, a non-JSON converter is set on the connectors, which also covers
     * per-connector converter overrides, while the workers keep JsonConverter.
     */
    private void runFileSourceAndSink(ClusterInstance cluster, String converter, boolean schemas,
                                      UnaryOperator<String> expectedRecordValue) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 1);

        Map<String, String> source = connectorProperties("local-file-source",
            "org.apache.kafka.connect.file.FileStreamSourceConnector", converter);
        source.put("file", INPUT_FILE);
        source.put("topic", TOPIC_REFERENCE);

        Map<String, String> sink = connectorProperties("local-file-sink",
            "org.apache.kafka.connect.file.FileStreamSinkConnector", converter);
        sink.put("file", OUTPUT_FILE);
        sink.put("topics", TOPIC_REFERENCE);
        sink.put("key.converter.schemas.enable", "true");
        sink.put("value.converter.schemas.enable", "true");

        try (KafkaConnectContainer sourceWorker = worker(cluster, "source", schemas).withConnector(source);
             KafkaConnectContainer sinkWorker = worker(cluster, "sink", schemas).withConnector(sink)) {
            sourceWorker.start();
            sinkWorker.start();

            sourceWorker.appendToFile(INPUT_FILE, lines(FIRST_INPUT));
            waitForOutput(sinkWorker, lines(FIRST_INPUT));

            // Restarted workers must resume from their stored offsets and process only new data.
            sourceWorker.restart();
            sinkWorker.restart();

            sourceWorker.appendToFile(INPUT_FILE, lines(SECOND_INPUT));
            waitForOutput(sinkWorker, lines(FIRST_INPUT) + lines(SECOND_INPUT));
        }

        List<String> expected = Stream.concat(FIRST_INPUT.stream(), SECOND_INPUT.stream())
            .map(expectedRecordValue)
            .collect(Collectors.toList());
        List<String> actual = ClientUtils.consumeMessages(cluster, TOPIC, 1, expected.size()).stream()
            .map(ConsumerRecord::value)
            .collect(Collectors.toList());
        assertEquals(expected, actual);
    }

    private static KafkaConnectContainer worker(ClusterInstance cluster, String name, boolean schemas) {
        return KafkaConnectContainer.standalone(cluster, name)
            .withDistributionPlugins("connect-file")
            .withWorkerProperty("key.converter", JSON_CONVERTER)
            .withWorkerProperty("value.converter", JSON_CONVERTER)
            .withWorkerProperty("key.converter.schemas.enable", String.valueOf(schemas))
            .withWorkerProperty("value.converter.schemas.enable", String.valueOf(schemas))
            .withWorkerProperty("request.timeout.ms", "30000")
            .withWorkerProperty("config.providers", "file")
            .withWorkerProperty("config.providers.file.class", "org.apache.kafka.common.config.provider.FileConfigProvider")
            .withFile(EXTERNAL_CONFIG_FILE, "topic.external=" + TOPIC + "\n");
    }

    private static Map<String, String> connectorProperties(String name, String connectorClass, String converter) {
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put("name", name);
        properties.put("connector.class", connectorClass);
        properties.put("tasks.max", "1");
        if (!JSON_CONVERTER.equals(converter)) {
            properties.put("key.converter", converter);
            properties.put("value.converter", converter);
        }
        properties.put("errors.log.enable", "true");
        properties.put("errors.log.include.messages", "true");
        properties.put("errors.tolerance", "none");
        return properties;
    }

    private static void waitForOutput(KafkaConnectContainer sinkWorker, String expected) throws InterruptedException {
        TestUtils.waitForCondition(() -> expected.equals(sinkWorker.readFile(OUTPUT_FILE)), OUTPUT_TIMEOUT_MS,
            () -> "Sink output never matched the input, expected [" + expected + "] but was ["
                + sinkWorker.readFile(OUTPUT_FILE) + "]");
    }

    private static String lines(List<String> lines) {
        return String.join("\n", lines) + "\n";
    }
}
