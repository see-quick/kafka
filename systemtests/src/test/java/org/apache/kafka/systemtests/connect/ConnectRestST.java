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

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Param;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.systemtests.utils.ConnectRestClient;
import org.apache.kafka.systemtests.utils.ConnectWorkers;
import org.apache.kafka.systemtests.utils.WaitUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.kafka.systemtests.utils.ConnectWorkers.properties;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Port of ducktape's {@code ConnectRestApiTest.test_rest_api} (tests/kafkatest/tests/connect/connect_rest_test.py):
 * two distributed workers run the FileStream connectors, and the REST API has to list the plugins,
 * validate their configs (exactly the expected config definitions, no errors), create, describe,
 * reconfigure and delete connectors, reject a duplicate, and the data has to flow through. The
 * topic name comes from a FileConfigProvider file, as in ducktape. Same matrix: eager and
 * compatible rebalancing, isolated and combined.
 */
class ConnectRestST {
    private static final String FILE_SOURCE_CONNECTOR = "org.apache.kafka.connect.file.FileStreamSourceConnector";
    private static final String FILE_SINK_CONNECTOR = "org.apache.kafka.connect.file.FileStreamSinkConnector";
    private static final Set<String> FILE_SOURCE_CONFIGS = Set.of("name", "connector.class", "tasks.max", "key.converter",
        "value.converter", "header.converter", "batch.size", "topic", "file", "transforms", "config.action.reload",
        "errors.retry.timeout", "errors.retry.delay.max.ms", "errors.tolerance", "errors.log.enable", "errors.log.include.messages",
        "predicates", "topic.creation.groups", "exactly.once.support", "transaction.boundary", "transaction.boundary.interval.ms",
        "offsets.storage.topic", "tasks.max.enforce", "connector.plugin.version", "key.converter.plugin.version",
        "value.converter.plugin.version", "header.converter.plugin.version");
    private static final Set<String> FILE_SINK_CONFIGS = Set.of("name", "connector.class", "tasks.max", "key.converter",
        "value.converter", "header.converter", "topics", "file", "transforms", "topics.regex", "config.action.reload",
        "errors.retry.timeout", "errors.retry.delay.max.ms", "errors.tolerance", "errors.log.enable", "errors.log.include.messages",
        "errors.deadletterqueue.topic.name", "errors.deadletterqueue.topic.replication.factor",
        "errors.deadletterqueue.context.headers.enable", "predicates", "tasks.max.enforce", "connector.plugin.version",
        "key.converter.plugin.version", "value.converter.plugin.version", "header.converter.plugin.version");
    private static final String EXTERNAL_CONFIGS_FILE = "/tmp/connect-external-configs.properties";
    private static final String INPUT_FILE = "/tmp/connect.input";
    private static final String INPUT_FILE2 = "/tmp/connect.input2";
    private static final String OUTPUT_FILE = "/tmp/connect.output";
    private static final String TOPIC = "topic-${file:" + EXTERNAL_CONFIGS_FILE + ":topic.external}";
    private static final List<String> INPUT_LIST = List.of("foo", "bar", "baz");
    private static final List<String> LONGER_INPUT_LIST = List.of("foo", "bar", "baz", "razz", "ma", "tazz");
    private static final Duration DATA_TIMEOUT = Duration.ofSeconds(120);
    private static final Duration LISTING_TIMEOUT = Duration.ofSeconds(10);

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 1, controllers = 1,
        parameters = @ClusterParameter(name = "connectProtocol", values = {"compatible", "eager"}))
    @Timeout(600)
    void testRestApi(ClusterInstance cluster, @Param("connectProtocol") String connectProtocol) throws Exception {
        cluster.createTopic("test", 1, (short) 1);
        try (ConnectWorkers connect = ConnectWorkers.distributed(cluster, 2, worker -> worker
                .withWorkerProperty("connect.protocol", connectProtocol)
                .withDistributionPlugins("connect-file")
                .withFile(EXTERNAL_CONFIGS_FILE, "topic.external=test\n"))
            .start()) {
            ConnectRestClient rest = connect.rest();
            assertEquals(List.of(), rest.listConnectors(), "Connectors before any was created");
            Set<Object> pluginClasses = rest.listConnectorPlugins().stream().map(plugin -> plugin.get("class")).collect(Collectors.toSet());
            assertTrue(pluginClasses.containsAll(Set.of(FILE_SOURCE_CONNECTOR, FILE_SINK_CONNECTOR)), "Connector plugins: " + pluginClasses);

            Map<String, String> sourceConfig = properties(
                "name", "local-file-source",
                "connector.class", FILE_SOURCE_CONNECTOR,
                "tasks.max", "1",
                "file", INPUT_FILE,
                "topic", TOPIC,
                "errors.log.enable", "true",
                "errors.log.include.messages", "true",
                "errors.tolerance", "none");
            Map<String, String> sinkConfig = properties(
                "name", "local-file-sink",
                "connector.class", FILE_SINK_CONNECTOR,
                "tasks.max", "1",
                "file", OUTPUT_FILE,
                "topics", TOPIC,
                "key.converter.schemas.enable", "True",
                "value.converter.schemas.enable", "True",
                "errors.log.enable", "true",
                "errors.log.include.messages", "true",
                "errors.tolerance", "none");
            Map<String, Object> sourceValidation = rest.validateConfig(FILE_SOURCE_CONNECTOR, sourceConfig);
            assertEquals(FILE_SOURCE_CONNECTOR, sourceValidation.get("name"));
            assertEquals(0, sourceValidation.get("error_count"), "Errors validating the source config: " + sourceValidation);
            assertEquals(FILE_SOURCE_CONFIGS, ConnectRestClient.configNames(sourceValidation), "Source connector config definitions");
            Map<String, Object> sinkValidation = rest.validateConfig(FILE_SINK_CONNECTOR, sinkConfig);
            assertEquals(FILE_SINK_CONNECTOR, sinkValidation.get("name"));
            assertEquals(0, sinkValidation.get("error_count"), "Errors validating the sink config: " + sinkValidation);
            assertEquals(FILE_SINK_CONFIGS, ConnectRestClient.configNames(sinkValidation), "Sink connector config definitions");

            rest.createConnector(sourceConfig);
            rest.createConnector(sinkConfig);
            WaitUtils.waitFor(() -> Set.copyOf(rest.listConnectors()).equals(Set.of("local-file-source", "local-file-sink")),
                LISTING_TIMEOUT, "the new connectors in the connector listing");

            connect.appendToFileOnAll(INPUT_FILE, String.join("\n", INPUT_LIST) + "\n");
            WaitUtils.waitFor(() -> connect.linesOnAll(OUTPUT_FILE).equals(Set.copyOf(INPUT_LIST)), DATA_TIMEOUT,
                "the input lines in the output file");

            ConnectRestClient.ConnectRestException duplicate = assertThrows(ConnectRestClient.ConnectRestException.class,
                () -> rest.createConnector(sourceConfig), "Creating the same connector twice");
            assertEquals(409, duplicate.status(), "Status of a duplicate connector");

            assertEquals(Map.of("name", "local-file-source", "config", sourceConfig,
                    "tasks", List.of(Map.of("connector", "local-file-source", "task", 0)), "type", "source"),
                rest.getConnector("local-file-source"), "Source connector info");
            assertEquals(sourceConfig, rest.getConnectorConfig("local-file-source"), "Source connector config");
            assertEquals(Map.of("name", "local-file-sink", "config", sinkConfig,
                    "tasks", List.of(Map.of("connector", "local-file-sink", "task", 0)), "type", "sink"),
                rest.getConnector("local-file-sink"), "Sink connector info");
            assertEquals(sinkConfig, rest.getConnectorConfig("local-file-sink"), "Sink connector config");

            Map<String, String> sourceTaskConfig = properties(
                "connector.class", FILE_SOURCE_CONNECTOR,
                "task.class", "org.apache.kafka.connect.file.FileStreamSourceTask",
                "file", INPUT_FILE,
                "topic", TOPIC,
                "tasks.max", "1",
                "name", "local-file-source",
                "errors.log.include.messages", "true",
                "errors.tolerance", "none",
                "errors.log.enable", "true");
            assertEquals(List.of(Map.of("id", Map.of("connector", "local-file-source", "task", 0), "config", sourceTaskConfig)),
                rest.getConnectorTasks("local-file-source"), "Source task info");
            Map<String, String> sinkTaskConfig = properties(
                "connector.class", FILE_SINK_CONNECTOR,
                "task.class", "org.apache.kafka.connect.file.FileStreamSinkTask",
                "file", OUTPUT_FILE,
                "topics", TOPIC,
                "key.converter.schemas.enable", "True",
                "tasks.max", "1",
                "name", "local-file-sink",
                "value.converter.schemas.enable", "True",
                "errors.tolerance", "none",
                "errors.log.enable", "true",
                "errors.log.include.messages", "true");
            assertEquals(List.of(Map.of("id", Map.of("connector", "local-file-sink", "task", 0), "config", sinkTaskConfig)),
                rest.getConnectorTasks("local-file-sink"), "Sink task info");

            Map<String, String> movedSource = new LinkedHashMap<>(sourceConfig);
            movedSource.put("file", INPUT_FILE2);
            rest.setConnectorConfig("local-file-source", movedSource);
            connect.appendToFileOnAll(INPUT_FILE2, String.join("\n", LONGER_INPUT_LIST) + "\n");
            WaitUtils.waitFor(() -> connect.linesOnAll(OUTPUT_FILE).equals(Set.copyOf(LONGER_INPUT_LIST)), DATA_TIMEOUT,
                "the second file's lines in the output file");

            rest.deleteConnector("local-file-source");
            rest.deleteConnector("local-file-sink");
            WaitUtils.waitFor(() -> rest.listConnectors().isEmpty(), LISTING_TIMEOUT, "the deleted connectors to leave the listing");
        }
    }
}
