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

import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.ClusterSystemTests;
import org.apache.kafka.common.test.api.Param;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.systemtests.utils.ClientUtils;
import org.apache.kafka.systemtests.utils.ConnectRestClient;
import org.apache.kafka.systemtests.utils.ConnectWorkers;
import org.apache.kafka.systemtests.utils.TestConnectors;
import org.apache.kafka.systemtests.utils.WaitUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Port of ducktape's {@code ConnectDistributedTest} (tests/kafkatest/tests/connect/connect_distributed_test.py):
 * three distributed workers against one broker with automatic topic creation off, running the
 * {@code :connect:test-plugins} connectors (MockSource/MockSink failing on purpose,
 * VerifiableSource/VerifiableSink counting records) and checked through the REST API. Same
 * matrices as the original: Connect rebalance protocol, exactly-once source support, connector
 * type and the sink's consumer group protocol.
 *
 * <p>The test connectors come from {@code -PkafkaSystemTestsConnectTestPluginsJar}, by default this
 * checkout's build, which only loads on workers of the same line; against another release pass
 * that release's {@code org.apache.kafka:connect-test-plugins} jar. Where ducktape sleeps 10s and
 * checks once that a paused connector moved no records, these check throughout the 10s. Where it
 * sleeps after a worker bounce to let the group recover, these wait until every task made progress
 * again, and instead of its final sleeps the sink is drained up to what the source committed.
 */
class ConnectDistributedST {
    private static final String TOPIC = "test";
    private static final Duration PAUSE_WINDOW = Duration.ofSeconds(10);
    private static final String INPUT_FILE = "/tmp/connect.input";
    private static final String OUTPUT_FILE = "/tmp/connect.output";
    private static final List<String> FIRST_INPUT_LIST = List.of("foo", "bar", "baz");
    private static final List<String> SECOND_INPUT_LIST = List.of("razz", "ma", "tazz");
    private static final int BOUNCE_TASKS = 3;
    // How long a bounced worker's group may take to give every task work again, at most a session timeout and a rebalance.
    private static final Duration RECOVERY = Duration.ofSeconds(90);
    // Covers scheduled.rebalance.max.delay.ms (60s), after which lost tasks are reassigned.
    private static final Duration REASSIGNMENT = Duration.ofSeconds(150);

    @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1,
        serverProperties = @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        parameters = {
            @ClusterParameter(name = "exactlyOnceSource", values = {"true", "false"}),
            @ClusterParameter(name = "connectProtocol", values = {"sessioned", "compatible", "eager"}),
            @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"})
        })
    @Timeout(600)
    void testRestartFailedConnector(ClusterInstance cluster, @Param("exactlyOnceSource") boolean exactlyOnceSource,
                                    @Param("connectProtocol") String connectProtocol,
                                    @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 1);
        try (ConnectWorkers connect = ConnectWorkers.forDistributedTest(cluster, connectProtocol, exactlyOnceSource).start()) {
            ConnectRestClient rest = connect.rest();
            Map<String, String> connector = exactlyOnceSource
                ? TestConnectors.mockSource("connector-failure", 5)
                : TestConnectors.mockSink(TOPIC, "connector-failure", 5, groupProtocol);
            String name = connector.get("name");
            rest.createConnector(connector);
            WaitUtils.waitFor(() -> "FAILED".equals(ConnectWorkers.connectorState(rest, name)), Duration.ofSeconds(15),
                "the connector to be FAILED");

            rest.restartConnector(name);
            WaitUtils.waitFor(() -> "RUNNING".equals(ConnectWorkers.connectorState(rest, name)), Duration.ofSeconds(10),
                "the connector to be RUNNING");
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1,
        serverProperties = @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        parameters = {
            @ClusterParameter(name = "connectorType", values = {"source", "exactly-once source", "sink"}),
            @ClusterParameter(name = "connectProtocol", values = {"sessioned", "compatible", "eager"}),
            @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"})
        })
    @Timeout(600)
    void testRestartFailedTask(ClusterInstance cluster, @Param("connectorType") String connectorType,
                               @Param("connectProtocol") String connectProtocol,
                               @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 1);
        try (ConnectWorkers connect = ConnectWorkers.forDistributedTest(cluster, connectProtocol,
                "exactly-once source".equals(connectorType)).start()) {
            ConnectRestClient rest = connect.rest();
            Map<String, String> connector = "sink".equals(connectorType)
                ? TestConnectors.mockSink(TOPIC, "task-failure", 5, groupProtocol)
                : TestConnectors.mockSource("task-failure", 5);
            String name = connector.get("name");
            rest.createConnector(connector);
            WaitUtils.waitFor(() -> "FAILED".equals(ConnectWorkers.taskState(rest, name, 0)), Duration.ofSeconds(20),
                "task 0 to be FAILED");

            rest.restartTask(name, 0);
            WaitUtils.waitFor(() -> "RUNNING".equals(ConnectWorkers.taskState(rest, name, 0)), Duration.ofSeconds(10),
                "task 0 to be RUNNING");
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1,
        serverProperties = @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        parameters = {
            @ClusterParameter(name = "connectProtocol", values = {"sessioned", "compatible", "eager"}),
            @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"})
        })
    @Timeout(600)
    void testRestartConnectorAndTasksFailedConnector(ClusterInstance cluster, @Param("connectProtocol") String connectProtocol,
                                                     @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 1);
        try (ConnectWorkers connect = ConnectWorkers.forDistributedTest(cluster, connectProtocol, false).start()) {
            ConnectRestClient rest = connect.rest();
            rest.createConnector(TestConnectors.mockSink(TOPIC, "connector-failure", 5, groupProtocol));
            WaitUtils.waitFor(() -> "FAILED".equals(ConnectWorkers.connectorState(rest, TestConnectors.MOCK_SINK)), Duration.ofSeconds(15),
                "the connector to be FAILED");

            rest.restartConnectorAndTasks(TestConnectors.MOCK_SINK, true, false);
            WaitUtils.waitFor(() -> "RUNNING".equals(ConnectWorkers.connectorState(rest, TestConnectors.MOCK_SINK)), Duration.ofSeconds(10),
                "the connector to be RUNNING");
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1,
        serverProperties = @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        parameters = {
            @ClusterParameter(name = "connectorType", values = {"source", "sink"}),
            @ClusterParameter(name = "connectProtocol", values = {"sessioned", "compatible", "eager"}),
            @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"})
        })
    @Timeout(600)
    void testRestartConnectorAndTasksFailedTask(ClusterInstance cluster, @Param("connectorType") String connectorType,
                                                @Param("connectProtocol") String connectProtocol,
                                                @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 1);
        try (ConnectWorkers connect = ConnectWorkers.forDistributedTest(cluster, connectProtocol, false).start()) {
            ConnectRestClient rest = connect.rest();
            Map<String, String> connector = "sink".equals(connectorType)
                ? TestConnectors.mockSink(TOPIC, "task-failure", 5, groupProtocol)
                : TestConnectors.mockSource("task-failure", 5);
            String name = connector.get("name");
            rest.createConnector(connector);
            WaitUtils.waitFor(() -> "FAILED".equals(ConnectWorkers.taskState(rest, name, 0)), Duration.ofSeconds(20),
                "task 0 to be FAILED");

            rest.restartConnectorAndTasks(name, false, true);
            WaitUtils.waitFor(() -> "RUNNING".equals(ConnectWorkers.taskState(rest, name, 0)), Duration.ofSeconds(10),
                "task 0 to be RUNNING");
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1,
        serverProperties = @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        parameters = {
            @ClusterParameter(name = "exactlyOnceSource", values = {"true", "false"}),
            @ClusterParameter(name = "connectProtocol", values = {"sessioned", "compatible", "eager"})
        })
    @Timeout(600)
    void testPauseAndResumeSource(ClusterInstance cluster, @Param("exactlyOnceSource") boolean exactlyOnceSource,
                                  @Param("connectProtocol") String connectProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 1);
        try (ConnectWorkers connect = ConnectWorkers.forDistributedTest(cluster, connectProtocol, exactlyOnceSource).start()) {
            ConnectRestClient rest = connect.rest();
            String source = TestConnectors.VERIFIABLE_SOURCE;
            rest.createConnector(TestConnectors.verifiableSource(TOPIC));
            ConnectWorkers.awaitConnectorAndTasks(rest, source, 1, "RUNNING", Duration.ofSeconds(30));

            rest.pauseConnector(source);
            connect.awaitOnAllWorkers(source, 1, "PAUSED", Duration.ofSeconds(30));
            WaitUtils.assertUnchangedFor(() -> connect.sentOrReceived(source).size(), PAUSE_WINDOW,
                "Records sent by the paused source connector");

            int sent = connect.sentOrReceived(source).size();
            rest.resumeConnector(source);
            connect.awaitOnAllWorkers(source, 1, "RUNNING", Duration.ofSeconds(30));
            WaitUtils.waitFor(() -> connect.sentOrReceived(source).size() > sent, Duration.ofSeconds(30),
                "the resumed source connector to send records");
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1,
        serverProperties = @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        parameters = {
            @ClusterParameter(name = "connectProtocol", values = {"sessioned", "compatible", "eager"}),
            @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"})
        })
    @Timeout(600)
    void testPauseAndResumeSink(ClusterInstance cluster, @Param("connectProtocol") String connectProtocol,
                                @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 1);
        try (ConnectWorkers connect = ConnectWorkers.forDistributedTest(cluster, connectProtocol, false).start()) {
            ConnectRestClient rest = connect.rest();
            String sink = TestConnectors.VERIFIABLE_SINK;
            rest.createConnector(TestConnectors.verifiableSource(TOPIC));
            WaitUtils.waitFor(() -> !connect.committed(TestConnectors.VERIFIABLE_SOURCE).isEmpty(), Duration.ofSeconds(30),
                "the source task to commit a record");
            rest.createConnector(TestConnectors.verifiableSink(TOPIC, groupProtocol));
            ConnectWorkers.awaitConnectorAndTasks(rest, sink, 1, "RUNNING", Duration.ofSeconds(30));

            rest.pauseConnector(sink);
            connect.awaitOnAllWorkers(sink, 1, "PAUSED", Duration.ofSeconds(30));
            WaitUtils.assertUnchangedFor(() -> connect.sentOrReceived(sink).size(), PAUSE_WINDOW,
                "Records received by the paused sink connector");

            int received = connect.sentOrReceived(sink).size();
            rest.resumeConnector(sink);
            connect.awaitOnAllWorkers(sink, 1, "RUNNING", Duration.ofSeconds(30));
            WaitUtils.waitFor(() -> connect.sentOrReceived(sink).size() > received, Duration.ofSeconds(30),
                "the resumed sink connector to receive records");
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1,
        serverProperties = @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        parameters = {
            @ClusterParameter(name = "exactlyOnceSource", values = {"true", "false"}),
            @ClusterParameter(name = "connectProtocol", values = {"sessioned", "compatible", "eager"})
        })
    @Timeout(900)
    void testPauseStatePersistent(ClusterInstance cluster, @Param("exactlyOnceSource") boolean exactlyOnceSource,
                                  @Param("connectProtocol") String connectProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 1);
        try (ConnectWorkers connect = ConnectWorkers.forDistributedTest(cluster, connectProtocol, exactlyOnceSource).start()) {
            ConnectRestClient rest = connect.rest();
            String source = TestConnectors.VERIFIABLE_SOURCE;
            rest.createConnector(TestConnectors.verifiableSource(TOPIC));
            ConnectWorkers.awaitConnectorAndTasks(rest, source, 1, "RUNNING", Duration.ofSeconds(30));

            rest.pauseConnector(source);
            connect.restartAll();
            connect.awaitOnAllWorkers(source, 1, "PAUSED", Duration.ofSeconds(120));
        }
    }

    @ClusterSystemTests({
        @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1,
            serverProperties = @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
            parameters = {
                @ClusterParameter(name = "exactlyOnceSource", values = {"true", "false"}),
                @ClusterParameter(name = "connectProtocol", values = {"sessioned", "compatible", "eager"}),
                @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"})
            }),
        @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1, brokerSecurityProtocol = SecurityProtocol.SASL_SSL,
            serverProperties = {
                @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
                @ClusterConfigProperty(key = "sasl.enabled.mechanisms", value = "GSSAPI"),
                // interbroker_security_protocol=security_protocol and interbroker_sasl_mechanism=GSSAPI in ducktape.
                @ClusterConfigProperty(key = "inter.broker.listener.name", value = ContainerClusterInstance.NETWORK_LISTENER),
                @ClusterConfigProperty(key = "sasl.mechanism.inter.broker.protocol", value = "GSSAPI")
            },
            parameters = {
                @ClusterParameter(name = "exactlyOnceSource", values = {"true", "false"}),
                @ClusterParameter(name = "connectProtocol", values = {"sessioned", "compatible", "eager"}),
                @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"})
            })
    })
    @Timeout(600)
    void testFileSourceAndSink(ClusterInstance cluster, @Param("exactlyOnceSource") boolean exactlyOnceSource,
                               @Param("connectProtocol") String connectProtocol,
                               @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 1);
        try (ConnectWorkers connect = ConnectWorkers.forDistributedFileTest(cluster, connectProtocol, exactlyOnceSource).start()) {
            ConnectRestClient rest = connect.rest();
            rest.createConnector(TestConnectors.fileSource(INPUT_FILE, TOPIC));
            rest.createConnector(TestConnectors.fileSink(OUTPUT_FILE, TOPIC, groupProtocol));

            connect.appendToFileOnAll(INPUT_FILE, String.join("\n", FIRST_INPUT_LIST) + "\n");
            WaitUtils.waitFor(() -> connect.linesOnAll(OUTPUT_FILE).equals(Set.copyOf(FIRST_INPUT_LIST)), Duration.ofSeconds(70),
                "the data added to the input file in the output file");

            // Restarted workers pick up where they left off and only process the new data.
            connect.restartAll();
            connect.appendToFileOnAll(INPUT_FILE, String.join("\n", SECOND_INPUT_LIST) + "\n");
            Set<String> all = new HashSet<>(FIRST_INPUT_LIST);
            all.addAll(SECOND_INPUT_LIST);
            WaitUtils.waitFor(() -> connect.linesOnAll(OUTPUT_FILE).equals(all), Duration.ofSeconds(150),
                "the output file to converge to the input file");
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1,
        serverProperties = @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        parameters = {
            @ClusterParameter(name = "clean", values = {"true", "false"}),
            @ClusterParameter(name = "connectProtocol", values = {"sessioned", "compatible", "eager"}),
            @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"})
        })
    @Timeout(1200)
    void testBounce(ClusterInstance cluster, @Param("clean") boolean clean, @Param("connectProtocol") String connectProtocol,
                    @Param("groupProtocol") String groupProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 1);
        try (ConnectWorkers connect = ConnectWorkers.forDistributedTest(cluster, connectProtocol, false).start()) {
            ConnectRestClient rest = connect.rest();
            rest.createConnector(TestConnectors.verifiableSource(TOPIC, BOUNCE_TASKS, 100, false));
            rest.createConnector(TestConnectors.verifiableSink(TOPIC, BOUNCE_TASKS, groupProtocol));

            connect.rollingBounces(3, clean, round -> {
                ConnectWorkers.awaitProgress("the source", () -> connect.committed(TestConnectors.VERIFIABLE_SOURCE), BOUNCE_TASKS, RECOVERY);
                ConnectWorkers.awaitProgress("the sink", () -> connect.flushed(TestConnectors.VERIFIABLE_SINK), BOUNCE_TASKS, RECOVERY);
            });

            // Instead of ducktape's 60s for scheduled.rebalance.max.delay.ms and 15s of running: the
            // tasks a bounced worker held stay UNASSIGNED until that delay ran out, so wait until every
            // task runs again and made progress, then stop the source and let the sink drain what was
            // committed.
            ConnectWorkers.awaitConnectorAndTasks(rest, TestConnectors.VERIFIABLE_SOURCE, BOUNCE_TASKS, "RUNNING", REASSIGNMENT);
            ConnectWorkers.awaitProgress("the source", () -> connect.committed(TestConnectors.VERIFIABLE_SOURCE), BOUNCE_TASKS, RECOVERY);
            rest.deleteConnector(TestConnectors.VERIFIABLE_SOURCE);
            ConnectWorkers.awaitConnectorAndTasks(rest, TestConnectors.VERIFIABLE_SINK, BOUNCE_TASKS, "RUNNING", REASSIGNMENT);
            Map<Integer, Long> committedMax = ConnectWorkers.maxSeqnoByTask(connect.committed(TestConnectors.VERIFIABLE_SOURCE), BOUNCE_TASKS);
            WaitUtils.waitFor(() -> {
                Map<Integer, Long> flushedMax = ConnectWorkers.maxSeqnoByTask(connect.flushed(TestConnectors.VERIFIABLE_SINK), BOUNCE_TASKS);
                return committedMax.keySet().stream().allMatch(task -> flushedMax.get(task) >= committedMax.get(task));
            }, REASSIGNMENT, "the sink to flush everything the source committed: " + committedMax);
            rest.deleteConnector(TestConnectors.VERIFIABLE_SINK);
            connect.reloadRecordsFromLogs();
            connect.close();

            // At least once for the sink, exactly once for both on clean bounces, per task since seqnos are per task.
            Map<Integer, Long> sourceMax = new TreeMap<>();
            Map<Integer, Long> sinkMax = new TreeMap<>();
            List<String> errors = new ArrayList<>(TestConnectors.seqnoErrors("source",
                TestConnectors.seqnosByTask(connect.committed(TestConnectors.VERIFIABLE_SOURCE)), BOUNCE_TASKS, !clean, sourceMax));
            errors.addAll(TestConnectors.seqnoErrors("sink",
                TestConnectors.seqnosByTask(connect.flushed(TestConnectors.VERIFIABLE_SINK)), BOUNCE_TASKS, !clean, sinkMax));
            for (int task = 0; task < BOUNCE_TASKS; task++) {
                if (sinkMax.get(task) > sourceMax.get(task)) {
                    errors.add("Found sink sequence number greater than any generated sink sequence number for task " + task
                        + ": " + sinkMax.get(task) + " > " + sourceMax.get(task));
                }
                if (sourceMax.get(task) < 1000 || sinkMax.get(task) < 1000) {
                    errors.add("Not enough messages were processed: source:" + sourceMax.get(task) + " sink:" + sinkMax.get(task));
                }
            }
            assertTrue(errors.isEmpty(), "Found validation errors:\n  " + String.join("\n  ", errors));
        }
    }

    @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1,
        serverProperties = @ClusterConfigProperty(key = "auto.create.topics.enable", value = "false"),
        parameters = {
            @ClusterParameter(name = "clean", values = {"true", "false"}),
            @ClusterParameter(name = "connectProtocol", values = {"sessioned", "compatible", "eager"})
        })
    @Timeout(1200)
    void testExactlyOnceSource(ClusterInstance cluster, @Param("clean") boolean clean,
                               @Param("connectProtocol") String connectProtocol) throws Exception {
        cluster.createTopic(TOPIC, 1, (short) 1);
        try (ConnectWorkers connect = ConnectWorkers.forDistributedTest(cluster, connectProtocol, true).start()) {
            ConnectRestClient rest = connect.rest();
            String source = TestConnectors.VERIFIABLE_SOURCE;
            rest.createConnector(TestConnectors.verifiableSource(TOPIC, BOUNCE_TASKS, 100, true));

            // With complete.record.data the source's committed records carry a Struct it cannot print,
            // so progress is read from the records it sent.
            // The first two rounds let the group recover after each bounce, the last two do not, so the
            // cluster also has to stay consistent under back-to-back bounces.
            connect.rollingBounces(4, clean, round -> {
                if (round < 2) {
                    ConnectWorkers.awaitProgressOrFailure("the source", rest, source, () -> connect.sentOrReceived(source),
                        BOUNCE_TASKS, RECOVERY);
                }
            });

            // A zombie fencing request to a bounced leader may have failed a task, which is not retried
            // on purpose; ducktape asks once, after 60s, to restart failed tasks. Here: whenever a task is
            // FAILED, until all run.
            WaitUtils.waitFor(() -> {
                boolean anyFailed = false;
                for (int task = 0; task < BOUNCE_TASKS; task++) {
                    anyFailed |= "FAILED".equals(ConnectWorkers.taskState(rest, source, task));
                }
                if (anyFailed) {
                    rest.restartConnectorAndTasks(source, true, true);
                    return false;
                }
                return ConnectWorkers.connectorAndTasksIn(rest, source, BOUNCE_TASKS, "RUNNING");
            }, REASSIGNMENT, "the source connector and its tasks to be RUNNING");
            ConnectWorkers.awaitProgress("the source", () -> connect.sentOrReceived(source), BOUNCE_TASKS, REASSIGNMENT);
            rest.deleteConnector(source);
            connect.close();

            List<Map<String, Object>> payloads = TestConnectors.completeRecordPayloads(
                ClientUtils.consumeToEnd(cluster, TOPIC, Map.of("isolation.level", "read_committed"), Duration.ofSeconds(60)));
            Map<Integer, List<Long>> seqnos = TestConnectors.seqnosByTask(payloads);
            List<String> errors = new ArrayList<>();
            for (int task = 0; task < BOUNCE_TASKS; task++) {
                if (!seqnos.containsKey(task)) {
                    errors.add("No records produced by task " + task);
                }
            }
            errors.addAll(TestConnectors.seqnoErrors("source", seqnos, BOUNCE_TASKS, false, new TreeMap<>()));
            assertTrue(errors.isEmpty(), "Found validation errors:\n  " + String.join("\n  ", errors));
        }
    }
}
