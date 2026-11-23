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
import org.apache.kafka.common.test.container.KafkaConnectContainer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * A distributed Connect cluster of {@code n} workers, ducktape's {@code ConnectDistributedService}:
 * workers {@code connect-worker-1..n} sharing one group and its internal topics, started one after
 * the other, with REST calls going to the first worker unless a test picks another.
 */
public final class ConnectWorkers implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ConnectWorkers.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> RECORD = new TypeReference<>() { };

    private final List<KafkaConnectContainer> workers = new ArrayList<>();
    // The JSON lines the verifiable test connectors print, from every worker, in arrival order.
    private final List<Map<String, Object>> records = new CopyOnWriteArrayList<>();

    private ConnectWorkers() {
    }

    /** {@code count} workers against {@code cluster}, each set up by {@code setup} (properties, plugins, files). */
    public static ConnectWorkers distributed(ClusterInstance cluster, int count, Consumer<KafkaConnectContainer> setup) {
        ConnectWorkers connect = new ConnectWorkers();
        for (int i = 1; i <= count; i++) {
            KafkaConnectContainer worker = KafkaConnectContainer.distributed(cluster, "worker-" + i);
            setup.accept(worker);
            worker.withOutputListener(connect::collect);
            connect.workers.add(worker);
        }
        return connect;
    }

    /**
     * The three workers of ducktape's ConnectDistributedTest (setup_services and its
     * connect-distributed.properties template): rebalance protocol {@code connectProtocol},
     * exactly-once source support on or off, and the test connectors on the classpath.
     */
    public static ConnectWorkers forDistributedTest(ClusterInstance cluster, String connectProtocol, boolean exactlyOnceSource) {
        TestJars.requireConnectTestPluginsMatch(cluster);
        return distributed(cluster, 3, worker -> {
            worker.withTestPlugins()
                .withWorkerProperty("connect.protocol", connectProtocol)
                .withWorkerProperty("exactly.once.source.support", exactlyOnceSource ? "enabled" : "disabled");
            if (exactlyOnceSource) {
                worker.withWorkerProperty("producer.transaction.timeout.ms", "10000");
            }
        });
    }

    /** {@link #forDistributedTest(ClusterInstance, String, boolean)} with the distribution's FileStream connectors on top. */
    public static ConnectWorkers forDistributedFileTest(ClusterInstance cluster, String connectProtocol, boolean exactlyOnceSource) {
        ConnectWorkers connect = forDistributedTest(cluster, connectProtocol, exactlyOnceSource);
        connect.workers.forEach(worker -> worker.withDistributionPlugins("connect-file"));
        return connect;
    }

    /** Bounces worker {@code index} (from 0) cleanly or hard and waits until it rejoined and resumed work. */
    public void bounce(int index, boolean clean) {
        workers.get(index).bounce(clean);
    }

    /**
     * ducktape's rolling bounce loop: {@code rounds} times, every worker in turn, starting each round
     * one worker further on, running {@code between} after each bounce (ducktape sleeps there; tests
     * here wait for the connectors to make progress).
     */
    public void rollingBounces(int rounds, boolean clean, BounceStep between) throws InterruptedException {
        for (int round = 0; round < rounds; round++) {
            for (int i = 0; i < workers.size(); i++) {
                bounce((round + i) % workers.size(), clean);
                between.run(round);
            }
        }
    }

    /** What a test does between two worker bounces. */
    @FunctionalInterface
    public interface BounceStep {
        void run(int round) throws InterruptedException;
    }

    /** Starts every worker, each waiting until it logged that Connect started. */
    public ConnectWorkers start() {
        workers.forEach(KafkaConnectContainer::start);
        return this;
    }

    public List<KafkaConnectContainer> workers() {
        return workers;
    }

    /** The REST API of the first worker. */
    public ConnectRestClient rest() {
        return ConnectRestClient.of(workers.get(0));
    }

    /** The REST API of worker {@code index} (from 0), for checks ducktape makes on every node. */
    public ConnectRestClient rest(int index) {
        return ConnectRestClient.of(workers.get(index));
    }

    /**
     * Restarts every worker in place, one after the other, each waiting until it started again,
     * ducktape's restart of a ConnectDistributedService.
     */
    public void restartAll() {
        workers.forEach(KafkaConnectContainer::restart);
    }

    /**
     * The JSON records connector {@code name} printed so far on any worker, ducktape's
     * VerifiableConnector.messages(). VerifiableSourceConnector prints one per record sent and one
     * more with {@code committed=true} once it is committed; VerifiableSinkConnector one per
     * record received and one with {@code flushed=true} once flushed.
     */
    public List<Map<String, Object>> records(String name) {
        return records.stream().filter(record -> name.equals(record.get("name"))).collect(Collectors.toList());
    }

    /** Records of {@code name} that are not committed (source) or flushed (sink) markers: ducktape's sent_messages / received_messages. */
    public List<Map<String, Object>> sentOrReceived(String name) {
        return records(name).stream()
            .filter(record -> !Boolean.TRUE.equals(record.get("committed")) && !Boolean.TRUE.equals(record.get("flushed")))
            .collect(Collectors.toList());
    }

    /** ducktape's committed_messages: what a VerifiableSourceConnector saw committed. */
    public List<Map<String, Object>> committed(String name) {
        return records(name).stream().filter(record -> Boolean.TRUE.equals(record.get("committed"))).collect(Collectors.toList());
    }

    /** ducktape's flushed_messages: what a VerifiableSinkConnector saw flushed. */
    public List<Map<String, Object>> flushed(String name) {
        return records(name).stream().filter(record -> Boolean.TRUE.equals(record.get("flushed"))).collect(Collectors.toList());
    }

    /** The highest {@code seqno} each of tasks {@code 0..tasks-1} reached in {@code records}, -1 for a task with none. */
    public static Map<Integer, Long> maxSeqnoByTask(List<Map<String, Object>> records, int tasks) {
        Map<Integer, Long> max = new TreeMap<>();
        for (int task = 0; task < tasks; task++) {
            max.put(task, -1L);
        }
        for (Map<String, Object> record : records) {
            max.computeIfPresent(((Number) record.get("task")).intValue(),
                (task, seqno) -> Math.max(seqno, ((Number) record.get("seqno")).longValue()));
        }
        return max;
    }

    /**
     * Waits until every one of tasks {@code 0..tasks-1} got past the seqno it had reached in
     * {@code records} when called, e.g. {@code () -> connect.committed(name)}. This is what
     * ducktape's sleeps after a bounce are there for: the group recovered and work resumed on
     * every task before the next bounce.
     */
    public static void awaitProgress(String description, Supplier<List<Map<String, Object>>> records, int tasks, Duration timeout)
            throws InterruptedException {
        Map<Integer, Long> before = maxSeqnoByTask(records.get(), tasks);
        WaitUtils.waitFor(() -> {
            Map<Integer, Long> now = maxSeqnoByTask(records.get(), tasks);
            return before.keySet().stream().allMatch(task -> now.get(task) > before.get(task));
        }, timeout, description + " to make progress on all " + tasks + " tasks (highest seqnos before: " + before + ")");
    }

    /**
     * {@link #awaitProgress} where a task the worker reports FAILED also counts as settled: in
     * test_exactly_once_source a zombie fencing request forwarded to a just bounced leader fails the
     * task for good, and ducktape restarts such tasks only once the bounces are over.
     */
    public static void awaitProgressOrFailure(String description, ConnectRestClient rest, String name,
                                              Supplier<List<Map<String, Object>>> records, int tasks, Duration timeout)
            throws InterruptedException {
        Map<Integer, Long> before = maxSeqnoByTask(records.get(), tasks);
        WaitUtils.waitFor(() -> {
            Map<Integer, Long> now = maxSeqnoByTask(records.get(), tasks);
            return before.keySet().stream()
                .allMatch(task -> now.get(task) > before.get(task) || "FAILED".equals(taskState(rest, name, task)));
        }, timeout, description + " to make progress or fail on all " + tasks + " tasks (highest seqnos before: " + before + ")");
    }

    /**
     * Replaces the records collected from the workers' live output with those in their complete
     * container logs, and reports how many the live output had missed. The live output is
     * re-attached after every bounce and can lose lines around one, which shows up as a block of
     * "missing" seqnos although the connector delivered them; the logs keep every line. Call it
     * once the connectors are done and before {@link #close()}, then validate.
     */
    public void reloadRecordsFromLogs() {
        List<Map<String, Object>> fromLogs = new ArrayList<>();
        try {
            for (KafkaConnectContainer worker : workers) {
                worker.forEachLogLine(line -> parse(line, fromLogs));
            }
        } catch (IllegalStateException e) {
            LOG.warn("Validating against the workers' live output: {}", e.getMessage());
            return;
        }
        long missed = fromLogs.size() - (long) records.size();
        if (missed != 0) {
            LOG.warn("The workers' live output had {} records, their logs {}: validating against the logs", records.size(), fromLogs.size());
        } else {
            LOG.info("The workers' logs and live output agree on {} records", fromLogs.size());
        }
        records.clear();
        records.addAll(fromLogs);
    }

    private void collect(String line) {
        parse(line, records);
    }

    private static void parse(String line, List<Map<String, Object>> into) {
        if (!line.startsWith("{")) {
            return;
        }
        try {
            into.add(MAPPER.readValue(line, RECORD));
        } catch (JsonProcessingException e) {
            // Not a record, e.g. a log line that happens to start with a brace.
        }
    }

    /** The connector's state as {@code rest} sees it ({@code RUNNING}, {@code PAUSED}, {@code FAILED}...), or null while it has none. */
    public static String connectorState(ConnectRestClient rest, String name) {
        Map<String, Object> status = status(rest, name);
        return status == null ? null : String.valueOf(((Map<?, ?>) status.get("connector")).get("state"));
    }

    /** Task {@code task}'s state as {@code rest} sees it, or null while it has none. */
    @SuppressWarnings("unchecked")
    public static String taskState(ConnectRestClient rest, String name, int task) {
        Map<String, Object> status = status(rest, name);
        if (status == null) {
            return null;
        }
        return ((List<Map<String, Object>>) status.get("tasks")).stream()
            .filter(t -> ((Number) t.get("id")).intValue() == task)
            .map(t -> String.valueOf(t.get("state")))
            .findFirst()
            .orElse(null);
    }

    /** ducktape's is_running / is_paused: the connector and exactly {@code tasks} tasks all in {@code state}. */
    @SuppressWarnings("unchecked")
    public static boolean connectorAndTasksIn(ConnectRestClient rest, String name, int tasks, String state) {
        Map<String, Object> status = status(rest, name);
        return status != null && connectorAndTasksIn(status, tasks, state);
    }

    @SuppressWarnings("unchecked")
    private static boolean connectorAndTasksIn(Map<String, Object> status, int tasks, String state) {
        if (!state.equals(((Map<?, ?>) status.get("connector")).get("state"))) {
            return false;
        }
        List<Map<String, Object>> taskStates = (List<Map<String, Object>>) status.get("tasks");
        return taskStates.size() == tasks && taskStates.stream().allMatch(t -> state.equals(t.get("state")));
    }

    /** Waits until every worker sees the connector and its {@code tasks} tasks in {@code state}. */
    public void awaitOnAllWorkers(String name, int tasks, String state, Duration timeout) throws InterruptedException {
        for (int i = 0; i < workers.size(); i++) {
            awaitConnectorAndTasks(rest(i), name, tasks, state, timeout, "as worker " + i + " sees it");
        }
    }

    /** Waits until {@code rest} sees the connector and exactly {@code tasks} tasks in {@code state}. */
    public static void awaitConnectorAndTasks(ConnectRestClient rest, String name, int tasks, String state, Duration timeout)
            throws InterruptedException {
        awaitConnectorAndTasks(rest, name, tasks, state, timeout, "");
    }

    /**
     * {@link #connectorAndTasksIn} polled until true, failing with what the last poll saw: the
     * status, or why there was none (a 404, a worker refusing connections). Without that, a REST
     * port gone stale after a worker bounce looked just like a connector that never recovered.
     */
    private static void awaitConnectorAndTasks(ConnectRestClient rest, String name, int tasks, String state, Duration timeout, String where)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (true) {
            String lastSeen;
            try {
                Map<String, Object> status = rest.getConnectorStatus(name);
                if (status != null && connectorAndTasksIn(status, tasks, state)) {
                    return;
                }
                lastSeen = "last status: " + status;
            } catch (ConnectRestClient.ConnectRestException | IllegalStateException e) {
                lastSeen = "last status request failed: " + e.getMessage();
            }
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("Timed out after " + timeout + " waiting for " + name + " and its " + tasks + " tasks to be "
                    + state + (where.isEmpty() ? "" : " " + where) + "; " + lastSeen);
            }
            Thread.sleep(500);
        }
    }

    private static Map<String, Object> status(ConnectRestClient rest, String name) {
        try {
            return rest.getConnectorStatus(name);
        } catch (ConnectRestClient.ConnectRestException e) {
            // ducktape's _connector_status: no status yet, e.g. 404 right after creation.
            return null;
        } catch (IllegalStateException e) {
            // The asked worker is being bounced and refuses connections; callers poll again.
            return null;
        }
    }

    /** Appends {@code content} to {@code path} on every worker, as ducktape does for input files the source task may read anywhere. */
    public void appendToFileOnAll(String path, String content) {
        workers.forEach(worker -> worker.appendToFile(path, content));
    }

    /** The distinct, trimmed lines of {@code path} across all workers, wherever the sink task wrote them. */
    public Set<String> linesOnAll(String path) {
        return workers.stream()
            .flatMap(worker -> Arrays.stream(worker.readFile(path).split("\n")))
            .map(String::trim)
            .filter(line -> !line.isEmpty())
            .collect(Collectors.toSet());
    }

    /** A connector's properties as ducktape's _config_dict_from_props reads them from a .properties template. */
    public static Map<String, String> properties(String... keyValues) {
        Map<String, String> properties = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            properties.put(keyValues[i], keyValues[i + 1]);
        }
        return properties;
    }

    @Override
    public void close() {
        workers.forEach(KafkaConnectContainer::close);
    }
}
