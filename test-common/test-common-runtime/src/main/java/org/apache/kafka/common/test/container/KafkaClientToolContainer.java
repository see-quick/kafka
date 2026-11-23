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

package org.apache.kafka.common.test.container;

import org.apache.kafka.common.test.ClusterInstance;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.command.InspectContainerResponse;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.OutputFrame;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * One of the client tools a distribution ships, running next to a container cluster: the
 * container counterpart of ducktape's {@code VerifiableProducer}, {@code VerifiableConsumer} and
 * {@code ConsoleConsumer} services, which most ducktape client and core tests are built from.
 *
 * <p>The tool runs from {@code /opt/kafka/bin} of the given image, which is chosen separately from
 * the cluster's, so, as in ducktape, the clients of the version under test can run against older
 * brokers. It connects over the cluster's network with the cluster's client security settings,
 * passed through the tool's {@code --producer.config} / {@code --consumer.config} file, the option
 * every release from 3.7 on accepts (newer ones also offer {@code --command-config}).
 *
 * <p>The verifiable clients print one JSON event per line on stdout ({@code producer_send_success},
 * {@code records_consumed}, ...); {@link #events(String)} parses them and skips anything else the
 * tool prints. The console consumer prints one record value per line, see {@link #stdoutLines()}.
 * A tool that runs until stopped is ended with {@link #terminate(Duration)}, which lets it shut
 * down cleanly (the verifiable producer flushes and reports its last acks) and keeps its output
 * readable until the container is closed.
 */
public class KafkaClientToolContainer extends GenericContainer<KafkaClientToolContainer> {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaClientToolContainer.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> EVENT = new TypeReference<>() { };

    private static final String BIN = "/opt/kafka/bin/";
    private static final String CLIENT_CONFIG = "/tmp/client.properties";
    private static final Duration POLL_INTERVAL = Duration.ofMillis(500);
    private static final int STARTUP_ATTEMPTS = 3;
    private static final int RETAINED_LOG_LINES = 5_000;
    private static final Duration LOG_READ_TIMEOUT = Duration.ofSeconds(30);

    private final String name;
    private final ContainerClusterInstance cluster;
    private final List<String> args = new ArrayList<>();
    private final Map<String, Object> clientConfig = new LinkedHashMap<>();
    private final List<Consumer<Map<String, Object>>> eventListeners = new CopyOnWriteArrayList<>();

    private KafkaClientToolContainer(ContainerClusterInstance cluster, String image, String name, String script,
                                     String configOption, List<String> toolArgs) {
        super(DockerImageName.parse(image));
        this.name = name;
        this.cluster = cluster;

        clientConfig.putAll(cluster.networkClientConfig());
        cluster.networkClientFiles().forEach((path, content) -> withCopyToContainer(Transferable.of(content, 0644), path));
        withEnv(cluster.networkClientEnv());

        // A tool without a client config option (the transactional copier) gets its bootstrap
        // address among its own arguments and runs PLAINTEXT only.
        if (configOption != null) {
            args.addAll(List.of("--bootstrap-server", cluster.networkBootstrapServers(), configOption, CLIENT_CONFIG));
        }
        args.addAll(toolArgs);
        // The image's own command starts a broker.
        withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint(BIN + script));
        withCreateContainerCmdModifier(ContainerUtils::logToFile);
        cluster.labelAsCompanion(this);

        withNetwork(cluster.network());
        withNetworkAliases(name);
        // A create or start the container runtime drops (podman's API on macOS under load answers
        // with NoHttpResponseException) is retried by testcontainers with a fresh container.
        withStartupAttempts(STARTUP_ATTEMPTS);
        // stdout carries a line per record for the verifiable clients, read back through events(),
        // so it goes to DEBUG; stderr goes to ERROR.
        Logger toolLog = LoggerFactory.getLogger("client-container." + name);
        ContainerLogs.LineSplitter lines = new ContainerLogs.LineSplitter(line -> { });
        withLogConsumer(frame -> {
            for (String line : lines.lines(frame)) {
                if (frame.getType() == OutputFrame.OutputType.STDERR) {
                    ContainerLogs.log(toolLog, name, line, ContainerLogs.levelOf(line, Level.ERROR));
                } else {
                    ContainerLogs.log(toolLog, name, line, Level.DEBUG);
                    if (!eventListeners.isEmpty() && line.startsWith("{")) {
                        deliverEvent(line);
                    }
                }
            }
        });
    }

    /**
     * {@code kafka-verifiable-producer.sh} producing to {@code topic} until stopped, unless
     * {@code --max-messages} is added through {@link #withArgs}.
     */
    public static KafkaClientToolContainer verifiableProducer(ClusterInstance cluster, String image, String name, String topic) {
        return new KafkaClientToolContainer(containerCluster(cluster), image, name, "kafka-verifiable-producer.sh",
            "--producer.config", List.of("--topic", topic));
    }

    /** {@code kafka-verifiable-consumer.sh} consuming {@code topic} in group {@code groupId}. */
    public static KafkaClientToolContainer verifiableConsumer(ClusterInstance cluster, String image, String name, String topic,
                                                              String groupId) {
        return new KafkaClientToolContainer(containerCluster(cluster), image, name, "kafka-verifiable-consumer.sh",
            "--consumer.config", List.of("--topic", topic, "--group-id", groupId));
    }

    /**
     * {@code kafka-console-consumer.sh} reading {@code topic} from the beginning and exiting once
     * no record arrived for {@code idleTimeout}.
     */
    /**
     * {@code kafka-verifiable-share-consumer.sh} consuming {@code topic} in share group
     * {@code groupId}. It reads its client config from {@code --command-config}, the only config
     * option it has.
     */
    public static KafkaClientToolContainer verifiableShareConsumer(ClusterInstance cluster, String image, String name, String topic,
                                                                   String groupId) {
        return new KafkaClientToolContainer(containerCluster(cluster), image, name, "kafka-verifiable-share-consumer.sh",
            "--command-config", List.of("--topic", topic, "--group-id", groupId));
    }

    public static KafkaClientToolContainer consoleConsumer(ClusterInstance cluster, String image, String name, String topic,
                                                           Duration idleTimeout) {
        return new KafkaClientToolContainer(containerCluster(cluster), image, name, "kafka-console-consumer.sh",
            "--consumer.config", List.of("--topic", topic, "--from-beginning", "--timeout-ms", String.valueOf(idleTimeout.toMillis())));
    }

    /**
     * {@code org.apache.kafka.tools.TransactionalMessageCopier}, ducktape's
     * {@code TransactionalMessageCopier} service: copies {@code inputTopic}'s partition
     * {@code inputPartition} to {@code outputTopic} in transactions of {@code transactionSize}
     * records, and exits once it has copied everything. It prints its progress as JSON events with
     * {@code stage}, {@code consumed} and {@code remaining}, see {@link #events()}. It takes no client
     * config, so it only works with a PLAINTEXT cluster, as in ducktape.
     */
    public static KafkaClientToolContainer transactionalMessageCopier(ClusterInstance cluster, String image, String name,
                                                                      String transactionalId, String consumerGroup,
                                                                      String inputTopic, int inputPartition, String outputTopic,
                                                                      int transactionSize, int transactionTimeoutMs,
                                                                      boolean useGroupMetadata, boolean enableRandomAborts) {
        ContainerClusterInstance containerCluster = containerCluster(cluster);
        List<String> toolArgs = new ArrayList<>(List.of(
            "org.apache.kafka.tools.TransactionalMessageCopier",
            "--broker-list", containerCluster.networkBootstrapServers(),
            "--transactional-id", transactionalId,
            "--consumer-group", consumerGroup,
            "--input-topic", inputTopic,
            "--input-partition", String.valueOf(inputPartition),
            "--output-topic", outputTopic,
            "--transaction-size", String.valueOf(transactionSize),
            "--transaction-timeout", String.valueOf(transactionTimeoutMs),
            "--max-messages", "-1"));
        if (useGroupMetadata) {
            toolArgs.add("--use-group-metadata");
        }
        if (enableRandomAborts) {
            toolArgs.add("--enable-random-aborts");
        }
        return new KafkaClientToolContainer(containerCluster, image, name, "kafka-run-class.sh", null, toolArgs);
    }

    /**
     * Any {@code bin/<script>} that takes {@code --bootstrap-server} and a client config file
     * through {@code configOption} (e.g. {@code --command-config}), such as {@code kafka-acls.sh},
     * {@code kafka-configs.sh} or {@code kafka-delegation-tokens.sh}: runs once with the cluster's
     * client credentials (or another listener's, see {@link #onListener}) and exits, see
     * {@link #waitForExit} and {@link #output()}.
     */
    public static KafkaClientToolContainer commandLine(ClusterInstance cluster, String image, String name, String script,
                                                       String configOption, String... toolArgs) {
        return new KafkaClientToolContainer(containerCluster(cluster), image, name, script, configOption, List.of(toolArgs));
    }

    /** Everything the tool printed so far, stdout and stderr, for messages and assertions on its errors. */
    public String output() {
        return getLogs();
    }

    private static ContainerClusterInstance containerCluster(ClusterInstance cluster) {
        if (!(cluster instanceof ContainerClusterInstance)) {
            throw new IllegalArgumentException("A client tool container needs a container cluster from @ClusterSystemTest, got "
                + cluster.getClass().getSimpleName());
        }
        return (ContainerClusterInstance) cluster;
    }

    /** More tool arguments, e.g. {@code "--throughput", "1000"} or {@code "--value-prefix", "1"}. */
    /**
     * Points the tool at another container-side listener with {@code mechanism} (null unless
     * SASL), e.g. one the test opened during a security rolling upgrade, instead of NETWORK.
     */
    public KafkaClientToolContainer onListener(String listener, String mechanism) {
        int bootstrap = args.indexOf("--bootstrap-server");
        if (bootstrap < 0) {
            throw new IllegalStateException("Tool " + name + " takes no --bootstrap-server");
        }
        args.set(bootstrap + 1, cluster.networkBootstrapServers(listener));
        clientConfig.keySet().removeIf(key -> key.startsWith("security.") || key.startsWith("sasl.") || key.startsWith("ssl."));
        clientConfig.putAll(cluster.networkClientConfig(listener, mechanism));
        withEnv(cluster.networkClientEnv(listener, mechanism));
        return this;
    }

    public KafkaClientToolContainer withArgs(String... moreArgs) {
        args.addAll(List.of(moreArgs));
        return this;
    }

    /**
     * A client property for the tool's config file, e.g. {@code enable.idempotence=true} or
     * {@code compression.type=gzip}. It overrides the cluster's client settings and, since the
     * verifiable clients load the file after their own defaults, theirs too.
     */
    public KafkaClientToolContainer withClientConfig(String key, Object value) {
        clientConfig.put(key, value);
        return this;
    }

    @Override
    protected void configure() {
        StringBuilder config = new StringBuilder();
        clientConfig.forEach((key, value) -> config.append(key).append('=').append(value).append('\n'));
        withCopyToContainer(Transferable.of(config.toString().getBytes(StandardCharsets.UTF_8), 0644), CLIENT_CONFIG);
        withCommand(args.toArray(new String[0]));
        LOG.info("Starting client tool {}: {}", name, String.join(" ", args));
    }

    /**
     * Hands every JSON event the tool prints to {@code listener} as it is printed, in order. For
     * tools printing too much to re-read with {@link #events()} while a test waits on them, such
     * as a share consumer listing every offset it consumed. Register before {@code start()}.
     */
    public KafkaClientToolContainer withEventListener(Consumer<Map<String, Object>> listener) {
        eventListeners.add(listener);
        return this;
    }

    private void deliverEvent(String line) {
        Map<String, Object> event;
        try {
            event = MAPPER.readValue(line, EVENT);
        } catch (JsonProcessingException e) {
            LOG.debug("Skipping a line of {} that is not a JSON event: {}", name, line);
            return;
        }
        for (Consumer<Map<String, Object>> listener : eventListeners) {
            try {
                listener.accept(event);
            } catch (RuntimeException e) {
                LOG.error("Event listener of client tool {} failed on {}", name, line, e);
            }
        }
    }

    /** The tool's stdout, line by line. */
    public List<String> stdoutLines() {
        String stdout = getLogs(OutputFrame.OutputType.STDOUT);
        return stdout.isEmpty() ? List.of() : List.of(stdout.split("\n"));
    }

    /** Every JSON event the tool printed, in order, as maps of its fields. */
    public List<Map<String, Object>> events() {
        List<Map<String, Object>> events = new ArrayList<>();
        for (String line : stdoutLines()) {
            if (!line.startsWith("{")) {
                continue;
            }
            try {
                events.add(MAPPER.readValue(line, EVENT));
            } catch (JsonProcessingException e) {
                LOG.debug("Skipping a line of {} that is not a JSON event: {}", name, line);
            }
        }
        return events;
    }

    /** The JSON events named {@code eventName}, e.g. {@code producer_send_success}. */
    public List<Map<String, Object>> events(String eventName) {
        return events().stream().filter(event -> eventName.equals(event.get("name"))).collect(Collectors.toList());
    }

    /** The values the verifiable producer saw acknowledged, from its {@code producer_send_success} events. */
    public List<String> ackedValues() {
        return events("producer_send_success").stream().map(event -> String.valueOf(event.get("value"))).collect(Collectors.toList());
    }

    /** Waits until {@code condition} holds, checking the tool's output as it arrives. */
    public void waitUntil(BooleanSupplier condition, Duration timeout, String description) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (!condition.getAsBoolean()) {
            if (!isRunning()) {
                if (condition.getAsBoolean()) {
                    return;
                }
                throw new IllegalStateException("Client tool " + name + " exited before " + description + ". Last output:\n" + tail());
            }
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("Client tool " + name + " did not reach " + description + " within " + timeout
                    + ". Last output:\n" + tail());
            }
            Thread.sleep(POLL_INTERVAL.toMillis());
        }
    }

    /** Kills the tool with SIGKILL, keeping the container, and so its output, until {@link #close()}. */
    public void kill() {
        if (isRunning()) {
            getDockerClient().killContainerCmd(getContainerId()).withSignal("KILL").exec();
        }
    }

    /**
     * Stops the tool with SIGTERM, giving it {@code gracePeriod} to shut down cleanly before it is
     * killed, and keeps the container, and so its output, until {@link #close()}.
     */
    public void terminate(Duration gracePeriod) {
        if (isRunning()) {
            getDockerClient().stopContainerCmd(getContainerId()).withTimeout((int) gracePeriod.toSeconds()).exec();
        }
    }

    /** Waits for the tool to exit on its own and returns its exit code. */
    public long waitForExit(Duration timeout) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (true) {
            InspectContainerResponse.ContainerState state = getDockerClient().inspectContainerCmd(getContainerId()).exec().getState();
            if (!Boolean.TRUE.equals(state.getRunning())) {
                return state.getExitCodeLong() == null ? -1 : state.getExitCodeLong();
            }
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("Client tool " + name + " did not exit within " + timeout + ". Last output:\n" + tail());
            }
            Thread.sleep(POLL_INTERVAL.toMillis());
        }
    }

    @Override
    protected void containerIsStopping(InspectContainerResponse containerInfo) {
        try {
            // Only the end: a verifiable client prints a line per record, and reading a million
            // of them back through the container runtime takes longer than the test itself.
            cluster.retainCompanionLog("client-" + name + ".log", lastLines(RETAINED_LOG_LINES));
        } catch (RuntimeException e) {
            LOG.warn("Failed to read the logs of client tool {}", name, e);
        }
    }

    private String tail() {
        return lastLines(20);
    }

    /** The last {@code count} lines the tool printed, stdout and stderr interleaved. */
    private String lastLines(int count) {
        return ContainerLogs.tail(this, count, LOG_READ_TIMEOUT);
    }
}
