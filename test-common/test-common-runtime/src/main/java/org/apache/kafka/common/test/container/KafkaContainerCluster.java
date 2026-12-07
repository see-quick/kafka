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

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.test.JaasUtils;

import com.github.dockerjava.api.command.CreateContainerCmd;
import com.github.dockerjava.api.command.InspectContainerResponse;
import com.github.dockerjava.api.command.InspectVolumeResponse;
import com.github.dockerjava.api.exception.NotFoundException;
import com.github.dockerjava.api.model.Bind;
import com.github.dockerjava.api.model.Container;
import com.github.dockerjava.api.model.ContainerNetwork;
import com.github.dockerjava.api.model.ContainerPort;
import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.Volume;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.AbstractWaitStrategy;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitStrategy;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Manages a Kafka cluster running inside Docker containers via testcontainers.
 * Each node runs the repo-built Kafka Docker image using KRaft mode (no ZooKeeper).
 *
 * <p>This class handles:
 * <ul>
 *   <li>Container lifecycle (start, stop, per-broker stop/start)</li>
 *   <li>KRaft quorum configuration (process.roles, node.id, controller.quorum.voters)</li>
 *   <li>Listener configuration for inter-container and host-to-container communication</li>
 *   <li>Cluster formation across multiple containers on a shared Docker network</li>
 *   <li>SASL security protocol configuration for the client-facing listener</li>
 * </ul>
 *
 * <p>Advertised listeners are configured dynamically at container startup using
 * the testcontainers {@code containerIsStarting} lifecycle hook, which injects
 * a startup script with the correct Docker-mapped port before Kafka starts.
 */
public class KafkaContainerCluster implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaContainerCluster.class);

    public static final String DEFAULT_IMAGE = "apache/kafka:latest";

    /**
     * The single knob selecting which image container-based tests run on, e.g. a locally built
     * one on another base image. It applies to every such test rather than any particular flavour of them, so
     * it is deliberately not scoped to a feature (FIPS, upgrades, ...). Tests that must pin a
     * specific image do so through {@link org.apache.kafka.common.test.api.ClusterConfig}, and
     * cross-version tests opt out of the override entirely via
     * {@code @ClusterSystemTest(respectImageOverride = false)}.
     */
    public static final String IMAGE_PROPERTY = "kafka.systemtests.image";

    /**
     * Nodes whose JVM accepts a remote debugger, {@code all} or a comma-separated list of node
     * ids. The node runs with {@code KAFKA_DEBUG} (see {@code kafka-run-class.sh}) and its debug
     * port is published on host port 5005 + node id, so an IDE can attach to a known port; run
     * one test at a time with it, as parallel forks would bind the same ports.
     */
    public static final String DEBUG_NODES_PROPERTY = "kafka.systemtests.debug.nodes";

    /**
     * Log lines at ERROR or above, plus exception headers and their {@code Caused by} chain
     * without the stack frames.
     */
    private static final Pattern ERROR_LINE = Pattern.compile(
        "\\[[^\\]]*] (ERROR|FATAL) .*|(Caused by: )?[\\w.$]+(Exception|Error)\\b.*");
    private static final int MAX_ERROR_LINES = 12;
    // What KafkaRaftServer logs once the node is up, for brokers, controllers and combined nodes alike.
    private static final Pattern SERVER_STARTED = Pattern.compile("Kafka Server started");

    static final String STARTER_SCRIPT = "/tmp/start_kafka.sh";
    static final int KAFKA_PORT = 9092;
    private static final int CONTROLLER_PORT = 9093;
    private static final int DEBUG_PORT = 5005;
    static final int INTERNAL_PORT = 9094;
    static final int NETWORK_PORT = 9095;
    static final String CLUSTER_ID = "test-container-cluster-id-01";
    static final String DNS_PREFIX = "kafka-";
    // Label carrying the cluster's instance id on every node container.
    static final String CLUSTER_LABEL = "org.apache.kafka.systemtests.cluster";
    // Label carrying the cluster's instance id on every container that runs next to the nodes
    // (verifiable clients, Connect, Streams, the KDC). Separate from CLUSTER_LABEL because the
    // KDC starts before the nodes and must not count as a stray of a start attempt.
    static final String COMPANION_LABEL = "org.apache.kafka.systemtests.companion";
    static final String DATA_DIR = "/var/lib/kafka/data";
    private static final long HOST_PORT_RELEASE_TIMEOUT_MS = 30_000;
    private static final long KILL_TIMEOUT_MS = 30_000;
    // Controllers are numbered from 0 in both modes; with a standalone quorum this one starts as the only voter.
    private static final int FIRST_CONTROLLER_ID = 0;
    private static final Duration NODE_STARTUP_TIMEOUT = Duration.ofMinutes(2);
    // Lets start() create every node before waiting on any; see startNodes().
    private static final WaitStrategy NO_WAIT = new AbstractWaitStrategy() {
        @Override
        protected void waitUntilReady() {
        }
    };
    private static final long CLEAN_STOP_TIMEOUT_MS = 60_000;
    // 128 + SIGKILL: what a container reports when it was killed rather than exiting.
    private static final long SIGKILL_EXIT_CODE = 137;

    private final int numBrokers;
    private final int numControllers;
    private final boolean combined;
    private final KafkaNodeConfig nodeConfig;
    private final Network network;
    private final Map<Integer, GenericContainer<?>> containers;
    // Tracks which nodes are running internally rather than querying the Docker API
    // via container.isRunning(). After a Docker stop/start cycle the Docker daemon
    // can become temporarily unresponsive (NoHttpResponseException on localhost:2375),
    // which would cause bootstrapServers()/bootstrapControllers() to incorrectly
    // exclude brokers that are actually running.
    private final Set<Integer> runningNodeIds;
    // Nodes start() leaves unstarted, to be started later by startBroker, see deferNodes.
    private final Set<Integer> deferredNodeIds = ConcurrentHashMap.newKeySet();
    private final DockerImageName imageName;
    // Distinguishes this cluster's volumes from those of any other cluster in the same runtime.
    private final String instanceId = UUID.randomUUID().toString().substring(0, 8);
    // Each node's log dir lives on a named volume rather than in the container layer, so
    // replaceNode can re-create the node on another image over the same data. Allocated once per
    // createContainers pass, like the host ports below, and dropped again by recreateContainers.
    private final Map<Integer, String> dataVolumes = new HashMap<>();
    // The metadata log directory id of each controller for --initial-controllers, fixed for the
    // cluster's lifetime so a re-created node formats to the id the quorum already knows.
    private final Map<Integer, Uuid> controllerDirectoryIds = new HashMap<>();
    private final KafkaNetworkFaults networkFaults;
    // Volumes a removal could not delete yet, typically because a stray container of a failed
    // start attempt still held them; retried by every later removal, after the strays are gone.
    private final Set<String> pendingVolumeRemovals = new HashSet<>();
    // Bumped by every recreateContainers pass and part of the volume names, so a retry never
    // mounts a volume that a container from a failed attempt may still hold.
    private int volumeGeneration = 0;
    private final Map<Integer, Integer> brokerHostPorts = new HashMap<>();
    private final Map<Integer, Integer> controllerHostPorts = new HashMap<>();
    private final Map<Integer, Integer> debugHostPorts = new HashMap<>();
    private Path logDir;
    // Logs of companion containers (e.g. Connect workers) that stopped before the test outcome was
    // known, keyed by file name. Written with the node logs if a log dir is set.
    private final Map<String, String> companionLogs = new ConcurrentHashMap<>();
    // Files every node gets that were only known after the nodes were created, see mountOnEveryNode.
    private final Map<String, byte[]> sharedFiles = new ConcurrentHashMap<>();
    // Container id of the placeholder holding a killed node's address, by node id, see killNode.
    private final Map<Integer, String> deadNodePlaceholders = new ConcurrentHashMap<>();
    // The listeners nodes are created with; a test changes them between rolling restarts.
    private final BrokerListeners listeners;
    // Environment every node created from now on gets (e.g. a KDC's settings once one runs),
    // per node where it differs, and explicit overrides from restartNode(id, overrides).
    private final Map<String, String> sharedEnv = new ConcurrentHashMap<>();
    private final Map<Integer, Map<String, String>> sharedNodeEnv = new ConcurrentHashMap<>();
    private final Map<String, String> envOverrides = new ConcurrentHashMap<>();

    @SuppressWarnings("resource")
    public KafkaContainerCluster(int numBrokers, int numControllers, boolean combined,
                                  KafkaNodeConfig nodeConfig,
                                  String containerImage) {
        this.numBrokers = numBrokers;
        this.numControllers = numControllers;
        for (int id = 0; id < numControllers; id++) {
            controllerDirectoryIds.put(id, Uuid.randomUuid());
        }
        this.combined = combined;
        this.nodeConfig = nodeConfig;
        this.network = Network.newNetwork();
        this.containers = new TreeMap<>();
        this.runningNodeIds = ConcurrentHashMap.newKeySet();

        this.imageName = DockerImageName.parse(containerImage != null ? containerImage : defaultImage());
        this.networkFaults = new KafkaNetworkFaults(network, instanceId, containers, nodeConfig.networkFaults());
        this.listeners = new BrokerListeners(nodeConfig.securityProtocol(), initialMechanisms(nodeConfig));

        createContainers();
    }

    /**
     * The SASL mechanisms the client listeners accept at first: the client's, plus whatever the
     * server properties enable or use between brokers (e.g. PLAIN clients over GSSAPI
     * inter-broker, a row of ducktape's replication_test). Empty for non-SASL listeners.
     */
    private static List<String> initialMechanisms(KafkaNodeConfig nodeConfig) {
        if (!BrokerListeners.isSasl(nodeConfig.securityProtocol())) {
            return List.of();
        }
        Set<String> mechanisms = new LinkedHashSet<>();
        if (nodeConfig.saslMechanism() != null) {
            mechanisms.add(nodeConfig.saslMechanism());
        }
        String enabled = nodeConfig.serverProperties().getOrDefault("sasl.enabled.mechanisms", "");
        Arrays.stream(enabled.split(",")).map(String::trim).filter(m -> !m.isEmpty()).forEach(mechanisms::add);
        String interBroker = nodeConfig.serverProperties().get("sasl.mechanism.inter.broker.protocol");
        if (interBroker != null) {
            mechanisms.add(interBroker);
        }
        return new ArrayList<>(mechanisms);
    }

    /** The listeners nodes are created with, for a test that changes them between rolling restarts. */
    public BrokerListeners listeners() {
        return listeners;
    }

    /** Environment every node created from now on gets, e.g. a KDC's settings once one was started mid-test. */
    public void addSharedEnv(String key, String value) {
        sharedEnv.put(key, value);
    }

    /** {@link #addSharedEnv} for one node. */
    public void addSharedEnvForNode(int nodeId, String key, String value) {
        sharedNodeEnv.computeIfAbsent(nodeId, id -> new ConcurrentHashMap<>()).put(key, value);
    }

    /** A {@code KAFKA_*} setting every node created from now on gets last, over everything else. */
    public void putEnvOverride(String key, String value) {
        envOverrides.put(key, value);
    }

    /**
     * The image to use when nothing pins one explicitly. Tests that start a bare container of
     * their own (rather than a whole cluster) should use this so they land on the same image as
     * the rest of the run.
     */
    public static String defaultImage() {
        return System.getProperty(IMAGE_PROPERTY, DEFAULT_IMAGE);
    }

    private static boolean debugEnabled(int nodeId) {
        String nodes = System.getProperty(DEBUG_NODES_PROPERTY, "").trim();
        return "all".equals(nodes) || Arrays.stream(nodes.split(",")).map(String::trim).anyMatch(String.valueOf(nodeId)::equals);
    }

    @SuppressWarnings("resource")
    private void createContainers() {
        int totalNodes = combined ? Math.max(numBrokers, numControllers) : numBrokers + numControllers;
        for (int nodeId = 0; nodeId < totalNodes; nodeId++) {
            containers.put(nodeId, createNode(nodeId, imageName));
        }
    }

    /**
     * Builds the container for one node. Its host ports and data volume are allocated the first
     * time the node is created and reused by {@link #replaceNode}, so a re-created node keeps the
     * advertised listener its clients hold and the log dir it already formatted.
     */
    private KafkaNode createNode(int nodeId, DockerImageName image) {
        KafkaNodeRole role = getNodeRole(nodeId);
        Map<String, String> config = buildNodeConfig(nodeId, role, buildQuorumVoters());
        // Applied after the cluster's own computed defaults (e.g. the PLAINTEXT-only
        // internal/controller protocol map) so callers can override them, for example to
        // configure ssl.* properties for the external listener.
        config.putAll(nodeConfig.extraEnvForNode(nodeId));
        config.putAll(sharedEnv);
        config.putAll(sharedNodeEnv.getOrDefault(nodeId, Map.of()));
        config.putAll(envOverrides);

        Map<String, String> advertised = new LinkedHashMap<>();
        if (role.isBroker()) {
            for (String listener : listeners.brokerPorts().keySet()) {
                if (!Listener.EXTERNAL.equals(listener)) {
                    advertised.put(listener, nodeAddress(nodeId, listener));
                }
            }
        }
        KafkaNode container = new KafkaNode(image, nodeId, role, nodeConfig.filesToMountForNode(nodeId))
            .withAdvertisedAddresses(advertised);
        if (nodeConfig.dynamicQuorum()) {
            container.withDynamicQuorum(nodeAddress(nodeId, Listener.CONTROLLER), formatArgs(nodeId));
        }
        sharedFiles.forEach(container::addFileToMount);

        container
            .withNetwork(network)
            .withNetworkAliases(DNS_PREFIX + nodeId)
            .withEnv(Collections.unmodifiableMap(config));

        // Fixed host ports rather than withExposedPorts: stopBroker/startBroker restart the
        // same container, and Docker hands out a fresh ephemeral port on each start, which
        // would orphan the advertised listener and the cached mapped port. Ports are allocated
        // per createContainers pass, so a retry via recreateContainers gets fresh ones.
        if (role.isBroker()) {
            container.withFixedPort(brokerHostPorts.computeIfAbsent(nodeId, id -> findFreePort()), KAFKA_PORT);
        }
        if (role.isController()) {
            container.withFixedPort(controllerHostPorts.computeIfAbsent(nodeId, id -> findFreePort()), CONTROLLER_PORT);
        }
        if (debugEnabled(nodeId)) {
            int debugPort = debugHostPorts.computeIfAbsent(nodeId, id -> DEBUG_PORT + id);
            // address *:<port> so the JVM listens on the container's interface, not only on its loopback.
            container.withEnv("KAFKA_DEBUG", "y").withEnv("JAVA_DEBUG_PORT", "*:" + DEBUG_PORT);
            container.withFixedPort(debugPort, DEBUG_PORT);
            LOG.info("Node {} accepts a remote JVM debugger on localhost:{}", nodeId, debugPort);
        }

        String dataVolume = dataVolumes.computeIfAbsent(nodeId,
            id -> "kafka-systemtest-" + instanceId + "-g" + volumeGeneration + "-node-" + id);
        container
            // Lets removeLabelledContainers find this node's containers, including ones the
            // runtime created but whose id never reached testcontainers.
            .withLabel(CLUSTER_LABEL, instanceId)
            // A named volume for the log dir; the runtime creates it on first use. withBinds
            // replaces the (empty) bind list rather than appending, which is fine here.
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withBinds(new Bind(dataVolume, new Volume(DATA_DIR))))
            .withCreateContainerCmdModifier(ContainerUtils::logToFile)
            // Dot-separated so log frameworks treat these as children of "kafka-container"
            // and a single logger config covers every node.
            .withLogConsumer(ContainerLogs.toLogger("kafka-container." + nodeId, DNS_PREFIX + nodeId))
            .withCommand("sh", "-c",
                // exec so Kafka, not this shell, is PID 1 and gets the stop's SIGTERM: bash 5.1+
                // execs a trailing command by itself, older versions (e.g. 4.4) do not.
                "while [ ! -f " + STARTER_SCRIPT + " ]; do sleep 0.1; done; exec " + STARTER_SCRIPT)
            .waitingFor(Wait.forListeningPort()
                .withStartupTimeout(NODE_STARTUP_TIMEOUT));

        return container;
    }

    /**
     * Re-creates one node on another image over its existing data volume, keeping its node id,
     * network alias and host ports: what a rolling upgrade does to a broker, or a downgrade once
     * the metadata version has been lowered first. The old container is removed. The new one
     * does not format storage, the volume already carries this node's meta.properties, so the
     * cluster id and node id it is given must be the same, which {@link #createNode} guarantees.
     */
    public void replaceNode(int nodeId, String image) {
        recreateNode(nodeId, DockerImageName.parse(image), "-before-replace");
    }

    /**
     * Re-creates one node on its own image, over its data volume and host ports, picking up the
     * current {@link #listeners()} and environment: a restart with a changed configuration, as
     * ducktape's {@code restart_node} after the test changed the service's config.
     */
    public void restartNode(int nodeId) {
        GenericContainer<?> current = containers.get(nodeId);
        if (current == null) {
            throw new IllegalArgumentException("Unknown nodeId " + nodeId);
        }
        recreateNode(nodeId, DockerImageName.parse(current.getDockerImageName()), "-before-restart");
    }

    private void recreateNode(int nodeId, DockerImageName image, String logSuffix) {
        GenericContainer<?> current = containers.get(nodeId);
        if (current == null) {
            throw new IllegalArgumentException("Unknown nodeId " + nodeId);
        }
        LOG.info("Re-creating node {} ({} -> {})", nodeId, current.getDockerImageName(), image);
        collectLog(nodeId, current, logSuffix);
        // A controlled shutdown first (testcontainers' stop kills), so the node leaves its ISRs and
        // hands off leadership before it goes: what makes a restart rolling rather than an outage,
        // and what lets the callers' under-replication waits mean something.
        if (isContainerRunning(current)) {
            ContainerUtils.retryOnDockerFailure(() ->
                DockerClientFactory.lazyClient().stopContainerCmd(current.getContainerId())
                    .withTimeout((int) (CLEAN_STOP_TIMEOUT_MS / 1000)).exec(),
                "stop node " + nodeId);
        }
        runningNodeIds.remove(nodeId);
        stopAndRemove(nodeId, current);
        removeDeadNodePlaceholder(nodeId);
        waitForHostPortsFree(nodeId);

        // Same retry shape as start(): a fresh container per attempt, since a failed one may have
        // been created against a port or alias the runtime had not fully released yet.
        RuntimeException lastFailure = null;
        for (int attempt = 1; attempt <= ContainerUtils.MAX_DOCKER_RETRIES; attempt++) {
            KafkaNode replacement = createNode(nodeId, image);
            containers.put(nodeId, replacement);
            try {
                replacement.start();
                // The listening-port wait passes as soon as the runtime forwards the host port,
                // before Kafka is up; the server's own log line is what says it started.
                awaitServerStarted(nodeId, replacement, 0);
                runningNodeIds.add(nodeId);
                return;
            } catch (RuntimeException e) {
                lastFailure = e;
                // The cause chain is spelled out because the test log pattern drops stack traces.
                LOG.warn("Node {} failed to start on {} (attempt {}/{}): {}; container state: {}; output:{}{}",
                    nodeId, image, attempt, ContainerUtils.MAX_DOCKER_RETRIES, causeChain(e), describeState(replacement),
                    System.lineSeparator(), safeLogs(replacement));
                stopAndRemove(nodeId, replacement);
                waitForHostPortsFree(nodeId);
                if (attempt < ContainerUtils.MAX_DOCKER_RETRIES) {
                    long backoff = ContainerUtils.DOCKER_RETRY_INITIAL_BACKOFF_MS * (1L << (attempt - 1));
                    try {
                        Thread.sleep(backoff);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("Interrupted while retrying to start node " + nodeId, ie);
                    }
                }
            }
        }
        throw new RuntimeException("Failed to re-create node " + nodeId + " on image " + image + " after "
            + ContainerUtils.MAX_DOCKER_RETRIES + " attempts", lastFailure);
    }

    /**
     * Blocks until the node's fixed host ports can be bound again. The runtime's port forwarder
     * (gvproxy on a podman machine, rootlessport on rootless podman) lets go of a removed
     * container's ports a moment after the removal returns; a replacement created inside that
     * window either fails with "address already in use" or comes up without its forward.
     */
    private void waitForHostPortsFree(int nodeId) {
        List<Integer> ports = Stream.of(brokerHostPorts.get(nodeId), controllerHostPorts.get(nodeId), debugHostPorts.get(nodeId))
            .filter(Objects::nonNull)
            .toList();
        for (int port : ports) {
            long deadline = System.currentTimeMillis() + HOST_PORT_RELEASE_TIMEOUT_MS;
            while (true) {
                try (ServerSocket probe = new ServerSocket(port)) {
                    break;
                } catch (IOException e) {
                    if (System.currentTimeMillis() > deadline) {
                        throw new IllegalStateException("Host port " + port + " of node " + nodeId + " is still bound "
                            + HOST_PORT_RELEASE_TIMEOUT_MS + "ms after its container was removed", e);
                    }
                    try {
                        Thread.sleep(200);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("Interrupted while waiting for host port " + port, ie);
                    }
                }
            }
        }
    }

    private static String causeChain(Throwable t) {
        StringBuilder chain = new StringBuilder();
        for (Throwable cause = t; cause != null; cause = cause.getCause()) {
            if (!chain.isEmpty()) {
                chain.append(" <- ");
            }
            chain.append(cause);
        }
        return chain.toString();
    }

    private static String describeState(GenericContainer<?> container) {
        String containerId = container.getContainerId();
        if (containerId == null) {
            return "<never created>";
        }
        try {
            return describeState(inspectState(containerId));
        } catch (Exception e) {
            return "<inspect failed: " + e + ">";
        }
    }

    private static String describeState(InspectContainerResponse.ContainerState state) {
        return "status=" + state.getStatus() + " exitCode=" + state.getExitCodeLong() + " error=" + state.getError();
    }

    private static InspectContainerResponse.ContainerState inspectState(String containerId) {
        return DockerClientFactory.lazyClient().inspectContainerCmd(containerId).exec().getState();
    }

    /**
     * Describes each broker the cluster expects to be running whose container has exited: its
     * state and the error its output ends on. Empty while every expected broker is up, and a
     * broker whose state cannot be inspected counts as up, so a flaky daemon call cannot fail a
     * cluster that is fine. A broker that dies during startup (unusable TLS material, a security
     * provider missing under FIPS) never becomes ready, so a readiness wait can stop as soon as
     * this is non-empty and name the cause; the full output is already streamed to the
     * {@code kafka-container.<id>} logger, this is the pointer into it.
     */
    public List<String> exitedBrokers() {
        List<String> exited = new ArrayList<>();
        for (Map.Entry<Integer, GenericContainer<?>> entry : containers.entrySet()) {
            int nodeId = entry.getKey();
            GenericContainer<?> container = entry.getValue();
            if (!getNodeRole(nodeId).isBroker() || !runningNodeIds.contains(nodeId) || container.getContainerId() == null) {
                continue;
            }
            InspectContainerResponse.ContainerState state;
            try {
                state = inspectState(container.getContainerId());
            } catch (Exception e) {
                LOG.debug("Could not inspect broker {}: {}", nodeId, e.toString());
                continue;
            }
            if (Boolean.TRUE.equals(state.getRunning())) {
                continue;
            }
            String logs;
            try {
                logs = container.getLogs();
            } catch (Exception e) {
                logs = "";
            }
            exited.add("broker " + nodeId + " (" + describeState(state) + ")" + lastErrorLines(logs));
        }
        return exited;
    }

    /**
     * The last error lines of a container's output, formatted as a continuation of a message
     * (": " then one indented line each), or empty when the output has none. Enough to name
     * what killed a broker without repeating its whole output.
     */
    static String lastErrorLines(String logs) {
        List<String> lines = new ArrayList<>();
        for (String line : logs.split("\\R")) {
            if (ERROR_LINE.matcher(line).matches()) {
                lines.add(line);
            }
        }
        if (lines.isEmpty()) {
            return "";
        }
        String indent = System.lineSeparator() + "    ";
        return lines.subList(Math.max(0, lines.size() - MAX_ERROR_LINES), lines.size()).stream()
            .collect(Collectors.joining(indent, ":" + indent, ""));
    }

    /** A free host port, for a fixed binding that survives a container's stop/start (see {@link KafkaNode#withFixedPort}). */
    /**
     * A host port for a fixed binding: one nothing on the host listens on and the container
     * runtime has not published for another container. The second check matters on Docker
     * without its userland proxy, where a published port has no listener on the host, so the
     * first check alone can hand out a port the runtime then refuses as already allocated.
     */
    static int findFreePort() {
        Set<Integer> published = publishedPorts();
        for (int attempt = 0; attempt < 20; attempt++) {
            int port;
            try (ServerSocket socket = new ServerSocket(0)) {
                port = socket.getLocalPort();
            } catch (IOException e) {
                throw new RuntimeException("Could not allocate a free host port", e);
            }
            if (!published.contains(port)) {
                return port;
            }
        }
        throw new IllegalStateException("Could not find a host port the container runtime has not published");
    }

    /** Every host port the runtime publishes for a container, running or not; empty if it cannot say. */
    private static Set<Integer> publishedPorts() {
        try {
            return DockerClientFactory.lazyClient().listContainersCmd().withShowAll(true).exec().stream()
                .flatMap(container -> container.getPorts() == null ? Stream.empty() : Arrays.stream(container.getPorts()))
                .map(ContainerPort::getPublicPort)
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
        } catch (RuntimeException e) {
            LOG.debug("Could not list the container runtime's published ports", e);
            return Set.of();
        }
    }

    private KafkaNodeRole getNodeRole(int nodeId) {
        if (combined) {
            boolean isBroker = nodeId < numBrokers;
            boolean isController = nodeId < numControllers;
            if (isBroker && isController) return KafkaNodeRole.COMBINED;
            if (isBroker) return KafkaNodeRole.BROKER;
            return KafkaNodeRole.CONTROLLER;
        } else {
            if (nodeId < numControllers) return KafkaNodeRole.CONTROLLER;
            return KafkaNodeRole.BROKER;
        }
    }

    /**
     * The {@code kafka-storage format} options of a dynamic quorum: with {@code initialControllers}
     * every controller gets the same full voter list, each formatting its metadata log dir with
     * its own directory id from it; with {@code standalone} controller 0 is the only voter.
     */
    private String formatArgs(int nodeId) {
        if (nodeConfig.initialControllers()) {
            return "--initial-controllers " + IntStream.range(0, numControllers)
                .mapToObj(id -> id + "@" + nodeAddress(id, Listener.CONTROLLER) + ":" + controllerDirectoryIds.get(id))
                .collect(Collectors.joining(","));
        }
        return nodeId == FIRST_CONTROLLER_ID ? "--standalone" : "--no-initial-controllers";
    }

    private String bootstrapControllerAddresses() {
        return IntStream.range(0, numControllers)
            .mapToObj(id -> nodeAddress(id, Listener.CONTROLLER))
            .collect(Collectors.joining(","));
    }

    /**
     * Where other controllers reach {@code controllerId}'s CONTROLLER listener, for
     * {@code AddRaftVoter}: its alias, or its Toxiproxy route.
     */
    public String controllerAddress(int controllerId) {
        return nodeAddress(controllerId, Listener.CONTROLLER);
    }

    private String buildQuorumVoters() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < numControllers; i++) {
            if (!sb.isEmpty()) sb.append(",");
            sb.append(i).append("@").append(nodeAddress(i, Listener.CONTROLLER));
        }
        return sb.toString();
    }

    private Map<String, String> buildNodeConfig(int nodeId, KafkaNodeRole role, String quorumVoters) {
        Map<String, String> config = new HashMap<>();

        config.put(KafkaEnvVars.NODE_ID, String.valueOf(nodeId));
        config.put(KafkaEnvVars.PROCESS_ROLES, role.getProcessRoles());
        if (nodeConfig.dynamicQuorum()) {
            config.put(KafkaEnvVars.CONTROLLER_QUORUM_BOOTSTRAP_SERVERS, bootstrapControllerAddresses());
        } else {
            config.put(KafkaEnvVars.CONTROLLER_QUORUM_VOTERS, quorumVoters);
        }
        config.put(KafkaEnvVars.CLUSTER_ID, CLUSTER_ID);

        putListenerEnv(role, config);

        config.put(KafkaEnvVars.CONTROLLER_LISTENER_NAMES, Listener.CONTROLLER);
        config.put(KafkaEnvVars.LOG_DIRS, String.join(",", role.isBroker() ? logDirs(nodeConfig.disksPerBroker()) : List.of(DATA_DIR)));
        config.put(KafkaEnvVars.OFFSETS_TOPIC_REPLICATION_FACTOR, String.valueOf(Math.min(numBrokers, 3)));
        config.put(KafkaEnvVars.GROUP_INITIAL_REBALANCE_DELAY_MS, "0");
        config.put(KafkaEnvVars.TRANSACTION_STATE_LOG_MIN_ISR, "1");
        config.put(KafkaEnvVars.TRANSACTION_STATE_LOG_REPLICATION_FACTOR, String.valueOf(Math.min(numBrokers, 3)));
        // The share group state topic defaults to 3 replicas and 2 in sync, which a cluster of
        // fewer brokers cannot create or write; ducktape's broker template sets the same.
        config.put(KafkaEnvVars.SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR, String.valueOf(Math.min(numBrokers, 3)));
        config.put(KafkaEnvVars.SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR, "1");

        if (role.isBroker()) {
            putSaslEnv(nodeId, config);
        }

        for (Map.Entry<String, String> entry : nodeConfig.serverProperties().entrySet()) {
            config.put("KAFKA_" + entry.getKey().replace(".", "_").toUpperCase(Locale.ROOT), entry.getValue());
        }
        if (listeners.interBrokerExplicit()) {
            putInterBrokerOverride(config);
        }

        return config;
    }

    /** The listeners a node binds and their protocols, from the plan. */
    private void putListenerEnv(KafkaNodeRole role, Map<String, String> config) {
        StringBuilder protocolMap = new StringBuilder();
        for (Map.Entry<String, String> entry : listeners.protocolMap().entrySet()) {
            protocolMap.append(protocolMap.length() == 0 ? "" : ",").append(entry.getKey()).append(':').append(entry.getValue());
        }
        if (role.isBroker()) {
            Map<String, Integer> ports = new LinkedHashMap<>(listeners.brokerPorts());
            if (role.isController()) {
                ports.put(Listener.CONTROLLER, CONTROLLER_PORT);
            }
            StringBuilder bound = new StringBuilder();
            for (Map.Entry<String, Integer> entry : ports.entrySet()) {
                bound.append(bound.length() == 0 ? "" : ",").append(entry.getKey()).append("://0.0.0.0:").append(entry.getValue());
            }
            config.put(KafkaEnvVars.LISTENERS, bound.toString());

            // KAFKA_ADVERTISED_LISTENERS is NOT set here — it is injected by the
            // containerIsStarting() hook with the correct Docker-mapped host port.

            config.put(KafkaEnvVars.LISTENER_SECURITY_PROTOCOL_MAP, protocolMap.toString());
            config.put(KafkaEnvVars.INTER_BROKER_LISTENER_NAME, listeners.interBrokerListener());
        } else {
            config.put(KafkaEnvVars.LISTENERS, Listener.CONTROLLER + "://0.0.0.0:" + CONTROLLER_PORT);
            // The broker listeners are named here although a controller binds none of them, so that
            // server properties naming one (e.g. inter.broker.listener.name) validate on every node.
            config.put(KafkaEnvVars.LISTENER_SECURITY_PROTOCOL_MAP, protocolMap.toString());
        }

    }

    /**
     * A test moved inter-broker traffic after the cluster was configured; that wins over the
     * server properties the cluster started with.
     */
    private void putInterBrokerOverride(Map<String, String> config) {
        config.put(KafkaEnvVars.INTER_BROKER_LISTENER_NAME, listeners.interBrokerListener());
        if (listeners.interBrokerMechanism() != null) {
            config.put("KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL", listeners.interBrokerMechanism());
        } else {
            config.remove("KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL");
        }
    }

    /**
     * The SASL settings of a broker from the listener plan: every mechanism any listener accepts,
     * which mechanisms each SASL listener accepts, and a login per listener and mechanism. A
     * GSSAPI login accepts as {@code kafka/<host>}, the host being how clients dial that listener:
     * {@code localhost} on EXTERNAL (the test JVM through a host port), the node's alias elsewhere.
     */
    private void putSaslEnv(int nodeId, Map<String, String> config) {
        for (String listener : listeners.mutualTlsListeners()) {
            config.put("KAFKA_LISTENER_NAME_" + listener + "_SSL_CLIENT_AUTH", "required");
        }
        List<String> all = listeners.allMechanisms();
        if (all.isEmpty()) {
            return;
        }
        config.put(KafkaEnvVars.SASL_ENABLED_MECHANISMS, String.join(",", all));
        if (listeners.interBrokerMechanism() != null) {
            config.put("KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL", listeners.interBrokerMechanism());
        }
        for (Map.Entry<String, List<String>> entry : listeners.saslListeners().entrySet()) {
            String listener = entry.getKey();
            config.put("KAFKA_LISTENER_NAME_" + listener + "_SASL_ENABLED_MECHANISMS", String.join(",", entry.getValue()));
            for (String mechanism : entry.getValue()) {
                // KafkaDockerWrapper.getServerConfigsFromEnv converts "_" -> "." then "..." -> "-"
                // then ".." -> "_", so a literal hyphen in the resulting property name (as in
                // "scram-sha-512") must be encoded as three underscores here, not two.
                String envMechanism = mechanism.replace("-", "___");
                config.put("KAFKA_LISTENER_NAME_" + listener + "_" + envMechanism + "_SASL_JAAS_CONFIG",
                    listenerJaasConfig(listener, mechanism, nodeId));
            }
        }
    }

    private static String listenerJaasConfig(String listener, String mechanism, int nodeId) {
        if ("PLAIN".equals(mechanism)) {
            return "org.apache.kafka.common.security.plain.PlainLoginModule required "
                + "username=\"" + JaasUtils.KAFKA_PLAIN_ADMIN + "\" "
                + "password=\"" + JaasUtils.KAFKA_PLAIN_ADMIN_PASSWORD + "\" "
                + "user_" + JaasUtils.KAFKA_PLAIN_ADMIN + "=\"" + JaasUtils.KAFKA_PLAIN_ADMIN_PASSWORD + "\" "
                + "user_" + JaasUtils.KAFKA_PLAIN_USER1 + "=\"" + JaasUtils.KAFKA_PLAIN_USER1_PASSWORD + "\";";
        }
        if (mechanism.startsWith("SCRAM-")) {
            return "org.apache.kafka.common.security.scram.ScramLoginModule required;";
        }
        if ("GSSAPI".equals(mechanism)) {
            String host = Listener.EXTERNAL.equals(listener) ? "localhost" : DNS_PREFIX + nodeId;
            return ContainerKerberosManager.brokerJaasConfig(host);
        }
        throw new IllegalArgumentException("No broker login for SASL mechanism " + mechanism);
    }

    private boolean isSaslProtocol() {
        return nodeConfig.securityProtocol() == SecurityProtocol.SASL_PLAINTEXT
            || nodeConfig.securityProtocol() == SecurityProtocol.SASL_SSL;
    }

    /**
     * Starts all containers in the cluster in parallel.
     *
     * <p>Parallel startup is required for multi-node KRaft clusters: each node's
     * broker port only opens after a controller quorum forms, which requires a
     * majority of controllers to be running simultaneously. Sequential startup
     * would cause the first node to timeout waiting for a quorum that can never form.
     *
     * <p>Each container's advertised listeners are configured automatically via
     * the {@code containerIsStarting} lifecycle hook before Kafka starts.
     */
    public void start() {
        LOG.info("Starting Kafka container cluster with {} brokers and {} controllers (combined={}, protocol={})",
            numBrokers, numControllers, combined, nodeConfig.securityProtocol());

        networkFaults.start(proxiedListeners());
        Exception lastException = null;
        for (int attempt = 1; attempt <= ContainerUtils.MAX_DOCKER_RETRIES; attempt++) {
            try {
                startNodes();
                List<Container> strays = strayContainers();
                if (!strays.isEmpty()) {
                    // The nodes may already have formed a cluster with the stray, which shares
                    // their aliases on the network; only a fresh attempt is trustworthy.
                    throw new ExecutionException(new IllegalStateException("Container(s) "
                        + strays.stream().map(Container::getId).collect(Collectors.toList())
                        + " of an earlier start attempt came up next to the nodes"));
                }
                lastException = null;
                break;
            } catch (ExecutionException | RuntimeException e) {
                lastException = e;
                logContainerOutput(attempt);
                if (attempt < ContainerUtils.MAX_DOCKER_RETRIES) {
                    long backoff = ContainerUtils.DOCKER_RETRY_INITIAL_BACKOFF_MS * (1L << (attempt - 1));
                    // The cause chain is spelled out because the test log pattern drops stack traces.
                    LOG.warn("Failed to start Kafka containers (attempt {}/{}), retrying in {}ms: {}",
                        attempt, ContainerUtils.MAX_DOCKER_RETRIES, backoff, causeChain(e));
                    recreateContainers();
                    try {
                        Thread.sleep(backoff);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("Interrupted while retrying container startup", ie);
                    }
                }
            }
        }
        if (lastException != null) {
            ContainerUtils.logDockerDaemonDiagnostics();
            throw new RuntimeException("Failed to start Kafka containers after " + ContainerUtils.MAX_DOCKER_RETRIES + " attempts", lastException);
        }

        for (int nodeId : containers.keySet()) {
            if (!deferredNodeIds.contains(nodeId)) {
                runningNodeIds.add(nodeId);
            }
        }

        if (isSaslProtocol() && nodeConfig.saslMechanism() != null && nodeConfig.saslMechanism().startsWith("SCRAM-")) {
            createScramUsers();
        }

        LOG.info("Kafka container cluster started. Bootstrap servers: {}", bootstrapServers());
    }

    /**
     * Creates and starts the nodes one at a time, then waits for each to listen. The nodes still
     * boot concurrently, only the runtime API calls are serialized: podman's machine forwarding on
     * macOS (gvproxy) loses requests when several arrive at once, which a parallel start of every
     * node did on most clusters, each lost create later surfacing as a stray container.
     */
    private void startNodes() {
        for (Map.Entry<Integer, GenericContainer<?>> entry : containers.entrySet()) {
            if (!deferredNodeIds.contains(entry.getKey())) {
                entry.getValue().setWaitStrategy(NO_WAIT);
                entry.getValue().start();
            }
        }
        for (Map.Entry<Integer, GenericContainer<?>> entry : containers.entrySet()) {
            if (!deferredNodeIds.contains(entry.getKey())) {
                Wait.forListeningPort().withStartupTimeout(NODE_STARTUP_TIMEOUT).waitUntilReady(entry.getValue());
            }
        }
    }

    /**
     * Leaves {@code nodeIds} out of {@link #start()}: ducktape's {@code nodes_to_skip}, for a
     * controller that joins a dynamic quorum only later. Such a node is created (its ports, volume
     * and, in a dynamic quorum, {@code --no-initial-controllers} format are allocated as for any
     * other) and started on its first {@link #startBroker(int)}. Call before {@link #start()}.
     */
    public void deferNodes(Set<Integer> nodeIds) {
        for (int nodeId : nodeIds) {
            if (!containers.containsKey(nodeId)) {
                throw new IllegalArgumentException("Unknown nodeId " + nodeId);
            }
            if (runningNodeIds.contains(nodeId)) {
                throw new IllegalStateException("Node " + nodeId + " is already running");
            }
        }
        deferredNodeIds.addAll(nodeIds);
    }

    /** How many brokers are expected to be up: those started and not stopped, killed or deferred. */
    public int runningBrokerCount() {
        return (int) runningNodeIds.stream().filter(id -> getNodeRole(id).isBroker()).count();
    }

    void createScramUsers() {
        GenericContainer<?> brokerContainer = containers.entrySet().stream()
            .filter(e -> getNodeRole(e.getKey()).isBroker())
            .map(Map.Entry::getValue)
            .findFirst()
            .orElseThrow(() -> new RuntimeException("No broker container found"));

        createScramUser(brokerContainer, JaasUtils.KAFKA_SCRAM_ADMIN, JaasUtils.KAFKA_SCRAM_ADMIN_PASSWORD);
    }

    private void createScramUser(GenericContainer<?> container, String username, String password) {
        try {
            var result = container.execInContainer(
                "/opt/kafka/bin/kafka-configs.sh",
                "--bootstrap-server", "localhost:" + INTERNAL_PORT,
                "--alter",
                // ConfigCommand's SCRAM value regex is "(?:iterations=N,)?password=(.*)" with a
                // greedy password group, so iterations MUST precede password here — reversing the
                // order silently stores "<password>,iterations=4096" as the password instead.
                "--add-config", nodeConfig.saslMechanism() + "=[iterations=4096,password=" + password + "]",
                "--entity-type", "users",
                "--entity-name", username
            );
            if (result.getExitCode() != 0) {
                throw new RuntimeException("Failed to create SCRAM user " + username
                    + ": " + result.getStderr());
            }
            LOG.info("Created SCRAM user: {}", username);
        } catch (Exception e) {
            throw new RuntimeException("Failed to create SCRAM user " + username, e);
        }
    }

    /**
     * Sets the directory where container logs will be collected on stop.
     */
    public void setLogDir(Path logDir) {
        this.logDir = logDir;
    }

    /**
     * Stops all containers in the cluster, collecting logs beforehand if a log directory is set.
     *
     * <p>The network is closed only after every container is stopped (and thereby removed), the
     * same order the {@code ResourceReaper} shutdown hook uses. Closing it before the containers
     * makes the reaper fail with "network not found" on containers still attached to it. Leaving
     * it to the shutdown hook alone is not enough either: a JVM that is killed, or one where Ryuk
     * cannot run (podman), leaks one network per cluster, and a test run of a few dozen clusters
     * then exhausts the runtime's subnet pool ("all predefined address pools have been fully
     * subnetted").
     */
    public void stop() {
        LOG.info("Stopping Kafka container cluster");
        collectLogs();
        runningNodeIds.clear();
        for (Map.Entry<Integer, GenericContainer<?>> entry : containers.entrySet()) {
            try {
                stopAndRemove(entry.getKey(), entry.getValue());
            } catch (Exception e) {
                LOG.warn("Error removing container of node {}", entry.getKey(), e);
            }
        }
        try {
            removeLabelledContainers();
        } catch (RuntimeException e) {
            LOG.warn("Could not remove the stray containers of cluster {}; any left behind stay until the reaper runs", instanceId, e);
        }
        networkFaults.stop();
        removeCompanionContainers();
        removeDataVolumes(true);
        try {
            network.close();
        } catch (Exception e) {
            LOG.warn("Error removing network", e);
        }
    }

    /**
     * Stops and removes a node's container, and only returns once the runtime no longer knows it.
     * Testcontainers' own {@code stop()} logs a failed removal at TRACE and carries on, and under
     * podman the removal issued right after the kill does fail now and then. A container left
     * behind that way still holds the node's host ports and data volume: the next container bound
     * to that port fails with "address already in use" and the volume cannot be removed.
     */
    private void stopAndRemove(int nodeId, GenericContainer<?> container) {
        String containerId = container.getContainerId();
        try {
            container.stop();
        } catch (Exception e) {
            LOG.warn("Error stopping node {}", nodeId, e);
        }
        if (containerId == null) {
            return;
        }
        ContainerUtils.retryOnDockerFailure(() -> {
            try {
                DockerClientFactory.lazyClient().removeContainerCmd(containerId).withForce(true).withRemoveVolumes(true).exec();
            } catch (NotFoundException e) {
                return;
            }
            try {
                DockerClientFactory.lazyClient().inspectContainerCmd(containerId).exec();
            } catch (NotFoundException e) {
                return;
            }
            throw new IllegalStateException("Container " + containerId + " of node " + nodeId + " is still present after removal");
        }, "remove container of node " + nodeId);
    }

    /**
     * Force-removes every container carrying this cluster's label, whether or not testcontainers
     * knows it. When a create or start call fails on the client side after the runtime has acted
     * on it (podman's API dropping the response, {@code NoHttpResponseException}), the container
     * runs on without testcontainers ever getting its id, so {@link #stopAndRemove} cannot see it,
     * and it keeps its data volume locked for whichever broker mounts it next.
     */
    private void removeLabelledContainers() {
        // Not best effort: a container left behind keeps its kafka-<id> alias on the cluster's
        // network, so the retry's nodes would resolve each other to it half the time and join
        // the stray cluster (seen as DUPLICATE_BROKER_REGISTRATION). The same transient API
        // failure that failed the start can fail this listing, hence the retries; if it still
        // cannot be listed, failing beats running on a network that may hold a second cluster.
        removeContainers(listLabelledContainers());
    }

    /**
     * Force-removes whatever companion containers are still around, which a test closes itself
     * unless it died first. Best effort: a container left here only costs resources, it cannot
     * join the next cluster, which gets its own network.
     */
    private void removeCompanionContainers() {
        try {
            removeContainers(DockerClientFactory.lazyClient().listContainersCmd()
                .withShowAll(true)
                .withLabelFilter(Map.of(COMPANION_LABEL, instanceId))
                .exec());
        } catch (RuntimeException e) {
            LOG.warn("Could not list the companion containers of cluster {}", instanceId, e);
        }
    }

    /** The current container of each node, by container id, named {@code kafka-<node id>}. */
    Map<String, String> nodeContainerNames() {
        Map<String, String> names = new HashMap<>();
        containers.forEach((nodeId, container) -> {
            String id = container.getContainerId();
            if (id != null) {
                names.put(id, DNS_PREFIX + nodeId);
            }
        });
        return names;
    }

    /** The id {@link #CLUSTER_LABEL} and {@link #COMPANION_LABEL} carry for this cluster. */
    String instanceId() {
        return instanceId;
    }

    /** Every container carrying this cluster's label, whether or not testcontainers knows it. */
    private List<Container> listLabelledContainers() {
        List<Container> labelled = new ArrayList<>();
        ContainerUtils.retryOnDockerFailure(() -> {
            labelled.clear();
            labelled.addAll(DockerClientFactory.lazyClient().listContainersCmd()
                .withShowAll(true)
                .withLabelFilter(Map.of(CLUSTER_LABEL, instanceId))
                .exec());
        }, "list the containers of cluster " + instanceId);
        return labelled;
    }

    /**
     * Labelled containers that are not one of this cluster's nodes. Podman can act on a create or
     * start whose response it dropped after the attempt already failed and its cleanup listed the
     * containers, so a stray can appear behind the cleanup's back; this is how a start finds it.
     */
    private List<Container> strayContainers() {
        Set<String> nodeIds = containers.values().stream()
            .map(GenericContainer::getContainerId)
            .filter(Objects::nonNull)
            .collect(Collectors.toSet());
        return listLabelledContainers().stream()
            .filter(container -> !nodeIds.contains(container.getId()))
            .collect(Collectors.toList());
    }

    private void removeContainers(List<Container> strays) {
        for (Container stray : strays) {
            LOG.warn("Removing container {} ({}) of cluster {} that was left behind", stray.getId(), stray.getState(), instanceId);
            try {
                ContainerUtils.retryOnDockerFailure(() -> {
                    try {
                        DockerClientFactory.lazyClient().removeContainerCmd(stray.getId()).withForce(true).withRemoveVolumes(true).exec();
                    } catch (NotFoundException e) {
                        // Already gone.
                    }
                }, "remove stray container " + stray.getId());
            } catch (RuntimeException e) {
                LOG.warn("Failed to remove stray container {}", stray.getId(), e);
            }
        }
    }

    /**
     * Named volumes outlive their containers by design (see {@link #replaceNode}), so nothing
     * removes them but this. Must run after the containers referencing them are gone.
     */
    private void removeDataVolumes(boolean lastChance) {
        pendingVolumeRemovals.addAll(dataVolumes.values());
        dataVolumes.clear();
        if (lastChance) {
            // A stray container of a failed attempt can mount, and so re-create, a volume after
            // that volume was removed and forgotten; only its name ties it to this cluster.
            pendingVolumeRemovals.addAll(clusterVolumeNames());
        }
        for (Iterator<String> it = pendingVolumeRemovals.iterator(); it.hasNext(); ) {
            String volume = it.next();
            try {
                DockerClientFactory.lazyClient().removeVolumeCmd(volume).exec();
                it.remove();
            } catch (NotFoundException e) {
                it.remove();
            } catch (RuntimeException e) {
                if (lastChance) {
                    LOG.warn("Could not remove data volume {}; remove it with: podman volume rm {}", volume, volume, e);
                } else {
                    LOG.debug("Data volume {} not removable yet, retrying at the next cleanup", volume, e);
                }
            }
        }
    }

    /**
     * A volume name tied to this cluster, for a companion container's data that has to outlive the
     * container (e.g. a Streams app's state across a version switch). Removed with the cluster's
     * own volumes when the cluster stops.
     */
    public String companionVolumeName(String suffix) {
        return "kafka-systemtest-" + instanceId + "-" + suffix;
    }

    /** Every volume named after this cluster, of any start attempt. */
    private List<String> clusterVolumeNames() {
        String prefix = "kafka-systemtest-" + instanceId + "-";
        try {
            List<InspectVolumeResponse> volumes = DockerClientFactory.lazyClient().listVolumesCmd()
                .withFilter("name", List.of(prefix)).exec().getVolumes();
            return volumes == null ? List.of() : volumes.stream()
                .map(InspectVolumeResponse::getName)
                .filter(name -> name.startsWith(prefix))
                .collect(Collectors.toList());
        } catch (RuntimeException e) {
            LOG.warn("Could not list the data volumes of cluster {}", instanceId, e);
            return List.of();
        }
    }

    /**
     * Dumps whatever each container printed before a start attempt failed. Without this the
     * reason a broker exited is lost: {@link #recreateContainers()} replaces the failed
     * containers, so by the time {@link #collectLogs()} runs from {@link #stop()} it only sees
     * containers that were never started and {@code getLogs()} has nothing to return.
     */
    private void logContainerOutput(int attempt) {
        for (Map.Entry<Integer, GenericContainer<?>> entry : containers.entrySet()) {
            int nodeId = entry.getKey();
            try {
                String logs = entry.getValue().getLogs();
                if (!logs.isBlank()) {
                    LOG.warn("Output of node {} after failed start attempt {}:{}{}", nodeId, attempt, System.lineSeparator(), logs);
                }
            } catch (Exception e) {
                LOG.warn("Could not read output of node {} after failed start attempt {}: {}", nodeId, attempt, e.toString());
            }
        }
    }

    /**
     * Writes one container's output under the log dir, if one is set. Used for a container that
     * is about to be removed before the cluster's own {@link #collectLogs()} would see it.
     */
    private void collectLog(int nodeId, GenericContainer<?> container, String suffix) {
        if (logDir == null) {
            return;
        }
        try {
            Files.createDirectories(logDir);
            Path file = logDir.resolve(logFileName(nodeId).replace(".log", suffix + ".log"));
            Files.writeString(file, container.getLogs());
            LOG.info("Collected logs for node {} to {}", nodeId, file);
        } catch (Exception e) {
            LOG.warn("Failed to collect logs for node {}", nodeId, e);
        }
    }

    /** What node {@code nodeId} has logged so far (the broker logs to the container's output). */
    public String nodeLogs(int nodeId) {
        GenericContainer<?> container = containers.get(nodeId);
        if (container == null) {
            throw new IllegalArgumentException("Unknown nodeId " + nodeId);
        }
        return container.getLogs();
    }

    private static String safeLogs(GenericContainer<?> container) {
        try {
            return container.getLogs();
        } catch (Exception e) {
            return "<unavailable: " + e + ">";
        }
    }

    private String logFileName(int nodeId) {
        KafkaNodeRole nodeRole = getNodeRole(nodeId);
        if (nodeRole == KafkaNodeRole.COMBINED) {
            return "kafka-combined-" + nodeId + ".log";
        } else if (nodeRole.isBroker()) {
            return "kafka-broker-" + nodeId + ".log";
        }
        return "kafka-controller-" + nodeId + ".log";
    }

    private void collectLogs() {
        if (logDir == null) {
            return;
        }
        try {
            Files.createDirectories(logDir);
        } catch (IOException e) {
            LOG.warn("Failed to create log directory: {}", logDir, e);
            return;
        }
        companionLogs.forEach((fileName, logs) -> {
            try {
                Files.writeString(logDir.resolve(fileName), logs);
                LOG.info("Collected logs to {}", logDir.resolve(fileName));
            } catch (IOException e) {
                LOG.warn("Failed to write {}", fileName, e);
            }
        });
        for (Map.Entry<Integer, GenericContainer<?>> entry : containers.entrySet()) {
            int nodeId = entry.getKey();
            GenericContainer<?> container = entry.getValue();
            String fileName = logFileName(nodeId);
            try {
                String logs = container.getLogs();
                Files.writeString(logDir.resolve(fileName), logs);
                LOG.info("Collected logs for node {} to {}", nodeId, logDir.resolve(fileName));
            } catch (Exception e) {
                LOG.warn("Failed to collect logs for node {}", nodeId, e);
            }
        }
    }

    /**
     * Stops a specific broker by node ID.
     * Uses Docker stop (not testcontainers stop) to preserve the container
     * filesystem so that log data survives across restarts.
     */
    public void stopBroker(int nodeId) {
        GenericContainer<?> container = containers.get(nodeId);
        if (container == null) {
            throw new IllegalArgumentException("Unknown nodeId " + nodeId);
        }
        LOG.info("Stopping node {}", nodeId);
        ContainerNetwork attachment = isContainerRunning(container) ? networkAttachment(container) : null;
        // Docker's default grace period is 10 s, after which it sends SIGKILL; a controlled
        // shutdown under load can take longer, and a test asking for a clean stop must get one.
        ContainerUtils.retryOnDockerFailure(() ->
            DockerClientFactory.lazyClient().stopContainerCmd(container.getContainerId())
                .withTimeout((int) (CLEAN_STOP_TIMEOUT_MS / 1000)).exec(),
            "stop broker " + nodeId);
        runningNodeIds.remove(nodeId);
        Long exitCode = DockerClientFactory.lazyClient().inspectContainerCmd(container.getContainerId())
            .exec().getState().getExitCodeLong();
        if (exitCode != null && exitCode == SIGKILL_EXIT_CODE) {
            throw new IllegalStateException("Node " + nodeId + " did not shut down within " + CLEAN_STOP_TIMEOUT_MS
                + " ms of SIGTERM and was killed, so the stop was not clean");
        }
        // A cleanly stopped container drops its address just like a killed one.
        if (attachment != null) {
            holdAddressOfDeadNode(nodeId, container, attachment.getIpAddress(), attachment.getMacAddress());
        }
    }

    /**
     * Kills a node with SIGKILL, the container counterpart of ducktape's
     * {@code signal_node(node, SIGKILL)}: no controlled shutdown and no flush, so a node brought
     * back with {@link #startBroker(int)} goes through log recovery. As with {@link #stopBroker(int)}
     * the container and its data are kept. Returns once the container is no longer running.
     */
    public void killNode(int nodeId) {
        GenericContainer<?> container = containers.get(nodeId);
        if (container == null) {
            throw new IllegalArgumentException("Unknown nodeId " + nodeId);
        }
        LOG.info("Killing node {}", nodeId);
        ContainerNetwork attachment = isContainerRunning(container) ? networkAttachment(container) : null;
        // A retry after a kill that did land would fail on a stopped container, so look first.
        ContainerUtils.retryOnDockerFailure(() -> {
            if (isContainerRunning(container)) {
                DockerClientFactory.lazyClient().killContainerCmd(container.getContainerId()).withSignal("KILL").exec();
            }
        }, "kill node " + nodeId);
        long deadline = System.currentTimeMillis() + KILL_TIMEOUT_MS;
        while (isContainerRunning(container)) {
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("Node " + nodeId + " was still running " + KILL_TIMEOUT_MS + " ms after SIGKILL");
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted while waiting for node " + nodeId + " to die", e);
            }
        }
        runningNodeIds.remove(nodeId);
        if (attachment != null) {
            holdAddressOfDeadNode(nodeId, container, attachment.getIpAddress(), attachment.getMacAddress());
        }
    }

    /**
     * Keeps a stopped or killed node's address and alias answering, the way a host whose Kafka process died
     * still answers in ducktape. A stopped container takes its IP and its DNS entry with it, so a
     * peer connecting to it gets no reply at all and hangs for the connection setup timeout (10 s,
     * backing off to 30 s) instead of being refused at once, and a client that picks the dead node
     * for metadata stalls for that long. A placeholder with nothing listening, on the same address
     * and alias, refuses those connections; it is removed before the node is started again.
     */
    private void holdAddressOfDeadNode(int nodeId, GenericContainer<?> node, String address, String mac) {
        String alias = DNS_PREFIX + nodeId;
        try {
            ContainerUtils.retryOnDockerFailure(() -> {
                removeDeadNodePlaceholder(nodeId);
                // Created on the network, then re-attached with an IPAM address, as
                // KafkaNetworkFaults.reconnect does: podman's Docker API ignores a fixed address
                // given at create time and hands out another one.
                CreateContainerCmd create = DockerClientFactory.lazyClient().createContainerCmd(node.getDockerImageName())
                    .withEntrypoint("sleep")
                    .withCmd("86400")
                    .withLabels(Map.of(COMPANION_LABEL, instanceId))
                    .withHostConfig(HostConfig.newHostConfig().withNetworkMode(network.getId()));
                ContainerUtils.logToFile(create);
                String id = create.exec().getId();
                deadNodePlaceholders.put(nodeId, id);
                DockerClientFactory.lazyClient().disconnectFromNetworkCmd().withNetworkId(network.getId()).withContainerId(id).withForce(true).exec();
                DockerClientFactory.lazyClient().connectToNetworkCmd()
                    .withNetworkId(network.getId())
                    .withContainerId(id)
                    .withContainerNetwork(new ContainerNetwork()
                        .withAliases(alias)
                        // The node's MAC too: peers keep it in their neighbour caches for tens of
                        // seconds, and frames to a MAC no port owns are dropped as silently as
                        // packets to a vanished address.
                        .withMacAddress(mac)
                        .withIpamConfig(new ContainerNetwork.Ipam().withIpv4Address(address)))
                    .exec();
                DockerClientFactory.lazyClient().startContainerCmd(id).exec();
                ContainerNetwork held = DockerClientFactory.lazyClient().inspectContainerCmd(id).exec()
                    .getNetworkSettings().getNetworks().values().stream()
                    .filter(attachment -> network.getId().equals(attachment.getNetworkID()))
                    .findFirst()
                    .orElse(null);
                if (held == null || !address.equals(held.getIpAddress()) || !mac.equalsIgnoreCase(held.getMacAddress())) {
                    throw new IllegalStateException("The placeholder of node " + nodeId + " got "
                        + (held == null ? "no attachment" : held.getIpAddress() + "/" + held.getMacAddress())
                        + " instead of " + address + "/" + mac);
                }
            }, "hold the address of killed node " + nodeId);
            LOG.info("Holding {} ({}, {}) of killed node {} with a placeholder", alias, address, mac, nodeId);
        } catch (RuntimeException e) {
            // The test can still run, only peers reconnecting to the node wait longer to give up.
            // The cause chain is spelled out because the test log pattern drops stack traces.
            LOG.warn("Could not hold the address {} of killed node {}; connections to it will hang instead of being refused: {}",
                address, nodeId, causeChain(e));
            removeDeadNodePlaceholder(nodeId);
        }
    }

    /** Removes the placeholder {@link #holdAddressOfDeadNode} left for a node, if any. */
    private void removeDeadNodePlaceholder(int nodeId) {
        String id = deadNodePlaceholders.remove(nodeId);
        if (id == null) {
            return;
        }
        ContainerUtils.retryOnDockerFailure(() -> {
            try {
                DockerClientFactory.lazyClient().removeContainerCmd(id).withForce(true).exec();
            } catch (NotFoundException e) {
                // Already gone.
            }
        }, "remove the placeholder of node " + nodeId);
    }

    /** A running container's attachment (address, MAC) to the cluster network. */
    private ContainerNetwork networkAttachment(GenericContainer<?> container) {
        return DockerClientFactory.lazyClient().inspectContainerCmd(container.getContainerId()).exec()
            .getNetworkSettings().getNetworks().values().stream()
            .filter(attachment -> network.getId().equals(attachment.getNetworkID()))
            .findFirst()
            .orElse(null);
    }

    private static boolean isContainerRunning(GenericContainer<?> container) {
        return Boolean.TRUE.equals(DockerClientFactory.lazyClient().inspectContainerCmd(container.getContainerId())
            .exec().getState().getRunning());
    }

    /**
     * Restarts a previously stopped broker.
     * Uses Docker start to restart the same container, preserving log data
     * and port mappings from the original start.
     */
    public void startBroker(int nodeId) {
        GenericContainer<?> container = containers.get(nodeId);
        if (container == null) {
            throw new IllegalArgumentException("Unknown nodeId " + nodeId);
        }

        if (runningNodeIds.contains(nodeId)) {
            return;
        }

        LOG.info("Starting node {}", nodeId);
        if (container.getContainerId() == null) {
            // A node start() left out (deferNodes): its first start goes through the testcontainers
            // lifecycle, which writes the starter script, as start() does for the other nodes.
            deferredNodeIds.remove(nodeId);
            container.setWaitStrategy(NO_WAIT);
            container.start();
            Wait.forListeningPort().withStartupTimeout(NODE_STARTUP_TIMEOUT).waitUntilReady(container);
            runningNodeIds.add(nodeId);
            awaitServerStarted(nodeId, container, 0);
            return;
        }
        int startsBefore = serverStartedCount(container);
        removeDeadNodePlaceholder(nodeId);
        ContainerUtils.retryOnDockerFailure(() ->
            DockerClientFactory.lazyClient().startContainerCmd(container.getContainerId()).exec(),
            "start broker " + nodeId);
        runningNodeIds.add(nodeId);
        awaitServerStarted(nodeId, container, startsBefore);
    }

    /**
     * Empties a stopped or killed node's data volume, ducktape's {@code clean_node}
     * ({@code rm -rf} of the node's persistent root): every log dir and the metadata log go, so
     * the node formats itself again on its next {@link #startBroker(int)}, with the same cluster
     * id and node id, and must rebuild its state from the quorum, e.g. from a metadata snapshot.
     * The node's container is kept, only the volume's contents are removed, by a one-shot
     * container on the node's image, since a stopped container cannot run a command.
     */
    public void wipeNodeData(int nodeId) {
        GenericContainer<?> container = containers.get(nodeId);
        if (container == null) {
            throw new IllegalArgumentException("Unknown nodeId " + nodeId);
        }
        if (runningNodeIds.contains(nodeId) || isContainerRunning(container)) {
            throw new IllegalStateException("Node " + nodeId + " is running; stop or kill it before wiping its data");
        }
        String volume = dataVolumes.get(nodeId);
        LOG.info("Wiping the data volume {} of node {}", volume, nodeId);
        ContainerUtils.retryOnDockerFailure(() -> {
            CreateContainerCmd create = DockerClientFactory.lazyClient().createContainerCmd(container.getDockerImageName())
                .withEntrypoint("sh")
                .withCmd("-c", "find " + DATA_DIR + " -mindepth 1 -delete")
                .withLabels(Map.of(COMPANION_LABEL, instanceId))
                .withHostConfig(HostConfig.newHostConfig().withBinds(new Bind(volume, new Volume(DATA_DIR))));
            ContainerUtils.logToFile(create);
            String id = create.exec().getId();
            try {
                DockerClientFactory.lazyClient().startContainerCmd(id).exec();
                long deadline = System.currentTimeMillis() + KILL_TIMEOUT_MS;
                InspectContainerResponse.ContainerState state = inspectState(id);
                while (Boolean.TRUE.equals(state.getRunning())) {
                    if (System.currentTimeMillis() > deadline) {
                        throw new IllegalStateException("Wiping the data of node " + nodeId + " did not finish within " + KILL_TIMEOUT_MS + " ms");
                    }
                    Thread.sleep(100);
                    state = inspectState(id);
                }
                if (state.getExitCodeLong() == null || state.getExitCodeLong() != 0) {
                    throw new IllegalStateException("Wiping the data of node " + nodeId + " failed: " + describeState(state));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted while wiping the data of node " + nodeId, e);
            } finally {
                try {
                    DockerClientFactory.lazyClient().removeContainerCmd(id).withForce(true).exec();
                } catch (NotFoundException ignored) {
                    // Already gone.
                }
            }
        }, "wipe the data of node " + nodeId);
    }

    /**
     * Waits until a restarted node logs that its Kafka server started once more, as ducktape's
     * start_node waits for "Kafka Server started". Readiness checks through the Admin API cannot
     * tell: when the restarted node hosts the only controller, the other brokers keep answering
     * from metadata that cannot change until it is back, so the node looks alive and in sync
     * before it is, and a test bouncing the next broker then takes two nodes down at once.
     */
    private void awaitServerStarted(int nodeId, GenericContainer<?> container, int startsBefore) {
        long deadline = System.currentTimeMillis() + NODE_STARTUP_TIMEOUT.toMillis();
        while (serverStartedCount(container) <= startsBefore) {
            if (!isContainerRunning(container)) {
                throw new IllegalStateException("Node " + nodeId + " exited while starting: " + lastErrorLines(safeLogs(container)));
            }
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("Node " + nodeId + " did not start within " + NODE_STARTUP_TIMEOUT);
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted while waiting for node " + nodeId + " to start", e);
            }
        }
    }

    /** How often the node's Kafka server has logged that it started, over the container's lifetime. */
    private static int serverStartedCount(GenericContainer<?> container) {
        Matcher started = SERVER_STARTED.matcher(safeLogs(container));
        int count = 0;
        while (started.find()) {
            count++;
        }
        return count;
    }

    private void recreateContainers() {
        for (Map.Entry<Integer, GenericContainer<?>> entry : containers.entrySet()) {
            try {
                stopAndRemove(entry.getKey(), entry.getValue());
            } catch (Exception e) {
                LOG.warn("Error removing container of node {} during retry cleanup", entry.getKey(), e);
            }
        }
        containers.clear();
        removeLabelledContainers();
        // A failed start may have half-formatted the volumes or lost a port to something else;
        // the retry starts from scratch on both, under new volume names in case removal missed one.
        removeDataVolumes(false);
        volumeGeneration++;
        brokerHostPorts.clear();
        controllerHostPorts.clear();
        debugHostPorts.clear();
        createContainers();
    }

    /**
     * Returns the bootstrap servers string for client connections.
     */
    public String bootstrapServers() {
        return containers.entrySet().stream()
            .filter(e -> getNodeRole(e.getKey()).isBroker())
            .filter(e -> runningNodeIds.contains(e.getKey()))
            .map(e -> "localhost:" + e.getValue().getMappedPort(KAFKA_PORT))
            .collect(Collectors.joining(","));
    }

    /**
     * Returns the bootstrap controllers string.
     */
    public String bootstrapControllers() {
        return containers.entrySet().stream()
            .filter(e -> getNodeRole(e.getKey()).isController())
            .filter(e -> runningNodeIds.contains(e.getKey()))
            .map(e -> "localhost:" + e.getValue().getMappedPort(CONTROLLER_PORT))
            .collect(Collectors.joining(","));
    }

    /**
     * Returns the cluster ID.
     */
    public String clusterId() {
        return CLUSTER_ID;
    }

    /**
     * Returns the Docker network the nodes share. Companion containers (Connect workers, Streams
     * applications) join it to reach the brokers by alias, see {@link #networkBootstrapServers()}.
     */
    public Network network() {
        return network;
    }

    /**
     * A broker's log directories: the data volume itself with one disk, else one subdirectory of it
     * per disk, so a test can fail one of them ({@link #failLogDir}) and keep the others.
     */
    static List<String> logDirs(int disks) {
        if (disks <= 1) {
            return List.of(DATA_DIR);
        }
        List<String> dirs = new ArrayList<>();
        for (int i = 0; i < disks; i++) {
            dirs.add(DATA_DIR + "/disk-" + i);
        }
        return dirs;
    }

    /** Every broker's log directories, the same on each broker. */
    public List<String> logDirs() {
        return logDirs(nodeConfig.disksPerBroker());
    }

    /**
     * Makes log directory {@code dirIndex} of {@code brokerId} read-only, ducktape's
     * {@code chmod a-w -R} in log_dir_failure_test. Kafka keeps writing to files it already has open
     * and notices on its next new file, e.g. when it rolls a segment; then it takes the directory
     * offline and moves leadership of its partitions away, while the broker stays up.
     */
    public void failLogDir(int brokerId, int dirIndex) {
        List<String> dirs = logDirs();
        if (dirIndex < 0 || dirIndex >= dirs.size()) {
            throw new IllegalArgumentException("Log dir index " + dirIndex + " out of range, the brokers have " + dirs);
        }
        GenericContainer<?> container = containers.get(brokerId);
        if (container == null || !getNodeRole(brokerId).isBroker()) {
            throw new IllegalArgumentException("Node " + brokerId + " is not a broker");
        }
        LOG.info("Failing log dir {} of broker {}", dirs.get(dirIndex), brokerId);
        try {
            var result = container.execInContainer("chmod", "-R", "a-w", dirs.get(dirIndex));
            if (result.getExitCode() != 0) {
                throw new IllegalStateException("chmod of " + dirs.get(dirIndex) + " on broker " + brokerId + " failed: " + result.getStderr());
            }
        } catch (IOException e) {
            throw new RuntimeException("Could not fail log dir " + dirs.get(dirIndex) + " of broker " + brokerId, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while failing a log dir of broker " + brokerId, e);
        }
    }

    /** The network faults a test can inject, see {@link KafkaNetworkFaults}. */
    public KafkaNetworkFaults networkFaults() {
        return networkFaults;
    }

    /**
     * Where other nodes and container clients reach {@code nodeId}'s {@code listener}: the node's
     * alias, or its route through Toxiproxy when the cluster injects network faults.
     */
    private String nodeAddress(int nodeId, String listener) {
        return networkFaults.proxied()
            ? KafkaNetworkFaults.TOXIPROXY_ALIAS + ":" + KafkaNetworkFaults.proxyPort(nodeId, listener)
            : DNS_PREFIX + nodeId + ":" + containerPort(listener);
    }

    private int containerPort(String listener) {
        return Listener.CONTROLLER.equals(listener) ? CONTROLLER_PORT : listeners.port(listener);
    }

    /** Which container listeners have a fixed port on every node, for the network fault proxy. */
    static int fixedContainerPort(String listener) {
        switch (listener) {
            case Listener.CONTROLLER:
                return CONTROLLER_PORT;
            case Listener.INTERNAL:
                return INTERNAL_PORT;
            case Listener.NETWORK:
                return NETWORK_PORT;
            default:
                throw new IllegalArgumentException("No fixed container port for listener " + listener);
        }
    }

    /** The listeners other nodes and container clients dial on each node. */
    private Map<Integer, Set<String>> proxiedListeners() {
        Map<Integer, Set<String>> listeners = new TreeMap<>();
        for (int nodeId : containers.keySet()) {
            Set<String> nodeListeners = new LinkedHashSet<>();
            if (getNodeRole(nodeId).isController()) {
                nodeListeners.add(Listener.CONTROLLER);
            }
            if (getNodeRole(nodeId).isBroker()) {
                nodeListeners.add(Listener.INTERNAL);
                nodeListeners.add(Listener.NETWORK);
            }
            listeners.put(nodeId, nodeListeners);
        }
        return listeners;
    }

    /**
     * Returns the bootstrap servers for a container on {@link #network()}, over the NETWORK
     * listener, which has the same security protocol as the client-facing one.
     */
    public String networkBootstrapServers() {
        return networkBootstrapServers(Listener.NETWORK);
    }

    /** {@link #networkBootstrapServers()} over another container-side listener, e.g. one a test opened. */
    public String networkBootstrapServers(String listener) {
        return containers.keySet().stream()
            .filter(id -> getNodeRole(id).isBroker())
            .filter(runningNodeIds::contains)
            .map(id -> nodeAddress(id, listener))
            .collect(Collectors.joining(","));
    }

    /**
     * Returns the image the cluster was created on, so companion containers run the same Kafka
     * distribution as the brokers.
     */
    public String image() {
        return imageName.asCanonicalNameString();
    }

    /**
     * Copies a file into every node when it starts, including nodes created later by
     * {@link #replaceNode}. For material that exists only once the nodes have been created.
     */
    public void mountOnEveryNode(String containerPath, byte[] content) {
        sharedFiles.put(containerPath, content);
        containers.values().forEach(node -> ((KafkaNode) node).addFileToMount(containerPath, content));
    }

    /**
     * Keeps a companion container's logs so they are written next to the node logs when the
     * cluster's logs are collected. Companions usually stop before a test's outcome, and so
     * whether a log dir will be set at all, is known.
     */
    public void retainCompanionLog(String fileName, String logs) {
        companionLogs.put(fileName, logs);
    }

    /**
     * Returns the set of broker node IDs.
     */
    public Set<Integer> brokerIds() {
        return containers.keySet().stream()
            .filter(id -> getNodeRole(id).isBroker())
            .collect(Collectors.toSet());
    }

    /**
     * Returns the set of controller node IDs.
     */
    public Set<Integer> controllerIds() {
        return containers.keySet().stream()
            .filter(id -> getNodeRole(id).isController())
            .collect(Collectors.toSet());
    }

    /**
     * Returns the underlying container map for inspection.
     */
    public Map<Integer, GenericContainer<?>> containers() {
        return Collections.unmodifiableMap(containers);
    }

    @Override
    public void close() {
        stop();
    }
}
