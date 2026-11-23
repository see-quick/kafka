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

import com.github.dockerjava.api.async.ResultCallback;
import com.github.dockerjava.api.command.InspectContainerResponse;
import com.github.dockerjava.api.model.Frame;
import com.github.dockerjava.api.model.StreamType;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.FrameConsumerResultCallback;
import org.testcontainers.containers.output.OutputFrame;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * A Kafka Connect worker running next to a container cluster, the container counterpart of
 * ducktape's {@code ConnectStandaloneService}.
 *
 * <p>The worker runs on the same image as the brokers, with the image's entrypoint replaced by
 * the distribution's own {@code bin/connect-standalone.sh}, so it exercises the Connect runtime
 * and connectors that ship with that distribution. It joins the cluster's network and connects
 * with the cluster's security protocol, SASL credentials and truststore.
 *
 * <pre>{@code
 * try (KafkaConnectContainer source = KafkaConnectContainer.standalone(cluster, "source")
 *         .withConnector(Map.of("name", "file-source", "connector.class", "...", ...))) {
 *     source.start();
 *     source.appendToFile("/tmp/input.txt", "foo\n");
 * }
 * }</pre>
 */
public class KafkaConnectContainer extends GenericContainer<KafkaConnectContainer> {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaConnectContainer.class);

    private static final Duration STARTUP_TIMEOUT = Duration.ofMinutes(2);
    private static final String STANDALONE_SCRIPT = "/opt/kafka/bin/connect-standalone.sh";
    private static final String DISTRIBUTED_SCRIPT = "/opt/kafka/bin/connect-distributed.sh";
    /** The distributed worker's REST port. */
    public static final int REST_PORT = 8083;
    /** System property naming the {@code :connect:test-plugins} jar {@link #withTestPlugins()} puts on the worker's classpath. */
    public static final String TEST_PLUGINS_PROPERTY = "kafka.systemtests.connect.test.plugins.jar";
    private static final String TEST_PLUGINS_JAR = "/opt/kafka-connect/connect-test-plugins.jar";
    // What ducktape's _restart_worker waits for after a bounce: the worker rejoined and runs its share.
    private static final String REJOINED_MESSAGE = "Starting connectors and tasks using config offset";
    // What ducktape's ConnectServiceBase.stop_node waits for a worker to exit after SIGTERM.
    private static final Duration STOP_GRACE = Duration.ofSeconds(120);
    // Before the grace period runs out, a worker still stopping gets a SIGQUIT, so its log shows
    // where its shutdown hangs, and some time to print the thread dump.
    private static final Duration THREAD_DUMP_TIME = Duration.ofSeconds(5);
    private static final int RETAINED_LOG_LINES = 20_000;
    private static final Duration LOG_READ_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration FULL_LOG_READ_TIMEOUT = Duration.ofMinutes(5);
    private static final int PORT_ATTEMPTS = 3;
    private static final String DISTRIBUTION_LIBS = "/opt/kafka/libs";
    private static final List<String> QUIET_CONFIG_LOGGERS = List.of(
        // Releases up to 4.3 log every config dump under AbstractConfig, later ones under the config's own class.
        "org.apache.kafka.common.config.AbstractConfig",
        "org.apache.kafka.clients.consumer.ConsumerConfig",
        "org.apache.kafka.clients.producer.ProducerConfig",
        "org.apache.kafka.clients.admin.AdminClientConfig",
        "org.apache.kafka.connect.runtime.ConnectorConfig",
        "org.apache.kafka.connect.runtime.SourceConnectorConfig",
        "org.apache.kafka.connect.runtime.SinkConnectorConfig",
        "org.apache.kafka.connect.runtime.TaskConfig",
        "org.apache.kafka.connect.json.JsonConverterConfig");
    private static final String WORKER_LOG4J2_YAML = "Configuration:\n"
        + "  Appenders:\n"
        + "    Console:\n"
        + "      name: STDOUT\n"
        + "      PatternLayout:\n"
        + "        pattern: \"[%d] %p %m (%c:%L)%n\"\n"
        + "  Loggers:\n"
        + "    Root:\n"
        + "      level: INFO\n"
        + "      AppenderRef:\n"
        + "        - ref: STDOUT\n"
        + "    Logger:\n"
        + QUIET_CONFIG_LOGGERS.stream().map(logger -> "      - name: " + logger + "\n        level: WARN\n").collect(Collectors.joining());
    private static final String WORKER_LOG4J_PROPERTIES = "log4j.rootLogger=INFO, stdout\n"
        + "log4j.appender.stdout=org.apache.log4j.ConsoleAppender\n"
        + "log4j.appender.stdout.layout=org.apache.log4j.PatternLayout\n"
        + "log4j.appender.stdout.layout.ConversionPattern=[%d] %p %m (%c:%L)%n\n"
        + QUIET_CONFIG_LOGGERS.stream().map(logger -> "log4j.logger." + logger + "=WARN\n").collect(Collectors.joining());
    // Generated configs go here; runtime data (offsets, connector files) goes under /tmp, which the
    // image's unprivileged user can write to.
    private static final String CONFIG_DIR = "/opt/kafka-connect";
    private static final String WORKER_TEMPLATE = CONFIG_DIR + "/worker.properties";
    private static final String WORKER_CONFIG = "/tmp/connect-worker.properties";
    // Completes the worker config and starts the worker. plugin.path has to name the plugin jars
    // themselves, and their file names carry the distribution's version, so they are resolved here,
    // inside the image, rather than when the test builds the container. Re-run on every restart.
    private static final String LAUNCHER = String.join("\n",
        "plugins=\"\"",
        "for prefix in $DISTRIBUTION_PLUGINS; do",
        "  for jar in " + DISTRIBUTION_LIBS + "/\"$prefix\"-[0-9]*.jar; do",
        "    [ -e \"$jar\" ] || { echo \"No $prefix jar in " + DISTRIBUTION_LIBS + "\" >&2; exit 1; }",
        "    plugins=\"$plugins,$jar\"",
        "  done",
        "done",
        "cp " + WORKER_TEMPLATE + " " + WORKER_CONFIG,
        "[ -z \"$plugins\" ] || echo \"plugin.path=${plugins#,}\" >> " + WORKER_CONFIG,
        "exec $CONNECT_SCRIPT " + WORKER_CONFIG + " \"$@\"");

    private final String name;
    private boolean restPortFixed;
    private final ContainerClusterInstance cluster;
    private final boolean distributed;
    private final Map<String, String> workerProperties = new LinkedHashMap<>();
    private final List<Map<String, String>> connectors = new ArrayList<>();
    private final Map<String, String> files = new LinkedHashMap<>();
    private final List<String> distributionPlugins = new ArrayList<>();
    private final List<Consumer<String>> outputListeners = new CopyOnWriteArrayList<>();
    // Hands the worker's output to the test's log and listeners; re-attached after every bounce.
    private final Consumer<OutputFrame> logConsumer;
    // How often a distributed worker logged that it (re)joined its group and started work.
    private Pattern readyPattern;

    private KafkaConnectContainer(ContainerClusterInstance cluster, String name, boolean distributed) {
        super(DockerImageName.parse(cluster.image()));
        this.name = name;
        this.cluster = cluster;
        this.distributed = distributed;

        workerProperties.put("bootstrap.servers", cluster.networkBootstrapServers());
        // The worker's own clients and the ones it creates for tasks each take their security
        // settings under their own prefix.
        Map<String, String> clientConfig = cluster.networkClientConfig();
        for (String prefix : List.of("", "producer.", "consumer.", "admin.")) {
            clientConfig.forEach((key, value) -> workerProperties.put(prefix + key, value));
        }
        cluster.networkClientFiles().forEach((path, content) -> withCopyToContainer(Transferable.of(content, 0644), path));
        withEnv(cluster.networkClientEnv());
        // Same converters as the distribution's config/connect-standalone.properties.
        workerProperties.put("key.converter", "org.apache.kafka.connect.json.JsonConverter");
        workerProperties.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        if (distributed) {
            // ducktape's connect-distributed.properties template, with its tests' internal topic settings.
            workerProperties.put("group.id", "connect-cluster");
            workerProperties.put("connect.protocol", "sessioned");
            workerProperties.put("scheduled.rebalance.max.delay.ms", "60000");
            workerProperties.put("exactly.once.source.support", "disabled");
            workerProperties.put("key.converter.schemas.enable", "true");
            workerProperties.put("value.converter.schemas.enable", "true");
            workerProperties.put("offset.storage.topic", "connect-offsets");
            workerProperties.put("offset.storage.replication.factor", "1");
            workerProperties.put("offset.storage.partitions", "1");
            workerProperties.put("config.storage.topic", "connect-configs");
            workerProperties.put("config.storage.replication.factor", "1");
            workerProperties.put("status.storage.topic", "connect-status");
            workerProperties.put("status.storage.replication.factor", "1");
            workerProperties.put("status.storage.partitions", "1");
            workerProperties.put("offset.flush.interval.ms", "5000");
            workerProperties.put("listeners", "http://0.0.0.0:" + REST_PORT);
            workerProperties.put("rest.advertised.host.name", "connect-" + name);
            workerProperties.put("request.timeout.ms", "30000");
            workerProperties.put("config.providers", "file");
            workerProperties.put("config.providers.file.class", "org.apache.kafka.common.config.provider.FileConfigProvider");
            // A fixed host port, allocated now: the REST URL is read once and the worker is
            // bounced in place (stop/start of the same container), and a runtime that hands out
            // a new ephemeral port on every start (Docker, some podman versions) would leave every
            // REST call after the first bounce on a dead port.
            addFixedExposedPort(KafkaContainerCluster.findFreePort(), REST_PORT);
            restPortFixed = true;
        } else {
            workerProperties.put("offset.storage.file.filename", "/tmp/connect.offsets");
        }

        withNetwork(cluster.network());
        withNetworkAliases("connect-" + name);
        // A create or start the container runtime drops (podman's API on macOS under load answers
        // with NoHttpResponseException) is retried by testcontainers with a fresh container.
        withStartupAttempts(3);
        // The worker's own log at INFO; the test connectors' JSON lines (one per record, from
        // VerifiableSourceConnector and friends) at DEBUG, so they stay out of the report.
        Logger workerLog = LoggerFactory.getLogger("connect-container." + name);
        ContainerLogs.LineSplitter lines = new ContainerLogs.LineSplitter(line -> { });
        logConsumer = frame -> {
            for (String line : lines.lines(frame)) {
                ContainerLogs.log(workerLog, "connect-" + name, line, line.startsWith("{") ? Level.DEBUG : ContainerLogs.levelOf(line, Level.INFO));
                if (frame.getType() == OutputFrame.OutputType.STDOUT) {
                    outputListeners.forEach(listener -> listener.accept(line));
                }
            }
        };
        withLogConsumer(logConsumer);
    }

    /**
     * A standalone worker named {@code name} (used for its network alias and log file) against
     * {@code cluster}, which must be a container cluster, i.e. come from {@code @ClusterSystemTest}.
     */
    public static KafkaConnectContainer standalone(ClusterInstance cluster, String name) {
        if (!(cluster instanceof ContainerClusterInstance)) {
            throw new IllegalArgumentException("A Connect container needs a container cluster from @ClusterSystemTest, got "
                + cluster.getClass().getSimpleName());
        }
        return new KafkaConnectContainer((ContainerClusterInstance) cluster, name, false);
    }

    /**
     * A distributed worker named {@code name} against {@code cluster}, the container counterpart
     * of ducktape's {@code ConnectDistributedService} node: group {@code connect-cluster} and the
     * internal topics of ducktape's Connect tests unless overridden with {@link #withWorkerProperty},
     * connectors managed over REST ({@link #restUrl()}). Workers of one Connect cluster share the
     * group id and topics.
     */
    public static KafkaConnectContainer distributed(ClusterInstance cluster, String name) {
        if (!(cluster instanceof ContainerClusterInstance)) {
            throw new IllegalArgumentException("A Connect container needs a container cluster from @ClusterSystemTest, got "
                + cluster.getClass().getSimpleName());
        }
        return new KafkaConnectContainer((ContainerClusterInstance) cluster, name, true);
    }

    /** The worker's REST API as the test JVM reaches it, e.g. {@code http://localhost:55001}. */
    public String restUrl() {
        if (!distributed) {
            throw new IllegalStateException("Connect worker " + name + " is standalone and serves no REST API to the test");
        }
        return "http://" + getHost() + ":" + getMappedPort(REST_PORT);
    }

    /**
     * Puts the {@code :connect:test-plugins} jar (MockSourceConnector, VerifiableSourceConnector
     * and the like) on the worker's classpath, as ducktape does. The systemTest task passes this
     * checkout's jar, or the one of the release under test given with
     * {@code -PkafkaSystemTestsConnectTestPluginsJar}.
     */
    public KafkaConnectContainer withTestPlugins() {
        String jar = System.getProperty(TEST_PLUGINS_PROPERTY);
        if (jar == null) {
            throw new IllegalStateException("The Connect test plugins jar is not set in the system property " + TEST_PLUGINS_PROPERTY
                + ", which the systemTest Gradle task sets");
        }
        withCopyToContainer(MountableFile.forHostPath(jar, 0644), TEST_PLUGINS_JAR);
        withEnv("CLASSPATH", TEST_PLUGINS_JAR);
        return this;
    }

    /**
     * Sets or overrides one worker property. {@code bootstrap.servers} is set to the cluster, the
     * converters default to JsonConverter and offsets are kept in {@code /tmp/connect.offsets}.
     */
    public KafkaConnectContainer withWorkerProperty(String key, String value) {
        workerProperties.put(key, value);
        return this;
    }

    /**
     * Adds a connector the worker starts with, as its properties.
     */
    public KafkaConnectContainer withConnector(Map<String, String> connectorProperties) {
        connectors.add(new LinkedHashMap<>(connectorProperties));
        return this;
    }

    /**
     * Loads plugins that ship in the distribution's {@code libs/} but are kept off the worker's
     * classpath, the way the quickstart does, e.g. {@code "connect-file"} for the FileStream
     * connectors. Each name is a jar prefix; the version is resolved in the image, and the jars
     * become the worker's {@code plugin.path}.
     */
    public KafkaConnectContainer withDistributionPlugins(String... jarPrefixes) {
        distributionPlugins.addAll(List.of(jarPrefixes));
        return this;
    }

    /**
     * Hands every line the worker prints on stdout to {@code listener} as it is printed, e.g. the
     * JSON records of the verifiable test connectors. Register before {@code start()}.
     */
    public KafkaConnectContainer withOutputListener(Consumer<String> listener) {
        outputListeners.add(listener);
        return this;
    }

    /**
     * Places a file in the container before it starts, e.g. the properties file a
     * {@code FileConfigProvider} reads.
     */
    public KafkaConnectContainer withFile(String path, String content) {
        files.put(path, content);
        return this;
    }

    @Override
    protected void configure() {
        if (distributed && !connectors.isEmpty()) {
            throw new IllegalStateException("Connect worker " + name + " is distributed; create its connectors over REST");
        }
        if (!distributionPlugins.isEmpty() && workerProperties.containsKey("plugin.path")) {
            throw new IllegalStateException("Connect worker " + name + " sets plugin.path itself, which withDistributionPlugins would override");
        }
        List<String> command = new ArrayList<>(List.of("-c", LAUNCHER, "connect-launcher"));
        withCopyToContainer(Transferable.of(render(workerProperties), 0644), WORKER_TEMPLATE);
        for (int i = 0; i < connectors.size(); i++) {
            String path = CONFIG_DIR + "/connector-" + i + ".properties";
            withCopyToContainer(Transferable.of(render(connectors.get(i)), 0644), path);
            command.add(path);
        }
        files.forEach((path, content) ->
            withCopyToContainer(Transferable.of(content.getBytes(StandardCharsets.UTF_8), 0644), path));
        // The image's connect-log4j2.yaml, minus the per-task client and connector config dumps
        // (ConsumerConfig values: ... hundreds of lines per task per rebalance), which were 20% of
        // a 1.3 GB test report. A log4j 1 configuration is passed too for images before 4.0; the
        // yaml goes last so kafka-run-class.sh does not take the options for a log4j 1 one.
        withCopyToContainer(Transferable.of(WORKER_LOG4J2_YAML, 0644), CONFIG_DIR + "/log4j2.yaml");
        withCopyToContainer(Transferable.of(WORKER_LOG4J_PROPERTIES, 0644), CONFIG_DIR + "/log4j.properties");
        withEnv("KAFKA_LOG4J_OPTS", "-Dlog4j.configuration=file:" + CONFIG_DIR + "/log4j.properties"
            + " -Dlog4j2.configurationFile=" + CONFIG_DIR + "/log4j2.yaml");
        withEnv("DISTRIBUTION_PLUGINS", String.join(" ", distributionPlugins));
        withEnv("CONNECT_SCRIPT", distributed ? DISTRIBUTED_SCRIPT : STANDALONE_SCRIPT);

        // The image's own command starts a broker; the entrypoint is replaced rather than the
        // command so that a base image carrying an ENTRYPOINT cannot wrap the launcher.
        withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("/bin/sh"));
        withCreateContainerCmdModifier(ContainerUtils::logToFile);
        cluster.labelAsCompanion(this);
        withCommand(command.toArray(new String[0]));

        // "Kafka Connect started" comes before a standalone worker creates its connectors and
        // exits if one fails, so a worker with connectors is ready once the last one is created.
        String readyMessage = connectors.isEmpty()
            ? "Kafka Connect started"
            : "Created connector " + connectors.get(connectors.size() - 1).get("name");
        readyPattern = Pattern.compile(Pattern.quote(readyMessage));
        // (?s) so the match holds whether or not the runtime hands over the line's newline.
        waitingFor(Wait.forLogMessage("(?s).*" + readyPattern.pattern() + ".*", 1).withStartupTimeout(STARTUP_TIMEOUT));
    }

    /**
     * Restarts the worker process in place, keeping the container's files (offsets, connector
     * input and output), and waits until it has started again: a clean {@link #bounce}.
     */
    public void restart() {
        bounce(true);
    }

    /**
     * Stops the worker with SIGTERM (clean) or SIGKILL and starts it again in the same container,
     * ducktape's _restart_worker: a distributed worker is back once it rejoined its group and
     * started its share of the work, a standalone one once its connectors are created again. Its
     * output keeps reaching the test's log and listeners from where the restarted process starts,
     * without repeating what the stopped one printed.
     */
    public void bounce(boolean clean) {
        LOG.info("{} bouncing Connect worker {}", clean ? "Cleanly" : "Hard", name);
        if (clean) {
            stopCleanly();
        } else {
            ContainerUtils.retryOnDockerFailure(() -> {
                if (isRunning()) {
                    getDockerClient().killContainerCmd(getContainerId()).withSignal("KILL").exec();
                }
            }, "kill Connect worker " + name);
            awaitStopped(Duration.ofSeconds(30));
        }
        // The old process is gone by now, so a line logged after this instant is the new one's.
        Instant restartedAt = Instant.now();
        ContainerUtils.retryOnDockerFailure(() -> getDockerClient().startContainerCmd(getContainerId()).exec(),
            "start Connect worker " + name);
        // The stream attached at the first start ended with the stopped process; tail 0 picks up
        // only what the new one prints, which takes a JVM start to begin.
        FrameConsumerResultCallback callback = new FrameConsumerResultCallback();
        callback.addConsumer(OutputFrame.OutputType.STDOUT, logConsumer);
        callback.addConsumer(OutputFrame.OutputType.STDERR, logConsumer);
        ContainerUtils.retryOnDockerFailure(() -> getDockerClient().logContainerCmd(getContainerId())
            .withStdOut(true).withStdErr(true).withFollowStream(true).withTail(0)
            .exec(callback), "follow the log of Connect worker " + name);

        // Readiness is read from what the new process logged, by timestamp, not counted from the
        // stream: the old process keeps rejoining its group while it is being stopped whenever
        // other workers restart, which counted as the new one being back while it still started,
        // and under load the runtime can drop the attach call altogether.
        Pattern ready = distributed ? Pattern.compile(Pattern.quote(REJOINED_MESSAGE)) : readyPattern;
        long deadline = System.currentTimeMillis() + STARTUP_TIMEOUT.toMillis();
        while (!printedSince(restartedAt, ready)) {
            if (!runningOrUnknown()) {
                throw new IllegalStateException("Connect worker " + name + " exited after a restart, see connect-" + name + ".log");
            }
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("Connect worker " + name + " did not start again within " + STARTUP_TIMEOUT);
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for Connect worker " + name, e);
            }
        }
    }

    /**
     * SIGTERM, then waits for the worker to exit. A clean stop takes about a second (2.6 s at most
     * over 180 clean bounces of a CI run), so a worker still running after {@link #STOP_GRACE}
     * hangs in its shutdown. Before killing it, it gets a SIGQUIT, which makes the JVM print every
     * thread's stack to the worker's log, so the report shows where it hung. The test then fails,
     * as ducktape's does when a cleanly stopped worker outlives its wait: a killed task never
     * commits its last offsets, so its records would come again, which a test asserting
     * exactly-once delivery must not mistake for a clean stop.
     */
    private void stopCleanly() {
        signal("TERM");
        if (awaitStopped(STOP_GRACE.minus(THREAD_DUMP_TIME))) {
            return;
        }
        LOG.warn("Connect worker {} is still running {} after SIGTERM; requesting a thread dump before killing it",
            name, STOP_GRACE.minus(THREAD_DUMP_TIME));
        signal("QUIT");
        if (awaitStopped(THREAD_DUMP_TIME)) {
            return;
        }
        signal("KILL");
        awaitStopped(Duration.ofSeconds(30));
        throw new IllegalStateException("Connect worker " + name + " did not shut down within " + STOP_GRACE
            + " of SIGTERM and was killed, so the bounce was not clean; its thread dump is in connect-" + name + ".log");
    }

    private void signal(String signal) {
        ContainerUtils.retryOnDockerFailure(() -> {
            if (isRunning()) {
                getDockerClient().killContainerCmd(getContainerId()).withSignal(signal).exec();
            }
        }, "send SIG" + signal + " to Connect worker " + name);
    }

    /**
     * Whether the worker's container runs, where a dropped API call (podman's API under load
     * answers with NoHttpResponseException) counts as running, so that only a real answer ends a
     * wait.
     */
    private boolean runningOrUnknown() {
        try {
            return !Boolean.FALSE.equals(getDockerClient().inspectContainerCmd(getContainerId()).exec().getState().getRunning());
        } catch (RuntimeException e) {
            return true;
        }
    }

    /** Whether the worker's container stopped within {@code timeout}. */
    private boolean awaitStopped(Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (true) {
            if (!runningOrUnknown()) {
                return true;
            }
            if (System.currentTimeMillis() > deadline) {
                return false;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while stopping Connect worker " + name, e);
            }
        }
    }

    /**
     * Starts the worker. The REST host port is fixed (see the constructor) and picked as a port
     * nothing listens on, but a port the runtime has handed to another container need not have
     * a listener (Docker without its userland proxy), nor need one another test JVM picked at
     * the same moment; the runtime then refuses it ("port is already allocated"), and the worker
     * gets another one.
     */
    @Override
    public void start() {
        for (int attempt = 1; ; attempt++) {
            try {
                super.start();
                return;
            } catch (RuntimeException e) {
                if (!restPortFixed || attempt >= PORT_ATTEMPTS || !portTaken(e)) {
                    throw e;
                }
                int port = KafkaContainerCluster.findFreePort();
                LOG.warn("REST host port of Connect worker {} was taken, retrying on port {}", name, port);
                setPortBindings(List.of(port + ":" + REST_PORT));
            }
        }
    }

    private static boolean portTaken(Throwable e) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            String message = cause.getMessage();
            if (message != null && (message.contains("port is already allocated") || message.contains("address already in use"))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Appends {@code content} verbatim to a file inside the container, creating it if needed.
     */
    public void appendToFile(String path, String content) {
        ExecResult result = exec("sh", "-c", "printf '%s' \"$0\" >> \"$1\"", content, path);
        if (result.getExitCode() != 0) {
            throw new IllegalStateException("Appending to " + path + " in Connect worker " + name + " failed: " + result.getStderr());
        }
    }

    /**
     * Returns a file's content inside the container, or an empty string if it does not exist yet.
     */
    public String readFile(String path) {
        ExecResult result = exec("sh", "-c", "[ ! -e \"$0\" ] || cat \"$0\"", path);
        if (result.getExitCode() != 0) {
            throw new IllegalStateException("Reading " + path + " in Connect worker " + name + " failed: " + result.getStderr());
        }
        return result.getStdout();
    }

    @Override
    protected void containerIsStopping(InspectContainerResponse containerInfo) {
        try {
            // The tail, not getLogs(): a worker's log can run to a million lines (a request log
            // line per REST call), which getLogs() streams for tens of minutes.
            cluster.retainCompanionLog("connect-" + name + ".log", ContainerLogs.tail(this, RETAINED_LOG_LINES, LOG_READ_TIMEOUT));
        } catch (RuntimeException e) {
            LOG.warn("Failed to read the logs of Connect worker {}", name, e);
        }
    }

    private ExecResult exec(String... command) {
        try {
            return execInContainer(command);
        } catch (IOException e) {
            throw new IllegalStateException("Exec in Connect worker " + name + " failed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during exec in Connect worker " + name, e);
        }
    }

    /**
     * Every line the worker printed, over all its restarts, from the container's log rather than
     * the live stream: what a test validates delivery from, as ducktape reads the worker's log
     * file. Streamed with a callback rather than {@code getLogs()}, which stalls on a long log.
     * Throws IllegalStateException when the runtime does not deliver the whole log in time.
     */
    public void forEachLogLine(Consumer<String> consumer) {
        ContainerLogs.LineSplitter lines = new ContainerLogs.LineSplitter(consumer);
        try {
            boolean complete = getDockerClient().logContainerCmd(getContainerId())
                .withStdOut(true).withStdErr(true)
                .exec(new ResultCallback.Adapter<Frame>() {
                    @Override
                    public void onNext(Frame frame) {
                        lines.accept(new OutputFrame(frame.getStreamType() == StreamType.STDERR
                            ? OutputFrame.OutputType.STDERR : OutputFrame.OutputType.STDOUT, frame.getPayload()));
                    }
                })
                .awaitCompletion(FULL_LOG_READ_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            if (!complete) {
                throw new IllegalStateException("Could not read the whole log of Connect worker " + name + " within " + FULL_LOG_READ_TIMEOUT);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while reading the log of Connect worker " + name, e);
        }
        lines.accept(OutputFrame.END);
    }

    /**
     * Whether the worker printed a line matching {@code pattern} after {@code instant}. The
     * runtime's "since" has a resolution of seconds, so lines are filtered on the timestamp the
     * runtime records for each: a line the previous process printed in the same second must not
     * count, or a restart looks done while the new process still starts, and the next SIGTERM
     * reaches its launcher shell, which as PID 1 ignores it.
     */
    private boolean printedSince(Instant instant, Pattern pattern) {
        StringBuilder output = new StringBuilder();
        try {
            getDockerClient().logContainerCmd(getContainerId())
                .withStdOut(true).withStdErr(true).withTimestamps(true).withSince((int) instant.getEpochSecond())
                .exec(new ResultCallback.Adapter<Frame>() {
                    @Override
                    public void onNext(Frame frame) {
                        output.append(new String(frame.getPayload(), StandardCharsets.UTF_8));
                    }
                })
                .awaitCompletion(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (RuntimeException e) {
            // A dropped API call is not an answer; the next poll asks again.
            return false;
        }
        for (String rawLine : output.toString().split("\n")) {
            String line = rawLine.trim();
            int space = line.indexOf(' ');
            if (space <= 0) {
                continue;
            }
            try {
                if (Instant.parse(line.substring(0, space)).isAfter(instant) && pattern.matcher(line).find()) {
                    return true;
                }
            } catch (DateTimeParseException e) {
                // A frame that split a line; its other half carries the timestamp.
            }
        }
        return false;
    }


    private static byte[] render(Map<String, String> properties) {
        StringBuilder sb = new StringBuilder();
        properties.forEach((key, value) -> sb.append(key).append('=').append(value).append('\n'));
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }
}
