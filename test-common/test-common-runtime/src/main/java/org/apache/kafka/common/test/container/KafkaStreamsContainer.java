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

import com.github.dockerjava.api.command.InspectContainerResponse;
import com.github.dockerjava.api.model.Bind;
import com.github.dockerjava.api.model.Volume;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.OutputFrame;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * A Kafka Streams application running next to a container cluster, the container counterpart of
 * ducktape's {@code StreamsTestBaseService}: one of the apps under
 * {@code org.apache.kafka.streams.tests} started with {@code kafka-run-class.sh <main class>
 * <properties file> <args>}.
 *
 * <p>The app classes come from this checkout's Streams test jar (no distribution ships them), put
 * on the classpath through {@code CLASSPATH}, which {@code kafka-run-class.sh} prepends to the
 * distribution's {@code libs/}. Everything else, Kafka Streams itself included, comes from the
 * image the app runs on. As in ducktape, where the app is the dev branch's whatever the brokers
 * run, that image is chosen separately from the cluster's, e.g. the version under test against an
 * older cluster.
 *
 * <p>The properties file carries the cluster's network bootstrap servers, its client security
 * settings and a state directory; apps whose own helper clients read only
 * {@code bootstrap.servers} can therefore only run against PLAINTEXT clusters.
 */
public class KafkaStreamsContainer extends GenericContainer<KafkaStreamsContainer> {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaStreamsContainer.class);

    /** Comma-separated paths of the jars carrying the Streams test apps on the test JVM's host, set by the systemTest task. */
    public static final String STREAMS_TEST_JAR_PROPERTY = "kafka.systemtests.streams.test.jar";

    private static final String RUN_CLASS_SCRIPT = "/opt/kafka/bin/kafka-run-class.sh";
    private static final String TEST_JARS_DIR = "/opt/kafka-streams-test/";
    private static final String PROPERTIES_FILE = "/tmp/streams.properties";
    private static final String STATE_DIR = "/tmp/kafka-streams";
    private static final Duration CLEAN_STOP_TIMEOUT = Duration.ofSeconds(120);
    private static final long FULL_LOG_READ_INTERVAL_MS = 2_000;
    private static final String STATE_VOLUME_PATH = "/var/lib/kafka/data";
    private static final String LOG4J_PROPERTIES = String.join("\n",
        "log4j.rootLogger=INFO, stderr",
        "log4j.appender.stderr=org.apache.log4j.ConsoleAppender",
        "log4j.appender.stderr.Target=System.err",
        "log4j.appender.stderr.layout=org.apache.log4j.PatternLayout",
        "log4j.appender.stderr.layout.ConversionPattern=[%d] %p %m (%c)%n", "");
    private static final String LOG4J2_YAML = String.join("\n",
        "Configuration:",
        "  Appenders:",
        "    Console:",
        "      name: STDERR",
        "      target: SYSTEM_ERR",
        "      PatternLayout:",
        "        pattern: \"[%d] %p %m (%c)%n\"",
        "  Loggers:",
        "    Root:",
        "      level: INFO",
        "      AppenderRef:",
        "        - ref: STDERR", "");

    private final String name;
    private final ContainerClusterInstance cluster;
    private final Map<String, String> properties = new LinkedHashMap<>();
    private final List<String> args = new ArrayList<>();
    private String mainClass;
    private String testJarsProperty = STREAMS_TEST_JAR_PROPERTY;
    private List<Path> appJars;
    // What the app printed, streamed as it runs, for the waits ducktape does with monitor_log.
    private final List<String> output = new ArrayList<>();
    // One per stream: stdout and stderr frames interleave, and mixing them would split lines.
    private final Map<OutputFrame.OutputType, StringBuilder> partialLines = new EnumMap<>(OutputFrame.OutputType.class);

    private KafkaStreamsContainer(ContainerClusterInstance cluster, String image, String name) {
        super(DockerImageName.parse(image));
        this.name = name;
        this.cluster = cluster;

        properties.put("bootstrap.servers", cluster.networkBootstrapServers());
        properties.putAll(cluster.networkClientConfig());
        properties.put("state.dir", STATE_DIR);
        cluster.networkClientFiles().forEach((path, content) -> withCopyToContainer(Transferable.of(content, 0644), path));
        withEnv(cluster.networkClientEnv());

        withNetwork(cluster.network());
        withNetworkAliases("streams-" + name);
        // podman closes idle API connections; the first create after a quiet spell can get no response.
        withStartupAttempts(3);
        withLogConsumer(ContainerLogs.toLogger("streams-container." + name, "streams-" + name));
        withLogConsumer(this::collect);
    }

    /**
     * A Streams app named {@code name} (used for its network alias and log file) on
     * {@code image}, against {@code cluster}, which must come from {@code @ClusterSystemTest}.
     */
    public static KafkaStreamsContainer forCluster(ClusterInstance cluster, String image, String name) {
        if (!(cluster instanceof ContainerClusterInstance)) {
            throw new IllegalArgumentException("A Streams container needs a container cluster from @ClusterSystemTest, got "
                + cluster.getClass().getSimpleName());
        }
        return new KafkaStreamsContainer((ContainerClusterInstance) cluster, image, name);
    }

    /** The app's main class, e.g. {@code org.apache.kafka.streams.tests.BrokerCompatibilityTest}. */
    public KafkaStreamsContainer withMainClass(String mainClass) {
        this.mainClass = mainClass;
        return this;
    }

    /**
     * Takes the app's jars from another system property than {@link #STREAMS_TEST_JAR_PROPERTY},
     * for an app of an older release on an older image (whose own Streams test jar the systemTest
     * task passes under that property).
     */
    public KafkaStreamsContainer withTestJarsFrom(String systemProperty) {
        this.testJarsProperty = systemProperty;
        return this;
    }

    /** Runs the app from exactly these jars instead of those of a system property. */
    public KafkaStreamsContainer withAppJars(List<Path> jars) {
        this.appJars = List.copyOf(jars);
        return this;
    }

    /**
     * Logs at INFO to stderr, so waits can see what ducktape reads from the app's log file
     * ({@code Kafka version: ...}, rebalances). Both a log4j 1 and a log4j 2 configuration are
     * passed, since releases before 4.0 use the former; the yaml goes last, so 4.x's
     * kafka-run-class.sh does not take the options for a log4j 1 configuration.
     */
    public KafkaStreamsContainer withInfoLogging() {
        withCopyToContainer(Transferable.of(LOG4J_PROPERTIES.getBytes(StandardCharsets.UTF_8), 0644), TEST_JARS_DIR + "log4j.properties");
        withCopyToContainer(Transferable.of(LOG4J2_YAML.getBytes(StandardCharsets.UTF_8), 0644), TEST_JARS_DIR + "log4j2.yaml");
        withEnv("KAFKA_LOG4J_OPTS", "-Dlog4j.configuration=file:" + TEST_JARS_DIR + "log4j.properties"
            + " -Dlog4j2.configurationFile=" + TEST_JARS_DIR + "log4j2.yaml");
        return this;
    }

    /**
     * Keeps the app's state directory on the named volume {@code volume}, so another container of
     * the same app, e.g. on another release, starts from it as a restarted process would. Mounted
     * where the image keeps broker data, which the image's user owns.
     */
    public KafkaStreamsContainer withStateVolume(String volume) {
        withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withBinds(new Bind(volume, new Volume(STATE_VOLUME_PATH))));
        properties.put("state.dir", STATE_VOLUME_PATH + "/streams");
        return this;
    }

    /** Arguments after the properties file, e.g. the processing guarantee. */
    public KafkaStreamsContainer withArgs(String... args) {
        this.args.addAll(List.of(args));
        return this;
    }

    /** Sets or overrides one entry of the properties file passed as the first argument. */
    public KafkaStreamsContainer withProperty(String key, String value) {
        properties.put(key, value);
        return this;
    }

    @Override
    protected void configure() {
        if (mainClass == null) {
            throw new IllegalStateException("Streams container " + name + " has no main class");
        }
        List<Path> testJars = appJars != null ? appJars : streamsTestJars(testJarsProperty);
        LOG.info("Streams app {} runs {} from {} on {}", name, mainClass,
            testJars.stream().map(jar -> jar.getFileName().toString()).collect(Collectors.joining(", ")), getDockerImageName());
        testJars.forEach(jar -> withCopyToContainer(MountableFile.forHostPath(jar), TEST_JARS_DIR + jar.getFileName()));
        StringBuilder rendered = new StringBuilder();
        properties.forEach((key, value) -> rendered.append(key).append('=').append(value).append('\n'));
        withCopyToContainer(Transferable.of(rendered.toString().getBytes(StandardCharsets.UTF_8), 0644), PROPERTIES_FILE);
        withEnv("CLASSPATH", TEST_JARS_DIR + "*");

        List<String> command = new ArrayList<>(List.of(mainClass, PROPERTIES_FILE));
        command.addAll(args);
        // The image's own command starts a broker.
        withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint(RUN_CLASS_SCRIPT));
        withCreateContainerCmdModifier(ContainerUtils::logToFile);
        cluster.labelAsCompanion(this);
        withCommand(command.toArray(new String[0]));
    }

    private static List<Path> streamsTestJars(String systemProperty) {
        String property = System.getProperty(systemProperty, "");
        List<Path> jars = Arrays.stream(property.split(",")).map(String::trim).filter(jar -> !jar.isEmpty())
            .map(Path::of).collect(Collectors.toList());
        if (jars.isEmpty() || !jars.stream().allMatch(Files::isRegularFile)) {
            throw new IllegalStateException("The Streams test jars are missing (-D" + systemProperty + "=" + property
                + "); the systemTest task builds and passes them");
        }
        return jars;
    }

    /**
     * Waits for the app to exit on its own and returns its exit code. Many of the ducktape apps,
     * like BrokerCompatibilityTest, exit 0 even after printing an error, so callers also check
     * {@link #stdout()} and {@link #stderr()}.
     */
    public long waitForExit(Duration timeout) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (true) {
            InspectContainerResponse.ContainerState state = getDockerClient().inspectContainerCmd(getContainerId()).exec().getState();
            if (!Boolean.TRUE.equals(state.getRunning())) {
                return state.getExitCodeLong() == null ? -1 : state.getExitCodeLong();
            }
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("Streams app " + name + " did not exit within " + timeout + ". Last output:\n"
                    + tail(getLogs()));
            }
            Thread.sleep(500);
        }
    }

    // Frames are chunks of the stream, not lines: a line can arrive split over two of them.
    private void collect(OutputFrame frame) {
        if (frame.getType() == OutputFrame.OutputType.END) {
            return;
        }
        synchronized (output) {
            StringBuilder partialLine = partialLines.computeIfAbsent(frame.getType(), type -> new StringBuilder());
            partialLine.append(frame.getUtf8String());
            int newline;
            while ((newline = partialLine.indexOf("\n")) >= 0) {
                output.add(partialLine.substring(0, newline));
                partialLine.delete(0, newline + 1);
            }
        }
    }

    /** Whether any line the app printed so far contains {@code text}. */
    public boolean printed(String text) {
        return printedCount(text) > 0;
    }

    /** How many lines the app printed so far contain {@code text}, as streamed. */
    public int printedCount(String text) {
        synchronized (output) {
            return (int) output.stream().filter(line -> line.contains(text)).count()
                + (int) partialLines.values().stream().filter(partial -> partial.indexOf(text) >= 0).count();
        }
    }

    /** Waits until the app printed a line containing {@code text}, ducktape's {@code monitor.wait_until}. */
    public void awaitPrinted(String text, Duration timeout) throws InterruptedException {
        awaitPrintedMore(text, 0, timeout);
    }

    /**
     * Waits until more than {@code before} lines contain {@code text}: a monitor opened when
     * {@code before} was taken from {@link #printedCount}, as ducktape's {@code monitor_log} sees
     * only what is logged after it was opened.
     */
    public void awaitPrintedMore(String text, int before, Duration timeout) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        long nextFullRead = System.currentTimeMillis() + FULL_LOG_READ_INTERVAL_MS;
        while (printedCount(text) <= before) {
            // The followed stream can hold back the last lines while the app is quiet (seen under
            // podman), so now and then read the whole log instead.
            if (System.currentTimeMillis() >= nextFullRead) {
                if (countIn(getLogs(), text) > before) {
                    return;
                }
                nextFullRead = System.currentTimeMillis() + FULL_LOG_READ_INTERVAL_MS;
            }
            if (!isRunning()) {
                throw new IllegalStateException("Streams app " + name + " exited before printing '" + text + "'. Last output:\n"
                    + tail(getLogs()));
            }
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("Streams app " + name + " did not print '" + text + "' within " + timeout
                    + ". Last output:\n" + tail(getLogs()));
            }
            Thread.sleep(200);
        }
    }

    /**
     * Stops the app, ducktape's {@code stop_nodes(clean_shutdown)}: SIGTERM and up to 120s for
     * Streams to close, or SIGKILL. The container and its output stay until {@link #close()}.
     */
    public void stopApp(boolean clean) {
        if (!isRunning()) {
            return;
        }
        LOG.info("{} stopping Streams app {}", clean ? "Cleanly" : "Forcibly", name);
        // A retry after a stop or kill that did land must not fail on the stopped container.
        ContainerUtils.retryOnDockerFailure(() -> {
            if (!isRunning()) {
                return;
            }
            if (clean) {
                getDockerClient().stopContainerCmd(getContainerId()).withTimeout((int) CLEAN_STOP_TIMEOUT.toSeconds()).exec();
            } else {
                getDockerClient().killContainerCmd(getContainerId()).withSignal("KILL").exec();
            }
        }, (clean ? "stop" : "kill") + " Streams app " + name);
        InspectContainerResponse.ContainerState state = getDockerClient().inspectContainerCmd(getContainerId()).exec().getState();
        LOG.info("Streams app {} stopped: exit code {}, {}", name, state.getExitCodeLong(), state.getError());
    }

    public String stdout() {
        return getLogs(OutputFrame.OutputType.STDOUT);
    }

    public String stderr() {
        return getLogs(OutputFrame.OutputType.STDERR);
    }

    @Override
    protected void containerIsStopping(InspectContainerResponse containerInfo) {
        try {
            cluster.retainCompanionLog("streams-" + name + ".log", getLogs());
        } catch (RuntimeException e) {
            LOG.warn("Failed to read the logs of Streams app {}", name, e);
        }
    }

    private static int countIn(String logs, String text) {
        return (int) Arrays.stream(logs.split("\n")).filter(line -> line.contains(text)).count();
    }

    private static String tail(String logs) {
        String[] lines = logs.split("\n");
        return String.join("\n", List.of(lines).subList(Math.max(0, lines.length - 20), lines.length));
    }
}
