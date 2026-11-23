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

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ducktape's Streams upgrade test services and choreography
 * (tests/kafkatest/tests/streams/streams_upgrade_test.py): three {@code StreamsUpgradeTest}
 * processors next to a smoke test driver, each processor restartable on another release over its
 * own state. A processor of an older release runs that release's {@code StreamsUpgradeTest} from
 * this checkout's {@code streams/upgrade-system-tests-<XY>} module on that release's image, as
 * ducktape runs it from {@code /opt/kafka-<version>}; a restart on another release is a new
 * container on the same state volume.
 */
public final class StreamsUpgradeUtils {
    public static final String PROCESSED_DATA = "records from topic=data";
    public static final String PROCESSED_FK = "records from topic=fk";
    public static final String CLOSED = "UPGRADE-TEST-CLIENT-CLOSED";
    private static final String DECODE_ERROR =
        "org.apache.kafka.streams.errors.TaskAssignmentException: unable to decode subscription data: version=2";
    private static final String APP = "org.apache.kafka.streams.tests.StreamsUpgradeTest";
    private static final String UPGRADE_JARS_PROPERTY = "kafka.systemtests.streams.upgrade.jars";
    private static final List<String> TOPICS = List.of("echo", "data", "fk");
    private static final Duration WAIT = Duration.ofSeconds(60);
    private static final Pattern GENERATION = Pattern.compile("Successfully joined group with generation Generation\\{generationId=(\\d+),");

    private StreamsUpgradeUtils() {
    }

    public static void createTopics(ClusterInstance cluster) throws InterruptedException {
        for (String topic : TOPICS) {
            cluster.createTopic(topic, 5, (short) 1);
        }
    }

    /** A Streams release a processor can run: its image, exact version and the jars of its StreamsUpgradeTest. */
    public static final class Release {
        private final String image;
        private final String version;
        private final List<Path> jars;

        private Release(String image, String version, List<Path> jars) {
            this.image = image;
            this.version = version;
            this.jars = jars;
        }

        /** The release under test: the cluster's image, with the Streams test jars of the systemTest task. */
        public static Release underTest(ClusterInstance cluster) {
            String image = ((ContainerClusterInstance) cluster).image();
            TestJars.requireStreamsTestJarsMatch(image);
            return new Release(image, KafkaVersions.imageKafkaVersion(image), null);
        }

        /**
         * The release {@code majorMinor} (e.g. {@code 3.7}): any of its images in
         * {@link KafkaVersions#versionImages()}, with the matching upgrade-system-tests module.
         * A value of {@link #olderReleases()}.
         */
        public static Release of(String majorMinor) {
            int[] numbers = Arrays.stream(majorMinor.split("\\.")).mapToInt(Integer::parseInt).toArray();
            String[] images = KafkaVersions.crossVersionImagesByMinor(numbers[0], numbers[1]);
            if (images.length == 0) {
                throw new IllegalStateException("No image of Kafka " + majorMinor + " in " + KafkaVersions.versionImages());
            }
            String jar = upgradeJars().get(majorMinor);
            if (jar == null) {
                throw new IllegalStateException("No upgrade-system-tests jar for " + majorMinor + " in -D" + UPGRADE_JARS_PROPERTY);
            }
            return new Release(images[0], KafkaVersions.imageKafkaVersion(images[0]), List.of(Path.of(jar)));
        }

        public String version() {
            return version;
        }

        /** What the app logs on start, ducktape's get_version_string. */
        String versionLine() {
            return "Kafka version: " + version;
        }
    }

    /**
     * The releases (major.minor, e.g. {@code 3.7}) a processor can be upgraded from: those of
     * {@link KafkaVersions#versionImages()} that are older than the image under test and have an
     * upgrade-system-tests module, oldest first. For {@code @ClusterParameter(valuesSource = ...)}.
     */
    public static String[] olderReleases() {
        return olderReleasesUpTo(null);
    }

    /** {@link #olderReleases()} up to and including {@code newest}, e.g. the original's last state updater version. */
    public static String[] olderReleasesUpTo(String newest) {
        int underTest = line(KafkaVersions.imageKafkaVersion(KafkaVersions.targetImage()));
        Map<String, String> jars = upgradeJars();
        return KafkaVersions.versionImages().keySet().stream()
            .mapToInt(StreamsUpgradeUtils::line)
            .filter(line -> line < underTest && (newest == null || line <= line(newest)))
            .distinct()
            .sorted()
            .mapToObj(line -> (line / 1000) + "." + (line % 1000))
            .filter(jars::containsKey)
            .toArray(String[]::new);
    }

    // A version's major.minor as one comparable number, e.g. 3.7.1 -> 3007.
    private static int line(String version) {
        String[] parts = version.split("[.-]");
        return Integer.parseInt(parts[0]) * 1000 + Integer.parseInt(parts[1]);
    }

    private static Map<String, String> upgradeJars() {
        return Arrays.stream(System.getProperty(UPGRADE_JARS_PROPERTY, "").split(","))
            .filter(entry -> entry.contains("="))
            .map(entry -> entry.split("=", 2))
            .collect(Collectors.toMap(entry -> entry[0], entry -> entry[1]));
    }

    /** The three processors and the driver of one test. */
    public static final class UpgradeGroup implements AutoCloseable {
        private final ClusterInstance cluster;
        private final KafkaStreamsContainer driver;
        private final List<Processor> processors = new ArrayList<>();

        public UpgradeGroup(ClusterInstance cluster) {
            this.cluster = cluster;
            this.driver = StreamsSmokeUtils.driver(cluster).withArgs("disableAutoTerminate");
            for (int i = 1; i <= 3; i++) {
                processors.add(new Processor(cluster, "upgrade-processor-" + i));
            }
        }

        public void startDriver() {
            driver.start();
        }

        public List<Processor> processors() {
            return processors;
        }

        /** The processors in random order, as ducktape shuffles them before a rolling bounce. */
        public List<Processor> shuffled() {
            List<Processor> shuffled = new ArrayList<>(processors);
            Collections.shuffle(shuffled);
            return shuffled;
        }

        /** ducktape's start_all_nodes_with: one after the other, each processing (and the ones before it again). */
        public void startAllWith(Release release, Map<String, String> extraProperties) throws InterruptedException {
            boolean fkJoin = Boolean.parseBoolean(extraProperties.getOrDefault("test.run_fk_join", "false"));
            List<Processor> started = new ArrayList<>();
            for (Processor processor : processors) {
                Map<Processor, Integer> before = processedCounts(started);
                processor.start(release, null, false, extraProperties);
                processor.app().awaitPrinted(release.versionLine(), WAIT);
                awaitProcessedAgain(before);
                processor.app().awaitPrinted(PROCESSED_DATA, WAIT);
                if (fkJoin) {
                    processor.app().awaitPrinted(PROCESSED_FK, WAIT);
                }
                started.add(processor);
            }
        }

        /**
         * ducktape's do_stop_start_bounce: stops {@code processor}, waits for the others to process
         * again, restarts it on {@code release} with {@code upgradeFrom}, and waits for all three to
         * process, the others without failing to decode a subscription.
         */
        public void stopStartBounce(Processor processor, String upgradeFrom, Release release, Map<String, String> extraProperties)
                throws InterruptedException {
            List<Processor> others = processors.stream().filter(p -> p != processor).collect(Collectors.toList());
            Map<Processor, Integer> before = processedCounts(others);
            processor.stop();
            awaitProcessedAgain(before);

            before = processedCounts(others);
            processor.start(release, upgradeFrom, false, extraProperties);
            processor.app().awaitPrinted(release.versionLine(), WAIT);
            for (Processor other : others) {
                other.app().awaitPrintedMore(PROCESSED_DATA, before.get(other), WAIT);
                assertFalse(other.app().printed(DECODE_ERROR), "Kafka Streams failed with 'unable to decode subscription data: version=2'");
            }
            processor.app().awaitPrinted(PROCESSED_DATA, WAIT);
            if (Boolean.parseBoolean(extraProperties.getOrDefault("test.run_fk_join", "false"))) {
                processor.app().awaitPrinted(PROCESSED_FK, WAIT);
            }
        }

        /** ducktape's stop_and_await: the driver, then every processor until it says it closed. */
        public void stopAndAwait() {
            driver.stopApp(true);
            for (Processor processor : shuffled()) {
                processor.stop();
            }
        }

        private static Map<Processor, Integer> processedCounts(List<Processor> processors) {
            Map<Processor, Integer> counts = new LinkedHashMap<>();
            processors.forEach(p -> counts.put(p, p.app().printedCount(PROCESSED_DATA)));
            return counts;
        }

        private static void awaitProcessedAgain(Map<Processor, Integer> before) throws InterruptedException {
            for (Map.Entry<Processor, Integer> entry : before.entrySet()) {
                entry.getKey().app().awaitPrintedMore(PROCESSED_DATA, entry.getValue(), WAIT);
            }
        }

        @Override
        public void close() {
            processors.forEach(Processor::close);
            driver.close();
        }
    }

    /** One processor, ducktape's StreamsUpgradeTestJobRunnerService on one node: restarts keep its state. */
    public static final class Processor implements AutoCloseable {
        private final ClusterInstance cluster;
        private final String name;
        private final String stateVolume;
        private final List<KafkaStreamsContainer> runs = new ArrayList<>();

        private Processor(ClusterInstance cluster, String name) {
            this.cluster = cluster;
            this.name = name;
            this.stateVolume = ((ContainerClusterInstance) cluster).companionVolumeName(name);
        }

        /** The current (last started) run. */
        public KafkaStreamsContainer app() {
            return runs.get(runs.size() - 1);
        }

        /**
         * Starts a new run on {@code release} over the processor's state: {@code upgrade.from}
         * when given, {@code test.future.metadata} for a "future version" (version probing).
         */
        public void start(Release release, String upgradeFrom, boolean futureMetadata, Map<String, String> extraProperties) {
            KafkaStreamsContainer app = KafkaStreamsContainer.forCluster(cluster, release.image, name + "-" + (runs.size() + 1))
                .withMainClass(APP)
                .withInfoLogging()
                .withStateVolume(stateVolume)
                // Long.MAX_VALUE lets the assignment happen without a warmup.
                .withProperty("acceptable.recovery.lag", String.valueOf(Long.MAX_VALUE))
                // Back to 10s for tests, see KIP-735.
                .withProperty("session.timeout.ms", "10000");
            if (release.jars != null) {
                app.withAppJars(release.jars);
            }
            extraProperties.forEach(app::withProperty);
            if (upgradeFrom != null) {
                app.withProperty("upgrade.from", upgradeFrom);
            }
            if (futureMetadata) {
                app.withProperty("test.future.metadata", "any_value");
            }
            runs.add(app);
            app.start();
        }

        /** ducktape's stop(): SIGTERM, then the app has to report that it closed. */
        public void stop() {
            KafkaStreamsContainer app = app();
            app.stopApp(true);
            try {
                app.awaitPrinted(CLOSED, WAIT);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            } catch (IllegalStateException e) {
                // awaitPrinted gives up early on an exited app; the output may still hold the line.
                assertTrue(app.getLogs().contains(CLOSED), "Never saw output '" + CLOSED + "' on " + name);
            }
        }

        /** The generation of the last group join this run logged, ducktape's extract_generation_from_logs. */
        public Optional<Integer> lastGeneration() {
            Matcher matcher = GENERATION.matcher(app().getLogs());
            Integer last = null;
            while (matcher.find()) {
                last = Integer.parseInt(matcher.group(1));
            }
            return Optional.ofNullable(last);
        }

        @Override
        public void close() {
            runs.forEach(KafkaStreamsContainer::close);
        }

        @Override
        public String toString() {
            return name;
        }
    }
}
