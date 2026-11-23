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

package org.apache.kafka.systemtests;

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.common.test.container.KafkaContainerCluster;

import org.junit.jupiter.api.Assumptions;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Defines Kafka release versions available as Docker images for container-based testing.
 * Each constant maps to a Docker image tag on {@code apache/kafka:<version>}.
 *
 * <p>This is the Java equivalent of the Python {@code tests/kafkatest/version.py}.
 * Docker images for Apache Kafka are available from 3.7.0 onward.
 */
public final class KafkaVersions {

    private KafkaVersions() {}

    private static final String IMAGE_PREFIX = "apache/kafka:";

    /**
     * Replaces the Docker Hub images below with a set of our own, one image per Kafka version:
     * {@code <version>=<image>[,<version>=<image>...]}, e.g.
     * {@code 4.2.1=kafka-systemtest:4.2.1}. Set via
     * {@code -PkafkaSystemTestsImages=...}. Versions must be {@code major.minor.patch[...]} so
     * the filters here still apply.
     */
    public static final String IMAGES_PROPERTY = "kafka.systemtests.images";
    private static final Pattern CLIENTS_JAR = Pattern.compile("kafka-clients-([0-9][^\\s]*?)\\.jar");
    private static final Pattern MAJOR_MINOR = Pattern.compile("(\\d+)\\.(\\d+)");
    private static final Map<String, String> IMAGE_VERSIONS = new ConcurrentHashMap<>();

    // 3.7.x
    public static final String LATEST_3_7 = "3.7.2";

    // 3.8.x
    public static final String LATEST_3_8 = "3.8.1";

    // 3.9.x
    public static final String LATEST_3_9 = "3.9.2";

    // 4.0.x
    public static final String LATEST_4_0 = "4.0.2";

    // 4.1.x
    public static final String LATEST_4_1 = "4.1.2";

    // 4.2.x
    public static final String LATEST_4_2 = "4.2.0";

    // 4.3.x
    public static final String LATEST_4_3 = "4.3.0";

    /**
     * Versions to include in cross-version compatibility tests when {@link #IMAGES_PROPERTY}
     * is not set. Add new stable releases here as they are published to Docker Hub.
     */
    public static final List<String> CROSS_VERSION_TEST_VERSIONS = List.of(
        LATEST_3_7,
        LATEST_3_8,
        LATEST_3_9,
        LATEST_4_0,
        LATEST_4_1,
        LATEST_4_2,
        LATEST_4_3
    );

    /**
     * The version-to-image mapping cross-version and upgrade tests draw from: the
     * {@link #IMAGES_PROPERTY} images when set, else the Docker Hub images of
     * {@link #CROSS_VERSION_TEST_VERSIONS}. Insertion order is the order tests run them in.
     */
    public static Map<String, String> versionImages() {
        String property = System.getProperty(IMAGES_PROPERTY, "").trim();
        Map<String, String> images = new LinkedHashMap<>();
        if (property.isEmpty()) {
            CROSS_VERSION_TEST_VERSIONS.forEach(v -> images.put(v, IMAGE_PREFIX + v));
            return images;
        }
        for (String entry : property.split(",")) {
            String[] parts = entry.trim().split("=", 2);
            if (parts.length != 2 || parts[0].isBlank() || parts[1].isBlank()) {
                throw new IllegalArgumentException(IMAGES_PROPERTY + " entries must be <version>=<image>, got '" + entry + "'");
            }
            images.put(parts[0].trim(), parts[1].trim());
        }
        return images;
    }

    /**
     * The image under test, which upgrade tests move a cluster onto: the
     * {@code kafka.systemtests.image} override when set, else the runtime's default image.
     */
    public static String targetImage() {
        return System.getProperty(KafkaContainerCluster.IMAGE_PROPERTY, KafkaContainerCluster.DEFAULT_IMAGE);
    }

    /**
     * The Kafka version an image ships, from the name of its {@code kafka-clients} jar (e.g.
     * {@code 4.3.1}, {@code 4.5.0-SNAPSHOT}), read once per image in a throwaway
     * container. For deciding before a cluster starts on an image whether it can run a test.
     */
    public static String imageKafkaVersion(String image) {
        return IMAGE_VERSIONS.computeIfAbsent(image, name -> {
            try (GenericContainer<?> container = new GenericContainer<>(DockerImageName.parse(name))
                     .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("sh"))
                     .withCommand("-c", "ls /opt/kafka/libs")
                     .withStartupCheckStrategy(new OneShotStartupCheckStrategy().withTimeout(Duration.ofSeconds(60)))) {
                container.start();
                Matcher jar = CLIENTS_JAR.matcher(container.getLogs());
                if (!jar.find()) {
                    throw new IllegalStateException("No kafka-clients jar in /opt/kafka/libs of " + name);
                }
                return jar.group(1);
            }
        });
    }

    /**
     * Skips the test unless the image under test ships Kafka {@code major.minor} or later. Unlike a
     * check of the finalized metadata version it needs no running cluster, for tests whose cluster
     * cannot even start on an older image (a broker plugin built from this checkout, say), which
     * therefore declare {@code autoStart = AutoStart.NO} and start it after this.
     */
    public static void assumeImageVersionAtLeast(ClusterInstance cluster, int major, int minor) {
        String image = ((ContainerClusterInstance) cluster).image();
        String version = imageKafkaVersion(image);
        Matcher numbers = MAJOR_MINOR.matcher(version);
        boolean atLeast = numbers.lookingAt() && (Integer.parseInt(numbers.group(1)) > major
            || Integer.parseInt(numbers.group(1)) == major && Integer.parseInt(numbers.group(2)) >= minor);
        Assumptions.assumeTrue(atLeast, "Requires Kafka " + major + "." + minor + " or later, " + image + " ships " + version);
    }

    /**
     * Returns container image names for all cross-version test versions.
     * Can be referenced from {@code @ClusterSystemTest(containerImageSource = "crossVersionImages")}
     * when the test class has a static method delegating to this.
     */
    public static String[] crossVersionImages() {
        return filterImages(v -> true);
    }

    /**
     * {@link #crossVersionImages()} followed by {@link #targetImage()}, without duplicates: the
     * broker matrix of ducktape tests whose version list ends in {@code DEV_BRANCH}, where the
     * clients of the version under test run against every older broker and against their own.
     */
    public static String[] crossVersionAndTargetImages() {
        Set<String> images = new LinkedHashSet<>(List.of(crossVersionImages()));
        images.add(targetImage());
        return images.toArray(new String[0]);
    }

    /**
     * Returns container image names for versions matching the given major version.
     * For example, {@code crossVersionImagesByMajor(4)} returns images for 4.0.x, 4.1.x, 4.2.x.
     */
    public static String[] crossVersionImagesByMajor(int major) {
        return filterImages(v -> parseMajor(v) == major);
    }

    /**
     * Returns container image names for versions matching the given major.minor.
     * For example, {@code crossVersionImagesByMinor(3, 9)} returns images for 3.9.x only.
     */
    public static String[] crossVersionImagesByMinor(int major, int minor) {
        return filterImages(v -> parseMajor(v) == major && parseMinor(v) == minor);
    }

    /**
     * Returns container image names for versions at or above the given version string.
     * For example, {@code crossVersionImagesFrom("4.0.0")} returns 4.0.x, 4.1.x, 4.2.x.
     */
    public static String[] crossVersionImagesFrom(String minVersion) {
        return filterImages(v -> compareVersions(v, minVersion) >= 0);
    }

    /**
     * Returns container image names matching an arbitrary predicate on the version string.
     */
    public static String[] filterImages(Predicate<String> filter) {
        return versionImages().entrySet().stream()
            .filter(e -> filter.test(e.getKey()))
            .map(Map.Entry::getValue)
            .toArray(String[]::new);
    }

    /**
     * Returns the image for a given Kafka version string, e.g. {@code "apache/kafka:4.2.0"} for
     * {@code toImageName("4.2.0")} unless {@link #IMAGES_PROPERTY} maps it elsewhere.
     */
    public static String toImageName(String version) {
        String image = versionImages().get(version);
        if (image == null) {
            throw new IllegalArgumentException("No image known for Kafka version " + version + "; known: " + versionImages().keySet());
        }
        return image;
    }

    private static int parseMajor(String version) {
        return Integer.parseInt(version.split("\\.")[0]);
    }

    private static int parseMinor(String version) {
        return Integer.parseInt(version.split("\\.")[1]);
    }

    private static int parsePatch(String version) {
        return Integer.parseInt(version.split("\\.")[2]);
    }

    private static int compareVersions(String a, String b) {
        int cmp = Integer.compare(parseMajor(a), parseMajor(b));
        if (cmp != 0) return cmp;
        cmp = Integer.compare(parseMinor(a), parseMinor(b));
        if (cmp != 0) return cmp;
        return Integer.compare(parsePatch(a), parsePatch(b));
    }
}
