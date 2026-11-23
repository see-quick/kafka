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
import org.apache.kafka.common.test.container.KafkaConnectContainer;
import org.apache.kafka.common.test.container.KafkaStreamsContainer;
import org.apache.kafka.systemtests.KafkaVersions;

import java.nio.file.Paths;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The test jars the suite copies into containers (the Streams test apps, the Connect test
 * connectors) default to this checkout's builds, which use classes only this Kafka line ships
 * (e.g. {@code utils.internals.Exit} from 4.4). On an older image they fail late and obscurely:
 * a Streams app whose main thread died after {@code streams.start()} keeps processing but never
 * registers its shutdown hook, a connector create answers 500. So each is checked against the
 * image before the container starts, with the property to pass that release's own jar.
 */
public final class TestJars {
    private static final Pattern MAJOR_MINOR = Pattern.compile("(\\d+)\\.(\\d+)");

    private TestJars() {
    }

    /** The Streams test jars of {@code -PkafkaSystemTestsStreamsTestJar} must not be newer than {@code image}. */
    public static void requireStreamsTestJarsMatch(String image) {
        String jars = System.getProperty(KafkaStreamsContainer.STREAMS_TEST_JAR_PROPERTY, "");
        for (String jar : jars.split(",")) {
            if (jar.contains("kafka-streams-")) {
                requireNotNewerThanImage(jar.trim(), "kafka-streams-", image, "-PkafkaSystemTestsStreamsTestJar",
                    "that release's kafka-streams test jar");
            }
        }
    }

    /** The Connect test plugins jar of {@code -PkafkaSystemTestsConnectTestPluginsJar} must not be newer than the cluster's image. */
    public static void requireConnectTestPluginsMatch(ClusterInstance cluster) {
        requireNotNewerThanImage(System.getProperty(KafkaConnectContainer.TEST_PLUGINS_PROPERTY, ""), "connect-test-plugins-",
            ((ContainerClusterInstance) cluster).image(), "-PkafkaSystemTestsConnectTestPluginsJar",
            "that release's org.apache.kafka:connect-test-plugins jar");
    }

    private static void requireNotNewerThanImage(String jar, String namePrefix, String image, String property, String what) {
        Matcher jarVersion = MAJOR_MINOR.matcher(Paths.get(jar).getFileName().toString().replace(namePrefix, ""));
        Matcher imageVersion = MAJOR_MINOR.matcher(KafkaVersions.imageKafkaVersion(image));
        if (!jarVersion.lookingAt() || !imageVersion.lookingAt()) {
            return;
        }
        int jarLine = Integer.parseInt(jarVersion.group(1)) * 1000 + Integer.parseInt(jarVersion.group(2));
        int imageLine = Integer.parseInt(imageVersion.group(1)) * 1000 + Integer.parseInt(imageVersion.group(2));
        if (jarLine > imageLine) {
            throw new IllegalStateException("The test jar " + jar + " is newer than Kafka in " + image + " (" + imageVersion.group()
                + "), so its classes would not load there; pass " + what + " with " + property);
        }
    }
}
