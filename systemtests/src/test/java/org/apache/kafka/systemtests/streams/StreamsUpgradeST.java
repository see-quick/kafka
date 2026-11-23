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
package org.apache.kafka.systemtests.streams;

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Param;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.systemtests.utils.StreamsUpgradeUtils;
import org.apache.kafka.systemtests.utils.StreamsUpgradeUtils.Processor;
import org.apache.kafka.systemtests.utils.StreamsUpgradeUtils.Release;
import org.apache.kafka.systemtests.utils.StreamsUpgradeUtils.UpgradeGroup;
import org.apache.kafka.systemtests.utils.WaitUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Port of ducktape's {@code StreamsUpgradeTest} (tests/kafkatest/tests/streams/streams_upgrade_test.py):
 * three Streams processors next to a smoke test driver on one combined KRaft node of the release
 * under test, bounced one at a time onto another Streams release over their own state.
 *
 * <p>From versions are resolved when the tests are discovered: every release of
 * {@code KafkaVersions.versionImages()} older than the image under test that has an
 * upgrade-system-tests module, i.e. the original's {@code fk_join_versions} from 3.7 (its
 * {@code metadata_2_versions}, 2.4 to 3.3, are below the oldest image). The old
 * processors need images with libstdc++ for RocksDB, so not the published Alpine
 * {@code apache/kafka} ones: map images that have it with {@code -PkafkaSystemTestsImages}. Where ducktape
 * sleeps between generation checks, the version probing test polls.
 */
class StreamsUpgradeST {
    private static final Duration WAIT = Duration.ofSeconds(60);
    private static final int HIGHEST_VERSION = 11;
    private static final String FUTURE_ASSIGNOR =
        "partition.assignment.strategy = [org.apache.kafka.streams.tests.StreamsUpgradeTest$FutureStreamsPartitionAssignor]";
    private static final String VERSION_PROBING = "Sent a version " + (HIGHEST_VERSION + 1) + " subscription and got version "
        + HIGHEST_VERSION + " assignment back (successful version probing). Downgrade subscription metadata to commonly supported version "
        + HIGHEST_VERSION + " and trigger new rebalance.";
    private static final String END_OF_UPGRADE = "Sent a version " + HIGHEST_VERSION + " subscription and group's latest commonly supported version is "
        + (HIGHEST_VERSION + 1) + " (successful version probing and end of rolling upgrade). Upgrading subscription metadata version to "
        + (HIGHEST_VERSION + 1) + " for next rebalance.";
    private static final String FOLLOWUP_REBALANCE = "Triggering the followup rebalance scheduled for";

    static String[] olderReleases() {
        return StreamsUpgradeUtils.olderReleases();
    }

    // The original's from versions end at 4.1, the last release with a state updater config.
    static String[] olderReleasesForStateUpdater() {
        return StreamsUpgradeUtils.olderReleasesUpTo("4.1");
    }

    @ClusterSystemTest(types = Type.CO_KRAFT, brokers = 1, controllers = 1,
        parameters = @ClusterParameter(name = "fromVersion", valuesSource = "olderReleases"))
    @Timeout(1800)
    void testRollingUpgradeWith2Bounces(ClusterInstance cluster, @Param("fromVersion") String fromVersion) throws Exception {
        Release from = Release.of(fromVersion);
        Release to = Release.underTest(cluster);
        // Every from version here supports foreign key joins.
        Map<String, String> extraProperties = Map.of("test.run_fk_join", "true");
        StreamsUpgradeUtils.createTopics(cluster);

        try (UpgradeGroup group = new UpgradeGroup(cluster)) {
            group.startDriver();
            group.startAllWith(from, extraProperties);
            // First rolling bounce onto the release under test, with upgrade.from.
            for (Processor processor : group.shuffled()) {
                group.stopStartBounce(processor, fromVersion, to, extraProperties);
            }
            // Second rolling bounce, without it.
            for (Processor processor : group.shuffled()) {
                group.stopStartBounce(processor, null, to, extraProperties);
            }
            group.stopAndAwait();
        }
    }

    @ClusterSystemTest(types = Type.CO_KRAFT, brokers = 1, controllers = 1)
    @Timeout(1800)
    void testVersionProbingUpgrade(ClusterInstance cluster) throws Exception {
        Release release = Release.underTest(cluster);
        StreamsUpgradeUtils.createTopics(cluster);

        try (UpgradeGroup group = new UpgradeGroup(cluster)) {
            group.startDriver();
            group.startAllWith(release, Map.of());

            List<Processor> oldProcessors = new ArrayList<>(group.processors());
            for (Processor processor : group.shuffled()) {
                List<Processor> others = group.processors().stream().filter(p -> p != processor).toList();
                int[] endOfUpgradeBefore = others.stream().mapToInt(p -> p.app().printedCount(END_OF_UPGRADE)).toArray();
                int[] followupBefore = others.stream().mapToInt(p -> p.app().printedCount(FOLLOWUP_REBALANCE)).toArray();

                processor.stop();
                processor.start(release, null, true, Map.of());
                oldProcessors.remove(processor);

                processor.app().awaitPrinted("Kafka version: " + release.version(), WAIT);
                processor.app().awaitPrinted(FUTURE_ASSIGNOR, WAIT);
                if (!oldProcessors.isEmpty()) {
                    processor.app().awaitPrinted(VERSION_PROBING, WAIT);
                    processor.app().awaitPrinted(FOLLOWUP_REBALANCE, WAIT);
                } else {
                    for (int i = 0; i < others.size(); i++) {
                        others.get(i).app().awaitPrintedMore(END_OF_UPGRADE, endOfUpgradeBefore[i], WAIT);
                        others.get(i).app().awaitPrintedMore(FOLLOWUP_REBALANCE, followupBefore[i], WAIT);
                    }
                }

                // Version probing triggers a second rebalance, after which all three are on one generation.
                WaitUtils.waitFor(() -> group.processors().stream().map(Processor::lastGeneration)
                        .filter(Optional::isPresent).map(Optional::get).distinct().count() == 1
                        && group.processors().stream().allMatch(p -> p.lastGeneration().isPresent()),
                    Duration.ofSeconds(50), "all three processors to have the synchronized generation number");

                if (!oldProcessors.isEmpty()) {
                    for (Processor p : group.processors()) {
                        assertFalse(p.app().printed(END_OF_UPGRADE), "Kafka Streams failed with 'group member upgraded to metadata 8 too early'");
                    }
                }
            }
            group.stopAndAwait();
        }
    }

    @ClusterSystemTest(types = Type.CO_KRAFT, brokers = 1, controllers = 1,
        parameters = {
            @ClusterParameter(name = "fromVersion", valuesSource = "olderReleasesForStateUpdater"),
            @ClusterParameter(name = "upgrade", values = {"true", "false"})
        })
    @Timeout(1800)
    void testUpgradeDowngradeStateUpdater(ClusterInstance cluster, @Param("fromVersion") String fromVersion,
                                          @Param("upgrade") boolean upgrade) throws Exception {
        Release old = Release.of(fromVersion);
        Release underTest = Release.underTest(cluster);
        // State updater disabled on the old release (from 3.8 a config, before always off); the
        // release under test has no such config, its state updater is always on.
        Map<String, String> oldProperties = Map.of("__state.updater.enabled__", "false");
        Release first = upgrade ? old : underTest;
        Map<String, String> firstProperties = upgrade ? oldProperties : Map.of();
        Release second = upgrade ? underTest : old;
        Map<String, String> secondProperties = upgrade ? Map.of() : oldProperties;
        StreamsUpgradeUtils.createTopics(cluster);

        try (UpgradeGroup group = new UpgradeGroup(cluster)) {
            group.startDriver();
            group.startAllWith(first, firstProperties);
            for (Processor processor : group.shuffled()) {
                group.stopStartBounce(processor, null, second, secondProperties);
            }
            group.stopAndAwait();
        }
    }
}
