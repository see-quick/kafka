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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.FeatureUpdate;
import org.apache.kafka.clients.admin.FinalizedVersionRange;
import org.apache.kafka.clients.admin.UpdateFeaturesOptions;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.server.common.MetadataVersion;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Version guards that ask the running cluster what it supports, rather than trusting the checkout.
 *
 * <p>The suite follows trunk while the image under test is pinned to a release (a
 * 4.3.1 build, an older {@code apache/kafka:<version>} for cross-version tests). The checkout's own
 * {@link MetadataVersion} constants therefore say nothing about the broker, and a test for a
 * feature the broker predates would fail on a missing config or API rather than being reported as
 * not applicable. Tests that need a feature declare its metadata version up front through
 * {@link #assumeMetadataVersionAtLeast}, and skip cleanly on older brokers.
 *
 * <p>The finalized {@code metadata.version} comes from {@code describeFeatures}, so it reflects
 * what the cluster actually finalized: after an upgrade that has not yet run
 * {@code kafka-features.sh upgrade} it is still the old level, which is the right answer for a
 * feature gate.
 */
public final class BrokerFeatures {

    private BrokerFeatures() {
    }

    /**
     * The finalized {@code metadata.version} feature level of the cluster.
     */
    public static short finalizedMetadataLevel(ClusterInstance cluster) {
        try (Admin admin = cluster.admin()) {
            FinalizedVersionRange range = admin.describeFeatures().featureMetadata().get()
                .finalizedFeatures().get(MetadataVersion.FEATURE_NAME);
            if (range == null) {
                throw new IllegalStateException("Cluster reports no finalized " + MetadataVersion.FEATURE_NAME);
            }
            return range.maxVersionLevel();
        } catch (ExecutionException e) {
            throw new RuntimeException("describeFeatures failed", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while describing features", e);
        }
    }

    /**
     * Skips the calling test unless the cluster has finalized at least the given metadata version.
     * The skip reason names both versions, so a run against an older image shows which feature
     * was not applicable rather than a bare skip.
     */
    /**
     * Finalizes {@code feature} at {@code level}, upgrading or (safely) downgrading it, and waits
     * until the cluster reports it. The image formats with its own defaults, so this is how a test
     * picks e.g. the transaction protocol ducktape chooses at format time.
     */
    public static void setFeatureLevel(ClusterInstance cluster, String feature, short level) throws InterruptedException {
        try (Admin admin = cluster.admin()) {
            short current = finalizedLevel(admin, feature);
            if (current != level) {
                FeatureUpdate.UpgradeType type = level > current ? FeatureUpdate.UpgradeType.UPGRADE : FeatureUpdate.UpgradeType.SAFE_DOWNGRADE;
                admin.updateFeatures(Map.of(feature, new FeatureUpdate(level, type)), new UpdateFeaturesOptions()).all().get();
            }
        } catch (ExecutionException e) {
            throw new RuntimeException("Could not set " + feature + " to " + level, e.getCause());
        }
        WaitUtils.waitFor(() -> {
            try (Admin admin = cluster.admin()) {
                return finalizedLevel(admin, feature) == level;
            } catch (ExecutionException e) {
                return false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }, Duration.ofSeconds(60), feature + " to be finalized at " + level);
    }

    /** A feature's finalized level, 0 when it is not finalized. */
    private static short finalizedLevel(Admin admin, String feature) throws ExecutionException, InterruptedException {
        FinalizedVersionRange range = admin.describeFeatures().featureMetadata().get().finalizedFeatures().get(feature);
        return range == null ? 0 : range.maxVersionLevel();
    }

    public static void assumeMetadataVersionAtLeast(ClusterInstance cluster, MetadataVersion required) {
        short level = finalizedMetadataLevel(cluster);
        assumeTrue(level >= required.featureLevel(),
            "Requires metadata.version " + required + " (level " + required.featureLevel()
                + "), cluster has finalized " + describeLevel(level));
    }

    private static String describeLevel(short level) {
        try {
            return MetadataVersion.fromFeatureLevel(level) + " (level " + level + ")";
        } catch (IllegalArgumentException e) {
            // A broker newer than this checkout; the level alone still says what we need.
            return "level " + level + " (unknown to this checkout)";
        }
    }
}
