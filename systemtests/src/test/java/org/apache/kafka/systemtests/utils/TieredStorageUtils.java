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
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.test.ClusterInstance;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * Topics on tiered storage, for clusters started with {@code @ClusterSystemTest(tieredStorage = true)},
 * as ducktape's tiered storage tests create and watch them.
 */
public final class TieredStorageUtils {

    private TieredStorageUtils() {
    }

    /**
     * A single-partition topic on remote storage whose segments roll after every record (a 12-byte
     * index holds one entry), so records leave local storage once {@code localRetentionMs} has passed.
     */
    public static void createRemoteStorageTopic(ClusterInstance cluster, String name, long retentionMs, long localRetentionMs)
        throws Exception {
        cluster.createTopic(name, 1, (short) 1, Map.of(
            "remote.storage.enable", "true",
            "retention.ms", String.valueOf(retentionMs),
            "local.retention.ms", String.valueOf(localRetentionMs),
            "index.interval.bytes", "1",
            "segment.index.bytes", "12"));
    }

    /** The first offset of {@code topic}'s partition still on the broker's local disk. */
    public static long earliestLocalOffset(ClusterInstance cluster, String topic, int partition) {
        TopicPartition tp = new TopicPartition(topic, partition);
        try (Admin admin = cluster.admin()) {
            return admin.listOffsets(Map.of(tp, OffsetSpec.earliestLocal())).partitionResult(tp).get().offset();
        } catch (ExecutionException e) {
            return -1;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return -1;
        }
    }

    /** Waits until local storage starts at {@code offset} or later, i.e. everything before it is only remote. */
    public static void awaitTieredUpTo(ClusterInstance cluster, String topic, int partition, long offset, Duration timeout)
        throws InterruptedException {
        WaitUtils.waitFor(() -> earliestLocalOffset(cluster, topic, partition) >= offset, timeout,
            topic + "-" + partition + " to be tiered and removed locally up to offset " + offset);
    }
}
