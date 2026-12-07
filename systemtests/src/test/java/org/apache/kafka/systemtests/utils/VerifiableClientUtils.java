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
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.systemtests.KafkaVersions;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reading the JSON events of {@code kafka-verifiable-producer.sh} and
 * {@code kafka-verifiable-consumer.sh} (see {@link KafkaClientToolContainer}), and ducktape's
 * delivery check on top of them.
 */
public final class VerifiableClientUtils {

    /** What ducktape's VerifiableProducer sets for {@code enable_idempotence=True}. */
    public static final Map<String, Object> IDEMPOTENT_PRODUCER_CONFIG = Map.of(
        "enable.idempotence", "true",
        "max.in.flight.requests.per.connection", "5",
        "retries", "1000000");
    private static final Duration CHECK_PRODUCING_TIMEOUT = Duration.ofSeconds(30);

    private VerifiableClientUtils() {
    }

    /**
     * A {@code kafka-verifiable-producer.sh} from the image under test writing {@code throughput}
     * records/s to {@code topic} until stopped, with ducktape's 30s request timeout.
     */
    public static KafkaClientToolContainer verifiableProducer(ClusterInstance cluster, String topic, int throughput) {
        return verifiableProducer(cluster, "verifiable-producer", topic, throughput);
    }

    /** {@link #verifiableProducer(ClusterInstance, String, int)} under its own name, for tests running several. */
    public static KafkaClientToolContainer verifiableProducer(ClusterInstance cluster, String name, String topic, int throughput) {
        return KafkaClientToolContainer.verifiableProducer(cluster, KafkaVersions.targetImage(), name, topic)
            .withArgs("--throughput", String.valueOf(throughput))
            .withClientConfig("request.timeout.ms", "30000");
    }

    /**
     * Follows a verifiable producer's acks as it prints them, for producers too busy to re-read
     * with {@link KafkaClientToolContainer#ackedValues()} (a million records take minutes to read
     * back). Register before the producer starts.
     */
    public static AckTracker trackAcks(KafkaClientToolContainer producer) {
        AckTracker tracker = new AckTracker();
        producer.withEventListener(tracker::onEvent);
        return tracker;
    }

    /** See {@link #trackAcks}. */
    public static final class AckTracker {
        private final AtomicLong acked = new AtomicLong();
        private volatile Long finalAcked;

        private AckTracker() {
        }

        private void onEvent(Map<String, Object> event) {
            Object name = event.get("name");
            if ("producer_send_success".equals(name)) {
                acked.incrementAndGet();
            } else if ("tool_data".equals(name)) {
                finalAcked = ((Number) event.get("acked")).longValue();
            }
        }

        /** Acks printed so far. */
        public long acked() {
            return acked.get();
        }

        /**
         * The producer's own count of acked records, from the summary it prints as it exits,
         * whether it finished or was stopped; waits for that summary.
         */
        public long finalAcked(Duration timeout) throws InterruptedException {
            WaitUtils.waitFor(() -> finalAcked != null, timeout, "the producer's summary of acked records");
            return finalAcked;
        }
    }

    /**
     * Produces exactly {@code count} records to {@code topic} with a verifiable producer and returns
     * the acked values, ducktape's produce_messages in its tiered storage tests.
     */
    public static List<String> produce(ClusterInstance cluster, String topic, int count, Duration timeout) throws InterruptedException {
        try (KafkaClientToolContainer producer = verifiableProducer(cluster, topic, 500).withArgs("--max-messages", String.valueOf(count))) {
            producer.start();
            producer.waitForExit(timeout);
            List<String> acked = producer.ackedValues();
            assertEquals(count, acked.size(), "Records acked by the producer");
            return acked;
        }
    }

    /** Waits until the producer has {@code total} acks in all, however many it had when called. */
    public static void awaitAckedTotal(KafkaClientToolContainer producer, int total, Duration timeout) throws InterruptedException {
        producer.waitUntil(() -> producer.ackedValues().size() >= total, timeout, total + " acks");
    }

    /** ducktape's await_produced_messages: {@code min} more acks than the producer has now. */
    public static void awaitAcked(KafkaClientToolContainer producer, int min, Duration timeout) throws InterruptedException {
        int target = producer.ackedValues().size() + min;
        producer.waitUntil(() -> producer.ackedValues().size() >= target, timeout, target + " acks");
    }

    /** The highest acked offset per partition, from the producer's producer_send_success events. */
    public static Map<Integer, Long> lastAckedOffsets(KafkaClientToolContainer producer) {
        Map<Integer, Long> offsets = new HashMap<>();
        for (Map<String, Object> event : producer.events("producer_send_success")) {
            offsets.merge(((Number) event.get("partition")).intValue(), ((Number) event.get("offset")).longValue(), Math::max);
        }
        return offsets;
    }

    /** The highest offset the group committed per partition, from the consumer's offsets_committed events. */
    @SuppressWarnings("unchecked")
    public static Map<Integer, Long> committedOffsets(KafkaClientToolContainer consumer) {
        Map<Integer, Long> committed = new HashMap<>();
        for (Map<String, Object> event : consumer.events("offsets_committed")) {
            if (!Boolean.TRUE.equals(event.get("success"))) {
                continue;
            }
            for (Map<String, Object> offset : (List<Map<String, Object>>) event.get("offsets")) {
                committed.merge(((Number) offset.get("partition")).intValue(), ((Number) offset.get("offset")).longValue(), Math::max);
            }
        }
        return committed;
    }

    /**
     * Whether the group committed beyond every acked offset, ducktape's await_consumed_offsets.
     * A committed offset is the next one to read, so it has to exceed the last acked one.
     */
    public static boolean committedPast(Map<Integer, Long> committed, Map<Integer, Long> lastAckedOffsets) {
        return lastAckedOffsets.entrySet().stream()
            .allMatch(acked -> committed.getOrDefault(acked.getKey(), -1L) > acked.getValue());
    }

    /** ducktape's check_alive: fails when any of {@code clients} has exited or timed out. */
    public static void assertAlive(List<KafkaClientToolContainer> clients) {
        var exited = clients.stream().filter(client -> !client.isRunning()).map(client -> String.join(",", client.getNetworkAliases())).collect(Collectors.toList());
        assertTrue(exited.isEmpty(), "Clients terminated or timed out: " + exited);
    }

    /** ducktape's check_producing: waits until {@code producer} has acked more than 5 further records. */
    public static void assertProducing(KafkaClientToolContainer producer) throws InterruptedException {
        int acked = producer.ackedValues().size();
        producer.waitUntil(() -> producer.ackedValues().size() > acked + 5, CHECK_PRODUCING_TIMEOUT,
            "more than 5 acks after " + acked + ", so it is still producing");
    }

    /** Every value the consumer printed, in order; needs the consumer to run with {@code --verbose}. */
    public static List<String> consumedValues(KafkaClientToolContainer consumer) {
        return consumer.events("record_data").stream().map(event -> String.valueOf(event.get("value"))).collect(Collectors.toList());
    }

    /**
     * ducktape's validate_delivery: more than {@code minAcked} records acked, every acked value
     * consumed, and with idempotence no value consumed twice.
     */
    public static void assertDelivered(List<String> acked, List<String> consumed, int minAcked, boolean idempotent) {
        Set<String> missing = new HashSet<>(acked);
        missing.removeAll(consumed);
        assertTrue(acked.size() > minAcked, "Only " + acked.size() + " records were acked");
        assertTrue(missing.isEmpty(), missing.size() + " of " + acked.size() + " acked records were never consumed, e.g. "
            + missing.stream().limit(10).collect(Collectors.toList()));
        if (idempotent) {
            int distinct = new HashSet<>(consumed).size();
            assertEquals(distinct, consumed.size(),
                (consumed.size() - distinct) + " duplicates were consumed even though idempotence was enabled");
        }
    }
}
