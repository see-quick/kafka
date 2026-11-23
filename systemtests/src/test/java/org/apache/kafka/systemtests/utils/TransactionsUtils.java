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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The pieces of ducktape's transactions_test (tests/kafkatest/tests/core/transactions_test.py and
 * utils/transactions_utils.py): seeding, transactional copiers, read_committed consumers, bounces
 * and the exactly-once checks.
 */
public final class TransactionsUtils {
    // ducktape's values: the transaction timeout is below the progress timeout but at least the
    // 30 s request timeout, which a produce may wait out while a broker is hard-bounced.
    private static final int TRANSACTION_SIZE = 750;
    private static final int TRANSACTION_TIMEOUT_MS = 40_000;
    private static final Duration PROGRESS_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration COPIER_TIMEOUT = Duration.ofSeconds(120);
    private static final Duration CONSUMER_START_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration DRAIN_TIMEOUT = Duration.ofSeconds(90);
    private static final Duration SEED_TIMEOUT = Duration.ofMinutes(10);
    private static final Duration CONSUMER_IDLE_TIMEOUT = Duration.ofMinutes(10);
    private static final String COPIER_GROUP = "transactions-test-consumer-group";
    private static final int CLIENT_BOUNCES = 3;
    private static final double BOUNCE_AT_PROGRESS_PERCENT = 20.0;

    private TransactionsUtils() {
    }

    /** Produces {@code count} integers to {@code topic} with an idempotent producer and returns the acked values in order. */
    public static List<String> seedMessages(ClusterInstance cluster, String topic, int count) throws InterruptedException {
        try (KafkaClientToolContainer producer = KafkaClientToolContainer.verifiableProducer(cluster, KafkaVersions.targetImage(),
                "seed-producer", topic).withArgs("--max-messages", String.valueOf(count))) {
            VerifiableClientUtils.IDEMPOTENT_PRODUCER_CONFIG.forEach(producer::withClientConfig);
            producer.start();
            long exitCode = producer.waitForExit(SEED_TIMEOUT);
            List<String> acked = producer.ackedValues();
            assertEquals(count, acked.size(), "The seed producer (exit code " + exitCode + ") acked " + acked.size() + " of " + count);
            return acked;
        }
    }

    /**
     * A transactional message copier for one input partition, which a bounce replaces with a new
     * container under the same transactional id, as ducktape restarts the process.
     */
    public static final class TransactionalCopier implements AutoCloseable {
        private final ClusterInstance cluster;
        private final String inputTopic;
        private final int inputPartition;
        private final String outputTopic;
        private final boolean useGroupMetadata;
        private final List<KafkaClientToolContainer> containers = new ArrayList<>();
        private int restarts;

        TransactionalCopier(ClusterInstance cluster, String inputTopic, int inputPartition, String outputTopic, boolean useGroupMetadata) {
            this.cluster = cluster;
            this.inputTopic = inputTopic;
            this.inputPartition = inputPartition;
            this.outputTopic = outputTopic;
            this.useGroupMetadata = useGroupMetadata;
            startContainer();
        }

        String transactionalId() {
            return "copier-" + inputPartition;
        }

        private KafkaClientToolContainer current() {
            return containers.get(containers.size() - 1);
        }

        private void startContainer() {
            KafkaClientToolContainer copier = KafkaClientToolContainer.transactionalMessageCopier(cluster, KafkaVersions.targetImage(),
                transactionalId() + "-" + restarts, transactionalId(), COPIER_GROUP, inputTopic, inputPartition, outputTopic,
                // Random aborts on, ducktape's TransactionalMessageCopier default: about every third
                // transaction is aborted, which read_committed consumers must never see.
                TRANSACTION_SIZE, TRANSACTION_TIMEOUT_MS, useGroupMetadata, true);
            containers.add(copier);
            copier.start();
        }

        private Map<String, Object> lastStatus() {
            List<Map<String, Object>> statuses = current().events().stream().filter(event -> event.containsKey("stage")).collect(Collectors.toList());
            return statuses.isEmpty() ? Map.of() : statuses.get(statuses.size() - 1);
        }

        /**
         * ducktape's progress_percent: consumed / (consumed + remaining) of the current process,
         * 100 when it has nothing to copy, 0 before its first status.
         */
        double progressPercent() {
            Map<String, Object> status = lastStatus();
            if (status.isEmpty()) {
                return 0;
            }
            long consumed = ((Number) status.get("consumed")).longValue();
            long remaining = ((Number) status.get("remaining")).longValue();
            return consumed + remaining == 0 ? 100 : 100.0 * consumed / (consumed + remaining);
        }

        /**
         * Done once any of its processes shut down with nothing left to copy. Like ducktape's
         * message_copy_finished it stays done, even though a later process would find no work.
         */
        boolean isDone() {
            return containers.stream().anyMatch(container -> container.events().stream()
                .anyMatch(event -> "ShutdownComplete".equals(event.get("stage"))
                    && ((Number) event.get("remaining")).longValue() == 0));
        }

        /**
         * Stops the copier with SIGTERM or SIGKILL and starts a new one under the same
         * transactional id; a copier that is done is left alone, as in ducktape.
         */
        void restart(boolean clean) {
            if (isDone()) {
                return;
            }
            if (clean) {
                current().terminate(Duration.ofSeconds(60));
            } else {
                current().kill();
            }
            restarts++;
            startContainer();
        }

        @Override
        public void close() {
            containers.forEach(KafkaClientToolContainer::close);
        }
    }

    /**
     * ducktape's copy_messages_transactionally: one copier per input partition and a read_committed
     * consumer on the output topic, then bounces of the brokers or of the copiers, cleanly or hard,
     * until every copier finished. Returns what the concurrent consumer read meanwhile.
     */
    public static List<String> copyMessagesTransactionally(ClusterInstance cluster, String inputTopic, int inputPartitions,
                                                           String outputTopic, int messages, boolean clean, boolean bounceBrokers,
                                                           boolean useGroupMetadata, String groupProtocol) throws Exception {
        List<TransactionalCopier> copiers = new ArrayList<>();
        try {
            // Copiers first: the consumer only counts as started once it read a copied record.
            for (int partition = 0; partition < inputPartitions; partition++) {
                copiers.add(new TransactionalCopier(cluster, inputTopic, partition, outputTopic, useGroupMetadata));
            }
            try (KafkaClientToolContainer consumer = startConsumer(cluster, outputTopic, "concurrent_consumer", groupProtocol)) {
                return bounceAndDrain(cluster, copiers, consumer, messages, clean, bounceBrokers);
            }
        } finally {
            copiers.forEach(TransactionalCopier::close);
        }
    }

    private static List<String> bounceAndDrain(ClusterInstance cluster, List<TransactionalCopier> copiers, KafkaClientToolContainer consumer,
                                               int messages, boolean clean, boolean bounceBrokers) throws InterruptedException {
        if (bounceBrokers) {
            BrokerFailureUtils.bounceAllBrokers(cluster, clean);
        } else {
            for (int round = 0; round < CLIENT_BOUNCES; round++) {
                for (TransactionalCopier copier : copiers) {
                    WaitUtils.waitFor(() -> copier.progressPercent() >= BOUNCE_AT_PROGRESS_PERCENT, PROGRESS_TIMEOUT,
                        copier.transactionalId() + " to copy " + BOUNCE_AT_PROGRESS_PERCENT + "% of its remaining records");
                    copier.restart(clean);
                }
            }
        }
        for (TransactionalCopier copier : copiers) {
            WaitUtils.waitFor(copier::isDone, COPIER_TIMEOUT, copier.transactionalId() + " to copy all records");
        }
        return drain(consumer, messages);
    }

    /** Reads {@code topic} from the beginning in read_committed mode until it has {@code messages} records. */
    public static List<String> readCommitted(ClusterInstance cluster, String topic, String group, String groupProtocol,
                                             int messages) throws InterruptedException {
        try (KafkaClientToolContainer consumer = startConsumer(cluster, topic, group, groupProtocol)) {
            return drain(consumer, messages);
        }
    }

    private static KafkaClientToolContainer startConsumer(ClusterInstance cluster, String topic, String group,
                                                          String groupProtocol) throws InterruptedException {
        KafkaClientToolContainer consumer = KafkaClientToolContainer.consoleConsumer(cluster, KafkaVersions.targetImage(),
                group.replace('_', '-'), topic, CONSUMER_IDLE_TIMEOUT)
            .withArgs("--group", group, "--isolation-level", "read_committed")
            .withClientConfig("group.protocol", groupProtocol);
        consumer.start();
        consumer.waitUntil(() -> !values(consumer).isEmpty(), CONSUMER_START_TIMEOUT, "any consumed record");
        return consumer;
    }

    private static List<String> drain(KafkaClientToolContainer consumer, int messages) throws InterruptedException {
        consumer.waitUntil(() -> values(consumer).size() >= messages, DRAIN_TIMEOUT, messages + " consumed records");
        consumer.terminate(Duration.ofSeconds(10));
        return values(consumer);
    }

    private static List<String> values(KafkaClientToolContainer consumer) {
        return consumer.stdoutLines().stream().filter(line -> line.matches("\\d+")).collect(Collectors.toList());
    }

    /** ducktape's checks: no duplicates, the same records in, out and seen concurrently, and with one partition the same order. */
    public static void assertExactlyOnce(List<String> input, List<String> output, List<String> concurrentlyConsumed, boolean checkOrder) {
        assertEquals(0, output.size() - new HashSet<>(output).size(), "Duplicates in the output topic");
        assertEquals(new HashSet<>(input), new HashSet<>(output),
            "Input and output differ: " + input.size() + " input, " + output.size() + " output records");
        assertEquals(0, concurrentlyConsumed.size() - new HashSet<>(concurrentlyConsumed).size(), "Duplicates in the concurrently consumed records");
        assertEquals(new HashSet<>(input), new HashSet<>(concurrentlyConsumed), "The concurrent consumer saw other records than the input");
        if (checkOrder) {
            List<Integer> inputNumbers = input.stream().map(Integer::valueOf).collect(Collectors.toList());
            List<Integer> sorted = new ArrayList<>(inputNumbers);
            Collections.sort(sorted);
            assertTrue(inputNumbers.equals(sorted), "The seed records themselves were not in order");
            assertEquals(input, output, "Output records are not in order");
            assertEquals(output, concurrentlyConsumed, "Concurrently consumed records are not in order");
        }
    }
}
