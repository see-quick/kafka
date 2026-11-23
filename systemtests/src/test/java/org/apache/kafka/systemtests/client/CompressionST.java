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

package org.apache.kafka.systemtests.client;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.ClusterSystemTests;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.systemtests.KafkaVersions;
import org.apache.kafka.systemtests.utils.ClientUtils;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests produce/consume for all compression types: snappy, gzip, lz4, zstd, none.
 *
 * <p>Two test variants:
 * <ul>
 *   <li>{@code testCompressedTopic} -- each compression type tested in isolation (one per invocation)</li>
 *   <li>{@code testAllCompressionsConcurrently} -- port of ducktape's
 *       {@code CompressionTest.test_compressed_topic} (tests/kafkatest/tests/client/compression_test.py):
 *       one broker, a topic of 10 partitions with replication factor 1, five
 *       {@code kafka-verifiable-producer.sh} at 1000 records/s each, one per compression type, and one
 *       {@code kafka-console-consumer.sh}. Consumer first, producers until each has 1000 acks, producers
 *       stopped cleanly, then every acked value must have been consumed, as in ducktape's
 *       ProduceConsumeValidateTest.</li>
 * </ul>
 */
public class CompressionST {

    private static final String[] COMPRESSION_TYPES = {"snappy", "gzip", "lz4", "zstd", "none"};
    private static final int NUM_MESSAGES = 1000;
    private static final int NUM_PARTITIONS = 10;
    private static final String PRODUCER_THROUGHPUT = "1000";
    // ducktape's is_int_with_prefix: "<producer prefix>.<counter>".
    private static final Pattern INT_WITH_PREFIX = Pattern.compile("\\d+\\.\\d+");
    private static final Duration PRODUCE_TIMEOUT = Duration.ofMinutes(2);
    private static final Duration CONSUME_TIMEOUT = Duration.ofMinutes(1);

    @ClusterSystemTests({
        @ClusterSystemTest(types = {Type.CO_KRAFT, Type.KRAFT}, tags = {"compression=snappy"}),
        @ClusterSystemTest(types = {Type.CO_KRAFT, Type.KRAFT}, tags = {"compression=gzip"}),
        @ClusterSystemTest(types = {Type.CO_KRAFT, Type.KRAFT}, tags = {"compression=lz4"}),
        @ClusterSystemTest(types = {Type.CO_KRAFT, Type.KRAFT}, tags = {"compression=zstd"}),
        @ClusterSystemTest(types = {Type.CO_KRAFT, Type.KRAFT}, tags = {"compression=none"})
    })
    void testCompressedTopic(ClusterInstance cluster) throws InterruptedException {
        String compressionType = cluster.config().tags().stream()
            .filter(t -> t.startsWith("compression="))
            .map(t -> t.substring("compression=".length()))
            .findFirst()
            .orElseThrow(() -> new IllegalStateException("Missing compression tag"));

        String topicName = "compression-test-" + compressionType;
        cluster.createTopic(topicName, NUM_PARTITIONS, (short) 1);

        ClientUtils.produceMessages(cluster, topicName, NUM_MESSAGES, compressionType);
        List<ConsumerRecord<String, String>> records = ClientUtils.consumeMessages(
            cluster, topicName, NUM_PARTITIONS, NUM_MESSAGES);

        assertEquals(NUM_MESSAGES, records.size(),
            "Expected " + NUM_MESSAGES + " messages with compression=" + compressionType);
    }

    @Timeout(300)
    @ClusterSystemTest(types = {Type.CO_KRAFT, Type.KRAFT}, brokers = 1)
    void testAllCompressionsConcurrently(ClusterInstance cluster) throws Exception {
        String topic = "test_topic";
        cluster.createTopic(topic, NUM_PARTITIONS, (short) 1);
        String clientImage = KafkaVersions.targetImage();

        List<KafkaClientToolContainer> producers = new ArrayList<>();
        try (KafkaClientToolContainer consumer = KafkaClientToolContainer.consoleConsumer(cluster, clientImage, "console-consumer",
                topic, CONSUME_TIMEOUT)) {
            for (int i = 0; i < COMPRESSION_TYPES.length; i++) {
                producers.add(KafkaClientToolContainer.verifiableProducer(cluster, clientImage, "verifiable-producer-" + COMPRESSION_TYPES[i], topic)
                    .withArgs("--throughput", PRODUCER_THROUGHPUT, "--value-prefix", String.valueOf(i))
                    .withClientConfig("compression.type", COMPRESSION_TYPES[i]));
            }
            consumer.start();
            producers.forEach(KafkaClientToolContainer::start);

            for (KafkaClientToolContainer producer : producers) {
                producer.waitUntil(() -> producer.ackedValues().size() >= NUM_MESSAGES, PRODUCE_TIMEOUT,
                    NUM_MESSAGES + " acked records");
            }
            // SIGTERM: the verifiable producer flushes and reports its last acks before exiting.
            producers.forEach(producer -> producer.terminate(Duration.ofSeconds(30)));

            Set<String> acked = new HashSet<>();
            producers.forEach(producer -> acked.addAll(producer.ackedValues()));
            consumer.waitUntil(() -> consumed(consumer).containsAll(acked), CONSUME_TIMEOUT, "all " + acked.size() + " acked records");
            consumer.terminate(Duration.ofSeconds(10));

            Set<String> missing = new HashSet<>(acked);
            missing.removeAll(consumed(consumer));
            assertTrue(acked.size() >= COMPRESSION_TYPES.length * NUM_MESSAGES, "Only " + acked.size() + " records were acked");
            assertTrue(missing.isEmpty(), missing.size() + " of " + acked.size() + " acked records were never consumed, e.g. "
                + missing.stream().limit(10).collect(Collectors.toList()));
        } finally {
            producers.forEach(KafkaClientToolContainer::close);
        }
    }

    private static Set<String> consumed(KafkaClientToolContainer consumer) {
        return consumer.stdoutLines().stream().filter(line -> INT_WITH_PREFIX.matcher(line).matches()).collect(Collectors.toSet());
    }
}
