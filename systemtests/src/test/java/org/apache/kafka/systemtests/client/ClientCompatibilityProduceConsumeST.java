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

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.systemtests.KafkaVersions;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Port of ducktape's {@code ClientCompatibilityProduceConsumeTest.test_produce_consume}
 * (tests/kafkatest/tests/client/client_compatibility_produce_consume_test.py): the clients of the
 * version under test produce to and consume from a cluster of every older release, and of their
 * own, and every record a producer saw acknowledged has to be consumed.
 *
 * <p>Unlike {@code CrossVersionST}, whose clients are the test JVM's own, the clients here are the
 * tools the image under test ships: two {@code kafka-verifiable-producer.sh} at 1000 records/s,
 * one {@code kafka-console-consumer.sh}, as in the original, against 3 brokers and a topic of 10
 * partitions with replication factor 2. The original's ProduceConsumeValidateTest flow is kept:
 * consumer first, producers until each has 1000 acks, producers stopped cleanly, then every acked
 * value must have been consumed (duplicates are fine, the producers are not idempotent).
 */
class ClientCompatibilityProduceConsumeST {
    private static final String TOPIC = "test_topic";
    private static final int NUM_PARTITIONS = 10;
    private static final short REPLICATION_FACTOR = 2;
    private static final int NUM_PRODUCERS = 2;
    private static final int MESSAGES_PER_PRODUCER = 1000;
    private static final String PRODUCER_THROUGHPUT = "1000";
    // ducktape's is_int_with_prefix: "<producer prefix>.<counter>".
    private static final Pattern INT_WITH_PREFIX = Pattern.compile("\\d+\\.\\d+");
    private static final Duration PRODUCE_TIMEOUT = Duration.ofMinutes(2);
    private static final Duration CONSUME_TIMEOUT = Duration.ofMinutes(1);

    static String[] brokerImages() {
        return KafkaVersions.crossVersionAndTargetImages();
    }

    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, containerImageSource = "brokerImages", respectImageOverride = false)
    @Timeout(300)
    void testProduceConsume(ClusterInstance cluster) throws Exception {
        cluster.createTopic(TOPIC, NUM_PARTITIONS, REPLICATION_FACTOR);
        String clientImage = KafkaVersions.targetImage();

        try (KafkaClientToolContainer consumer = KafkaClientToolContainer.consoleConsumer(cluster, clientImage, "console-consumer",
                 TOPIC, CONSUME_TIMEOUT);
             KafkaClientToolContainer producer1 = producer(cluster, clientImage, 1);
             KafkaClientToolContainer producer2 = producer(cluster, clientImage, 2)) {
            List<KafkaClientToolContainer> producers = List.of(producer1, producer2);
            consumer.start();
            producers.forEach(KafkaClientToolContainer::start);

            for (KafkaClientToolContainer producer : producers) {
                producer.waitUntil(() -> producer.ackedValues().size() >= MESSAGES_PER_PRODUCER, PRODUCE_TIMEOUT,
                    MESSAGES_PER_PRODUCER + " acked records");
            }
            // SIGTERM: the verifiable producer flushes and reports its last acks before exiting.
            producers.forEach(producer -> producer.terminate(Duration.ofSeconds(30)));

            Set<String> acked = new HashSet<>();
            producers.forEach(producer -> acked.addAll(producer.ackedValues()));
            consumer.waitUntil(() -> consumed(consumer).containsAll(acked), CONSUME_TIMEOUT, "all " + acked.size() + " acked records");
            consumer.terminate(Duration.ofSeconds(10));

            Set<String> missing = new HashSet<>(acked);
            missing.removeAll(consumed(consumer));
            assertTrue(acked.size() >= NUM_PRODUCERS * MESSAGES_PER_PRODUCER, "Only " + acked.size() + " records were acked");
            assertTrue(missing.isEmpty(), missing.size() + " of " + acked.size() + " acked records were never consumed, e.g. "
                + missing.stream().limit(10).collect(Collectors.toList()));
        }
    }

    private static KafkaClientToolContainer producer(ClusterInstance cluster, String image, int prefix) {
        return KafkaClientToolContainer.verifiableProducer(cluster, image, "verifiable-producer-" + prefix, TOPIC)
            .withArgs("--throughput", PRODUCER_THROUGHPUT, "--value-prefix", String.valueOf(prefix));
    }

    private static Set<String> consumed(KafkaClientToolContainer consumer) {
        return consumer.stdoutLines().stream().filter(line -> INT_WITH_PREFIX.matcher(line).matches()).collect(Collectors.toSet());
    }
}
