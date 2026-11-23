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
import java.util.Map;

/**
 * The flow of ducktape's EndToEndTest (tests/kafkatest/tests/end_to_end.py), which most of its core
 * tests build on: a {@code kafka-verifiable-producer.sh} at 1000 records/s and a
 * {@code kafka-verifiable-consumer.sh} in one group, both from the image under test, run while a
 * test-supplied action disturbs the cluster. The consumer first has to see 5 records, then the
 * action runs, then the producer goes on to more than 5000 acks and is stopped cleanly, the group
 * has to commit past every acked offset, and every acked value must have been consumed.
 */
public final class EndToEndUtils {
    private static final String GROUP = "test_group";
    private static final String THROUGHPUT = "1000";
    private static final int STARTUP_RECORDS = 5;
    private static final int MIN_RECORDS = 5000;
    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration PRODUCE_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration CONSUME_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration CLIENT_STOP_GRACE = Duration.ofSeconds(30);

    /** What a test does to the cluster while the clients run. */
    @FunctionalInterface
    public interface ClusterAction {
        void run(ClusterInstance cluster) throws Exception;
    }

    private EndToEndUtils() {
    }

    /**
     * Runs the producer and consumer on {@code topic} around {@code action} and validates delivery.
     *
     * @param producerConfig extra producer properties, e.g. {@link VerifiableClientUtils#IDEMPOTENT_PRODUCER_CONFIG}
     * @param idempotent     whether duplicates fail the test, as with an idempotent producer
     */
    public static void produceConsumeValidate(ClusterInstance cluster, String topic, Map<String, Object> producerConfig,
                                              boolean idempotent, ClusterAction action) throws Exception {
        produceConsumeValidate(cluster, topic, producerConfig, idempotent, null, null, null, action);
    }

    /**
     * {@link #produceConsumeValidate(ClusterInstance, String, Map, boolean, ClusterAction)} with the
     * consumer on {@code groupProtocol} ({@code classic} or {@code consumer}), ducktape's
     * {@code consumer_group.maybe_set_group_protocol}.
     */
    public static void produceConsumeValidate(ClusterInstance cluster, String topic, Map<String, Object> producerConfig,
                                              boolean idempotent, String groupProtocol, ClusterAction action) throws Exception {
        produceConsumeValidate(cluster, topic, producerConfig, idempotent, null, null, groupProtocol, action);
    }

    /**
     * {@link #produceConsumeValidate(ClusterInstance, String, Map, boolean, ClusterAction)} with the
     * clients on another container-side listener, e.g. one a test opened during a security
     * rolling upgrade, authenticating with {@code mechanism} (null unless SASL).
     */
    public static void produceConsumeValidate(ClusterInstance cluster, String topic, Map<String, Object> producerConfig,
                                              boolean idempotent, String listener, String mechanism, ClusterAction action) throws Exception {
        produceConsumeValidate(cluster, topic, producerConfig, idempotent, listener, mechanism, null, action);
    }

    private static void produceConsumeValidate(ClusterInstance cluster, String topic, Map<String, Object> producerConfig, boolean idempotent,
                                               String listener, String mechanism, String groupProtocol, ClusterAction action) throws Exception {
        String image = KafkaVersions.targetImage();
        try (KafkaClientToolContainer producer = KafkaClientToolContainer.verifiableProducer(cluster, image, "verifiable-producer", topic)
                 .withArgs("--throughput", THROUGHPUT);
             KafkaClientToolContainer consumer = KafkaClientToolContainer.verifiableConsumer(cluster, image, "verifiable-consumer", topic, GROUP)
                 .withArgs("--verbose")) {
            if (listener != null) {
                producer.onListener(listener, mechanism);
                consumer.onListener(listener, mechanism);
            }
            if (groupProtocol != null) {
                consumer.withArgs("--group-protocol", groupProtocol);
            }
            producerConfig.forEach(producer::withClientConfig);
            producer.start();
            consumer.start();

            consumer.waitUntil(() -> VerifiableClientUtils.consumedValues(consumer).size() >= STARTUP_RECORDS, STARTUP_TIMEOUT,
                STARTUP_RECORDS + " consumed records");

            action.run(cluster);

            producer.waitUntil(() -> producer.ackedValues().size() > MIN_RECORDS, PRODUCE_TIMEOUT, "more than " + MIN_RECORDS + " acks");
            producer.terminate(CLIENT_STOP_GRACE);
            Map<Integer, Long> lastAckedOffsets = VerifiableClientUtils.lastAckedOffsets(producer);

            try {
                consumer.waitUntil(() -> VerifiableClientUtils.committedPast(VerifiableClientUtils.committedOffsets(consumer), lastAckedOffsets),
                    CONSUME_TIMEOUT, "commits past the last acked offsets");
            } catch (IllegalStateException e) {
                throw new AssertionError("The group did not commit past every acked offset: last acked per partition "
                    + lastAckedOffsets + ", committed " + VerifiableClientUtils.committedOffsets(consumer), e);
            }
            consumer.terminate(CLIENT_STOP_GRACE);

            VerifiableClientUtils.assertDelivered(producer.ackedValues(), VerifiableClientUtils.consumedValues(consumer),
                MIN_RECORDS, idempotent);
        }
    }
}
