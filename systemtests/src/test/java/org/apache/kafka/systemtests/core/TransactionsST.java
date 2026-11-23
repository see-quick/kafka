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
package org.apache.kafka.systemtests.core;

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Param;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.systemtests.utils.BrokerFeatures;
import org.apache.kafka.systemtests.utils.TransactionsUtils;

import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;

/**
 * Port of ducktape's {@code TransactionsTest.test_transactions}
 * (tests/kafkatest/tests/core/transactions_test.py): transactional message copiers copy a seeded
 * input topic to an output topic while the brokers or the copiers are bounced, cleanly or hard,
 * and the output, read in read_committed mode both concurrently and afterwards, must hold every
 * input record exactly once, in order when there is a single partition.
 *
 * <p>Same matrix as the original: failure mode x bounce target x check order x group metadata x
 * quorum (isolated, combined) x consumer group protocol x transactions v2, on 3 brokers and one
 * controller. {@code transaction.version} is set through the Admin API, since the image formats
 * with its own default where ducktape passes it at format time.
 */
class TransactionsST {
    private static final String INPUT_TOPIC = "input-topic";
    private static final String OUTPUT_TOPIC = "output-topic";
    private static final short REPLICATION_FACTOR = 3;
    private static final Map<String, String> TOPIC_CONFIG = Map.of("min.insync.replicas", "2");
    private static final int SEED_MESSAGES = 100_000;

    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 1, parameters = {
        @ClusterParameter(name = "failureMode", values = {"hard_bounce", "clean_bounce"}),
        @ClusterParameter(name = "bounceTarget", values = {"brokers", "clients"}),
        @ClusterParameter(name = "checkOrder", values = {"true", "false"}),
        @ClusterParameter(name = "useGroupMetadata", values = {"true", "false"}),
        @ClusterParameter(name = "groupProtocol", values = {"classic", "consumer"}),
        @ClusterParameter(name = "useTransactionsV2", values = {"true", "false"})
    })
    @Timeout(1800)
    void testTransactions(ClusterInstance cluster,
                          @Param("failureMode") String failureMode,
                          @Param("bounceTarget") String bounceTarget,
                          @Param("checkOrder") boolean checkOrder,
                          @Param("useGroupMetadata") boolean useGroupMetadata,
                          @Param("groupProtocol") String groupProtocol,
                          @Param("useTransactionsV2") boolean useTransactionsV2) throws Exception {
        BrokerFeatures.setFeatureLevel(cluster, "transaction.version", (short) (useTransactionsV2 ? 2 : 0));
        // With one partition per topic the order can be checked; ducktape copies a third as much then.
        int inputPartitions = checkOrder ? 1 : 2;
        int messages = checkOrder ? SEED_MESSAGES / 3 : SEED_MESSAGES;
        cluster.createTopic(INPUT_TOPIC, inputPartitions, REPLICATION_FACTOR, TOPIC_CONFIG);
        cluster.createTopic(OUTPUT_TOPIC, checkOrder ? 1 : 3, REPLICATION_FACTOR, TOPIC_CONFIG);

        List<String> input = TransactionsUtils.seedMessages(cluster, INPUT_TOPIC, messages);
        List<String> concurrentlyConsumed = TransactionsUtils.copyMessagesTransactionally(cluster, INPUT_TOPIC, inputPartitions,
            OUTPUT_TOPIC, messages, "clean_bounce".equals(failureMode), "brokers".equals(bounceTarget), useGroupMetadata, groupProtocol);
        List<String> output = TransactionsUtils.readCommitted(cluster, OUTPUT_TOPIC, "verifying_consumer", groupProtocol, messages);

        TransactionsUtils.assertExactlyOnce(input, output, concurrentlyConsumed, checkOrder);
    }
}
