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

import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.ClusterSystemTests;
import org.apache.kafka.common.test.api.Param;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.systemtests.utils.BrokerFailureUtils;
import org.apache.kafka.systemtests.utils.BrokerFailureUtils.FailureMode;
import org.apache.kafka.systemtests.utils.EndToEndUtils;
import org.apache.kafka.systemtests.utils.VerifiableClientUtils;
import org.apache.kafka.systemtests.utils.security.FipsUtils;

import org.junit.jupiter.api.Timeout;

import java.util.Map;

/**
 * Port of ducktape's {@code ReplicationTest.test_replication_with_broker_failure}
 * (tests/kafkatest/tests/core/replication_test.py): data acked by the brokers must still be
 * consumable after the leader of the topic's first partition is shut down or bounced, cleanly
 * (SIGTERM) or hard (SIGKILL).
 *
 * <p>Setup as in the original: 3 brokers, a topic of 3 partitions with replication factor 3 and
 * {@code min.insync.replicas=2}, verifiable clients around the failure as in ducktape's
 * EndToEndTest (see {@link EndToEndUtils}), then every acked value must have been consumed, and
 * with idempotence exactly once.
 *
 * <p>The matrix follows the original's KRaft rows. {@code broker_type} is always {@code leader},
 * since the {@code controller} type only existed for ZooKeeper. The gzip row's {@code tls_version}
 * is left out because it runs PLAINTEXT, where the TLS version changes nothing. The
 * {@code client_sasl_mechanism=PLAIN} row runs PLAIN and GSSAPI between brokers, and is skipped on
 * FIPS hosts, where the JDK has no SASL/PLAIN client.
 *
 * <p>The failures are {@link BrokerFailureUtils}'s; unlike the original's fixed 23 s after each
 * hard kill, a hard bounce waits for the controller to fence the killed broker.
 */
class ReplicationST {
    private static final String TOPIC = "test_topic";
    private static final int PARTITIONS = 3;
    private static final short REPLICATION_FACTOR = 3;
    private static final Map<String, String> TOPIC_CONFIG = Map.of("min.insync.replicas", "2");

    // failure_mode x security_protocol=[PLAINTEXT, SASL_SSL] x metadata_quorum=[isolated_kraft, combined_kraft].
    // SASL_SSL is GSSAPI for clients and between brokers, the original's defaults.
    @ClusterSystemTests(value = {
        @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1),
        @ClusterSystemTest(types = {Type.CO_KRAFT}, brokers = 3, controllers = 3),
        @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1, brokerSecurityProtocol = SecurityProtocol.SASL_SSL,
            serverProperties = {
                @ClusterConfigProperty(key = "sasl.enabled.mechanisms", value = "GSSAPI"),
                @ClusterConfigProperty(key = "inter.broker.listener.name", value = ContainerClusterInstance.NETWORK_LISTENER),
                @ClusterConfigProperty(key = "sasl.mechanism.inter.broker.protocol", value = "GSSAPI")
            }),
        @ClusterSystemTest(types = {Type.CO_KRAFT}, brokers = 3, controllers = 3, brokerSecurityProtocol = SecurityProtocol.SASL_SSL,
            serverProperties = {
                @ClusterConfigProperty(key = "sasl.enabled.mechanisms", value = "GSSAPI"),
                @ClusterConfigProperty(key = "inter.broker.listener.name", value = ContainerClusterInstance.NETWORK_LISTENER),
                @ClusterConfigProperty(key = "sasl.mechanism.inter.broker.protocol", value = "GSSAPI")
            })
    }, parameters = @ClusterParameter(name = "failureMode", values = {"clean_shutdown", "hard_shutdown", "clean_bounce", "hard_bounce"}))
    @Timeout(900)
    void testReplication(ClusterInstance cluster, @Param("failureMode") FailureMode failureMode) throws Exception {
        cluster.createTopic(TOPIC, PARTITIONS, REPLICATION_FACTOR, TOPIC_CONFIG);
        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of(), false,
            c -> BrokerFailureUtils.failLeader(c, TOPIC, failureMode));
    }

    // failure_mode x enable_idempotence=True, PLAINTEXT, isolated_kraft.
    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1,
        parameters = @ClusterParameter(name = "failureMode", values = {"clean_shutdown", "hard_shutdown", "clean_bounce", "hard_bounce"}))
    @Timeout(900)
    void testReplicationIdempotent(ClusterInstance cluster, @Param("failureMode") FailureMode failureMode) throws Exception {
        cluster.createTopic(TOPIC, PARTITIONS, REPLICATION_FACTOR, TOPIC_CONFIG);
        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, VerifiableClientUtils.IDEMPOTENT_PRODUCER_CONFIG, true,
            c -> BrokerFailureUtils.failLeader(c, TOPIC, failureMode));
    }

    // failure_mode x compression_type=gzip, PLAINTEXT, isolated_kraft.
    @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1,
        parameters = @ClusterParameter(name = "failureMode", values = {"clean_shutdown", "hard_shutdown", "clean_bounce", "hard_bounce"}))
    @Timeout(900)
    void testReplicationGzip(ClusterInstance cluster, @Param("failureMode") FailureMode failureMode) throws Exception {
        cluster.createTopic(TOPIC, PARTITIONS, REPLICATION_FACTOR, TOPIC_CONFIG);
        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of("compression.type", "gzip"), false,
            c -> BrokerFailureUtils.failLeader(c, TOPIC, failureMode));
    }

    // failure_mode=hard_bounce, SASL_SSL, client_sasl_mechanism=PLAIN, interbroker_sasl_mechanism=[PLAIN, GSSAPI],
    // isolated_kraft. With PLAIN first in sasl.enabled.mechanisms the clients use PLAIN.
    @ClusterSystemTests({
        @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1, brokerSecurityProtocol = SecurityProtocol.SASL_SSL,
            serverProperties = {
                @ClusterConfigProperty(key = "sasl.enabled.mechanisms", value = "PLAIN"),
                @ClusterConfigProperty(key = "inter.broker.listener.name", value = ContainerClusterInstance.NETWORK_LISTENER),
                @ClusterConfigProperty(key = "sasl.mechanism.inter.broker.protocol", value = "PLAIN")
            }),
        @ClusterSystemTest(types = {Type.KRAFT}, brokers = 3, controllers = 1, brokerSecurityProtocol = SecurityProtocol.SASL_SSL,
            serverProperties = {
                @ClusterConfigProperty(key = "sasl.enabled.mechanisms", value = "PLAIN,GSSAPI"),
                @ClusterConfigProperty(key = "inter.broker.listener.name", value = ContainerClusterInstance.NETWORK_LISTENER),
                @ClusterConfigProperty(key = "sasl.mechanism.inter.broker.protocol", value = "GSSAPI")
            })
    })
    @Timeout(900)
    void testHardBounceSaslPlain(ClusterInstance cluster) throws Exception {
        FipsUtils.assumeHostNotFips("a JDK in FIPS mode has no SASL/PLAIN client (no SunSASL provider)");
        cluster.createTopic(TOPIC, PARTITIONS, REPLICATION_FACTOR, TOPIC_CONFIG);
        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of(), false,
            c -> BrokerFailureUtils.failLeader(c, TOPIC, FailureMode.HARD_BOUNCE));
    }
}
