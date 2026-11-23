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
package org.apache.kafka.systemtests.security;

import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.AutoStart;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Param;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.systemtests.utils.BrokerFailureUtils;
import org.apache.kafka.systemtests.utils.EndToEndUtils;
import org.apache.kafka.systemtests.utils.security.FipsUtils;

import org.junit.jupiter.api.Timeout;

import java.util.Map;

/**
 * Port of ducktape's {@code SecurityRollingUpgradeTest}
 * (tests/kafkatest/tests/core/security_rolling_upgrade_test.py): a cluster of three brokers and
 * one controller changes its listeners through rolling restarts while a producer and a consumer
 * run against it, and delivery is validated throughout.
 *
 * <p>ducktape's single client port is the pair of client listeners here: NETWORK for the
 * clients in containers (the ones validated) and EXTERNAL for the test JVM; its separate
 * inter-broker listener is INTERNAL; a new secured client port is an extra listener on the
 * container network. A broker restarted with changed listeners is a new container over the
 * same data and addresses, see {@link ContainerClusterInstance#restartBroker(int)}. Where
 * ducktape sleeps 10s after each broker restart, the cluster is waited for to be fully replicated.
 * ducktape's client SASL mechanism is GSSAPI unless the test says otherwise, as here. The two
 * methods that bring in SASL/PLAIN skip on a FIPS host, where the JDK has no PLAIN client.
 */
class SecurityRollingUpgradeST {
    private static final String TOPIC = "test_topic";
    private static final String SECURED_LISTENER = "SECURED";
    private static final String GSSAPI = "GSSAPI";
    private static final String PLAIN = "PLAIN";

    /**
     * Start with a PLAINTEXT cluster, open a secured port through a rolling restart while
     * producing and consuming over PLAINTEXT, then produce and consume over the secured port.
     */
    @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
        parameters = @ClusterParameter(name = "clientProtocol", values = {"SSL", "SASL_PLAINTEXT", "SASL_SSL"}))
    @Timeout(900)
    void testRollingUpgradePhaseOne(ClusterInstance cluster, @Param("clientProtocol") SecurityProtocol clientProtocol) throws Exception {
        ContainerClusterInstance containers = (ContainerClusterInstance) cluster;
        cluster.createTopic(TOPIC, 3, (short) 3, Map.of("min.insync.replicas", "2"));
        boolean sasl = clientProtocol == SecurityProtocol.SASL_PLAINTEXT || clientProtocol == SecurityProtocol.SASL_SSL;
        String mechanism = sasl ? GSSAPI : null;

        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of(), false, c -> {
            if (sasl) {
                containers.openListener(SECURED_LISTENER, clientProtocol, mechanism);
            } else {
                containers.openListener(SECURED_LISTENER, clientProtocol);
            }
            BrokerFailureUtils.rollingRestartWithCurrentConfig(cluster);
        });
        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of(), false, SECURED_LISTENER, mechanism, c -> { });
    }

    /**
     * Start with a SASL/GSSAPI cluster (GSSAPI between brokers too, on the client listener), add
     * PLAIN through a rolling restart while producing and consuming over GSSAPI, then produce and
     * consume with PLAIN.
     */
    @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1, brokerSecurityProtocol = SecurityProtocol.SASL_SSL,
        serverProperties = {
            @ClusterConfigProperty(key = "sasl.enabled.mechanisms", value = GSSAPI),
            @ClusterConfigProperty(key = "inter.broker.listener.name", value = ContainerClusterInstance.NETWORK_LISTENER),
            @ClusterConfigProperty(key = "sasl.mechanism.inter.broker.protocol", value = GSSAPI)
        },
        parameters = @ClusterParameter(name = "newClientSaslMechanism", values = PLAIN))
    @Timeout(900)
    void testRollingUpgradeSaslMechanismPhaseOne(ClusterInstance cluster, @Param("newClientSaslMechanism") String newMechanism) throws Exception {
        FipsUtils.assumeHostNotFips("a JDK in FIPS mode has no SASL/PLAIN client");
        ContainerClusterInstance containers = (ContainerClusterInstance) cluster;
        cluster.createTopic(TOPIC, 3, (short) 3, Map.of("min.insync.replicas", "2"));

        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of(), false, c -> {
            containers.setClientSaslMechanisms(GSSAPI, newMechanism);
            BrokerFailureUtils.rollingRestartWithCurrentConfig(cluster);
        });
        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of(), false, ContainerClusterInstance.NETWORK_LISTENER, newMechanism, c -> { });
    }

    /**
     * Start with a single PLAINTEXT listener that the brokers also use among themselves; while
     * producing and consuming on it, open a separate SASL_SSL/PLAIN inter-broker listener in one
     * rolling restart and move inter-broker traffic onto it in another.
     */
    @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1,
        serverProperties = @ClusterConfigProperty(key = "inter.broker.listener.name", value = ContainerClusterInstance.NETWORK_LISTENER))
    @Timeout(900)
    void testEnableSeparateInterbrokerListener(ClusterInstance cluster) throws Exception {
        FipsUtils.assumeHostNotFips("a JDK in FIPS mode has no SASL/PLAIN client, inter-broker included");
        ContainerClusterInstance containers = (ContainerClusterInstance) cluster;
        cluster.createTopic(TOPIC, 3, (short) 3, Map.of("min.insync.replicas", "2"));

        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of(), false, c -> {
            containers.setInternalListener(SecurityProtocol.SASL_SSL, PLAIN);
            BrokerFailureUtils.rollingRestartWithCurrentConfig(cluster);
            containers.setInterBrokerListener(ContainerClusterInstance.INTERNAL_LISTENER, PLAIN);
            BrokerFailureUtils.rollingRestartWithCurrentConfig(cluster);
        });
    }

    /**
     * Start with SSL clients and a separate SASL_SSL/GSSAPI inter-broker listener; while
     * producing and consuming over SSL, move inter-broker traffic to the SSL listener in one
     * rolling restart and close the dedicated listener in another.
     */
    @ClusterSystemTest(types = Type.KRAFT, brokers = 3, controllers = 1, brokerSecurityProtocol = SecurityProtocol.SSL, autoStart = AutoStart.NO)
    @Timeout(900)
    void testDisableSeparateInterbrokerListener(ClusterInstance cluster) throws Exception {
        ContainerClusterInstance containers = (ContainerClusterInstance) cluster;
        // The dedicated inter-broker listener is part of the starting point, not the annotation's vocabulary.
        containers.setInternalListener(SecurityProtocol.SASL_SSL, GSSAPI);
        containers.setInterBrokerListener(ContainerClusterInstance.INTERNAL_LISTENER, GSSAPI);
        cluster.start();
        cluster.createTopic(TOPIC, 3, (short) 3, Map.of("min.insync.replicas", "2"));

        EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of(), false, c -> {
            containers.setInterBrokerListener(ContainerClusterInstance.NETWORK_LISTENER, null);
            BrokerFailureUtils.rollingRestartWithCurrentConfig(cluster);
            containers.closeInternalListener();
            BrokerFailureUtils.rollingRestartWithCurrentConfig(cluster);
        });
    }
}
