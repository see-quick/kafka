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
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.common.test.container.ContainerSslManager;
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.systemtests.KafkaVersions;
import org.apache.kafka.systemtests.utils.security.AuthorizationUtils;
import org.apache.kafka.systemtests.utils.security.AuthorizationUtils.ToolResult;
import org.apache.kafka.systemtests.utils.security.DelegationTokenUtils;
import org.apache.kafka.systemtests.utils.security.DelegationTokenUtils.Token;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Port of ducktape's {@code AuthorizerTest} (tests/kafkatest/tests/core/authorizer_test.py) and
 * {@code DelegationTokenTest} (tests/kafkatest/tests/core/delegation_token_test.py).
 *
 * <p>The authorizer test's brokers talk to each other over SSL with client certificates, so
 * their principal is their certificate's DN ({@link ContainerSslManager#BROKER_PRINCIPAL}), and
 * the clients are {@code User:client} over SASL/GSSAPI. One deviation: ducktape's controller
 * listener is SSL too, here it is PLAINTEXT, so the brokers reach the controller as
 * {@code User:ANONYMOUS}, which is therefore a super user as well. The client's
 * authorization, what the test is about, is unaffected.
 */
class AuthorizationST {
    private static final String CLIENT_PRINCIPAL = "User:client";
    private static final Duration CLIENT_TIMEOUT = Duration.ofSeconds(60);
    /** Well past the broker's default max lifetime (7 days), so the renewal keeps the token alive for the whole test. */
    private static final long RENEW_PERIOD_MS = Duration.ofDays(30).toMillis();

    /**
     * Altering client quotas works without an authorizer, fails with {@code ClusterAuthorizationException}
     * once brokers and controller run the StandardAuthorizer, works again once the client has
     * ClusterAction and AlterConfigs on the cluster, and the ACLs can be removed with the broker's credentials.
     */
    @ClusterSystemTest(types = Type.KRAFT, brokers = 1, controllers = 1, brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT, autoStart = AutoStart.NO,
        serverProperties = @ClusterConfigProperty(key = "sasl.enabled.mechanisms", value = "GSSAPI"))
    @Timeout(600)
    void testAuthorizer(ClusterInstance cluster) throws Exception {
        ContainerClusterInstance containers = (ContainerClusterInstance) cluster;
        containers.setInternalListener(SecurityProtocol.SSL, null, true);
        containers.setInterBrokerListener(ContainerClusterInstance.INTERNAL_LISTENER, null);
        cluster.start();
        cluster.createTopic("test_topic", 1, (short) 1);
        String[] alterClientQuota = {"--entity-name", "foo", "--entity-type", "clients", "--alter", "--add-config", "consumer_byte_rate=10000"};

        ToolResult before = AuthorizationUtils.kafkaConfigsAsClient(cluster, alterClientQuota);
        assertTrue(before.succeeded(), "Altering client quotas without an authorizer:\n" + before.output());

        AuthorizationUtils.enableAuthorizer(cluster, AuthorizationUtils.STANDARD_AUTHORIZER,
            ContainerSslManager.BROKER_PRINCIPAL + ";User:ANONYMOUS");

        ToolResult denied = AuthorizationUtils.kafkaConfigsAsClient(cluster, alterClientQuota);
        assertFalse(denied.succeeded(), "Altering client quotas with the authorizer and no ACL succeeded");
        assertTrue(denied.output().contains("ClusterAuthorizationException: Cluster authorization failed"),
            "Expected an authorization failure, got:\n" + denied.output());

        AuthorizationUtils.addClusterAcls(cluster, CLIENT_PRINCIPAL, "ClusterAction", "AlterConfigs");
        ToolResult allowed = AuthorizationUtils.kafkaConfigsAsClient(cluster, alterClientQuota);
        assertTrue(allowed.succeeded(), "Altering client quotas with the ACLs:\n" + allowed.output());

        AuthorizationUtils.removeClusterAcls(cluster, CLIENT_PRINCIPAL, "ClusterAction", "AlterConfigs");
    }

    /**
     * A delegation token created and renewed by a GSSAPI client lets a producer and a consumer
     * authenticate with SCRAM, and no longer does once expired.
     */
    @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 1, controllers = 1, brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT,
        serverProperties = {
            @ClusterConfigProperty(key = "sasl.enabled.mechanisms", value = "GSSAPI,SCRAM-SHA-256"),
            @ClusterConfigProperty(key = "delegation.token.max.lifetime.ms", value = "604800000"),
            @ClusterConfigProperty(key = "delegation.token.expiry.time.ms", value = "86400000"),
            // The controller keys HmacSHA512 with this secret. ducktape's "test12345" (72 bits) is
            // refused by a FIPS provider, which needs HMAC keys of at least 112 bits.
            @ClusterConfigProperty(key = "delegation.token.secret.key", value = "delegation-token-secret-key-1234")
        })
    @Timeout(600)
    void testDelegationTokenLifecycle(ClusterInstance cluster) throws Exception {
        String topic = "topic";
        String image = KafkaVersions.targetImage();
        cluster.createTopic(topic, 1, (short) 1);

        Token token = DelegationTokenUtils.create(cluster, -1);
        // --renew-time-period is the new lifetime from now, not an extension. Ducktape passes
        // the expiry timestamp + 1000 ms, which the controller caps at the token's max lifetime.
        DelegationTokenUtils.renew(cluster, token.hmac(), RENEW_PERIOD_MS);

        try (KafkaClientToolContainer producer = KafkaClientToolContainer.verifiableProducer(cluster, image, "token-producer", topic)
                .withArgs("--max-messages", "1", "--throughput", "1")) {
            DelegationTokenUtils.tokenClientConfig(token).forEach(producer::withClientConfig);
            producer.start();
            producer.waitForExit(CLIENT_TIMEOUT);
            assertEquals(1, producer.ackedValues().size(), "Acked messages with the token:\n" + producer.output());
        }
        try (KafkaClientToolContainer consumer = KafkaClientToolContainer.consoleConsumer(cluster, image, "token-consumer", topic, Duration.ofSeconds(5))
                .withArgs("--max-messages", "1")) {
            DelegationTokenUtils.tokenClientConfig(token).forEach(consumer::withClientConfig);
            consumer.start();
            consumer.waitForExit(CLIENT_TIMEOUT);
            // The console consumer shares stdout with tool notices; the records are the verifiable producer's numbers.
            long consumed = consumer.stdoutLines().stream().filter(line -> line.matches("\\d+")).count();
            assertEquals(1, consumed, "Consumed messages with the token:\n" + consumer.output());
        }

        DelegationTokenUtils.expire(cluster, token.hmac());
        try (KafkaClientToolContainer producer = KafkaClientToolContainer.verifiableProducer(cluster, image, "token-producer-expired", topic)
                .withArgs("--max-messages", "1", "--throughput", "1")) {
            DelegationTokenUtils.tokenClientConfig(token).forEach(producer::withClientConfig);
            producer.start();
            producer.waitForExit(CLIENT_TIMEOUT);
            assertEquals(0, producer.ackedValues().size(), "Acked messages with the expired token:\n" + producer.output());
        }
    }
}
