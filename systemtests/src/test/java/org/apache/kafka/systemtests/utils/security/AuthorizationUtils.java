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
package org.apache.kafka.systemtests.utils.security;

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.systemtests.KafkaVersions;
import org.apache.kafka.systemtests.utils.BrokerFailureUtils;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * ducktape's {@code ACLs} service and the pieces of {@code AuthorizerTest} that act on the
 * cluster: ACL commands run with the broker's credentials (its keystore, on the inter-broker
 * listener requiring a client certificate), client commands with the client's, and the
 * authorizer is switched on by restarting the controllers and then the brokers with its
 * properties, as {@code restart_cluster} with {@code server_prop_overrides} does.
 */
public final class AuthorizationUtils {
    public static final String STANDARD_AUTHORIZER = "org.apache.kafka.metadata.authorizer.StandardAuthorizer";
    private static final Duration TOOL_TIMEOUT = Duration.ofSeconds(90);

    private AuthorizationUtils() {
    }

    /** The result of a one-shot CLI tool: its exit code, everything it printed, and its stdout lines alone. */
    public record ToolResult(long exitCode, String output, List<String> stdout) {
        public boolean succeeded() {
            return exitCode == 0;
        }
    }

    /**
     * Restarts the controllers, then the brokers, with {@code authorizerClass} and
     * {@code superUsers}: what ducktape's AuthorizerTest does to its isolated controller quorum
     * and then to Kafka. The brokers' own principal must be among the super users for them to
     * work with an authorizer.
     */
    public static void enableAuthorizer(ClusterInstance cluster, String authorizerClass, String superUsers) throws Exception {
        ContainerClusterInstance containers = (ContainerClusterInstance) cluster;
        containers.overrideServerProperties(Map.of("authorizer.class.name", authorizerClass, "super.users", superUsers));
        for (int controller : new TreeSet<>(containers.controllerIds())) {
            if (!containers.brokerIds().contains(controller)) {
                containers.restartNode(controller);
            }
        }
        BrokerFailureUtils.rollingRestartWithCurrentConfig(cluster);
    }

    /** ducktape's add_cluster_acl: one {@code --add --cluster} ACL per operation for {@code principal}, with the broker's credentials. */
    public static void addClusterAcls(ClusterInstance cluster, String principal, String... operations) throws Exception {
        for (String operation : operations) {
            requireSuccess(kafkaAcls(cluster, "--add", "--cluster", "--operation", operation, "--allow-principal", principal));
        }
    }

    /** ducktape's remove_cluster_acl, with the broker's credentials. */
    public static void removeClusterAcls(ClusterInstance cluster, String principal, String... operations) throws Exception {
        for (String operation : operations) {
            requireSuccess(kafkaAcls(cluster, "--remove", "--force", "--cluster", "--operation", operation, "--allow-principal", principal));
        }
    }

    /** {@code kafka-acls.sh} on the INTERNAL listener as the broker (its keystore, mutual TLS). */
    public static ToolResult kafkaAcls(ClusterInstance cluster, String... args) throws Exception {
        try (KafkaClientToolContainer tool = KafkaClientToolContainer.commandLine(cluster, KafkaVersions.targetImage(), "kafka-acls",
                "kafka-acls.sh", "--command-config", args)
                .onListener(ContainerClusterInstance.INTERNAL_LISTENER, null)) {
            return run(tool);
        }
    }

    /** {@code kafka-configs.sh} with the client's credentials (the default client listener), the way a user runs it. */
    public static ToolResult kafkaConfigsAsClient(ClusterInstance cluster, String... args) throws Exception {
        try (KafkaClientToolContainer tool = KafkaClientToolContainer.commandLine(cluster, KafkaVersions.targetImage(), "kafka-configs",
                "kafka-configs.sh", "--command-config", args)) {
            return run(tool);
        }
    }

    static ToolResult run(KafkaClientToolContainer tool) throws InterruptedException {
        tool.start();
        long exitCode = tool.waitForExit(TOOL_TIMEOUT);
        return new ToolResult(exitCode, tool.output(), tool.stdoutLines());
    }

    private static void requireSuccess(ToolResult result) {
        if (!result.succeeded()) {
            throw new IllegalStateException("Command failed with exit code " + result.exitCode() + ":\n" + result.output());
        }
    }
}
