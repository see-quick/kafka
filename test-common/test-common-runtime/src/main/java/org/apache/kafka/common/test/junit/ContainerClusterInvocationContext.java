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

package org.apache.kafka.common.test.junit;

import org.apache.kafka.common.test.api.ClusterConfig;
import org.apache.kafka.common.test.container.ContainerClusterInstance;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.AfterTestExecutionCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestExecutionExceptionHandler;
import org.junit.jupiter.api.extension.TestTemplateInvocationContext;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * JUnit 5 {@link TestTemplateInvocationContext} for container-based Kafka clusters.
 * Manages the lifecycle of a {@link ContainerClusterInstance} for each test invocation.
 *
 * <p>This context mirrors the structure of {@link RaftClusterInvocationContext} but uses
 * Docker containers instead of in-process servers. The cluster is started before each test
 * and stopped after test execution.
 */
public class ContainerClusterInvocationContext implements TestTemplateInvocationContext {

    private final String baseDisplayName;
    private final ClusterConfig clusterConfig;
    private final boolean isCombined;
    private final AtomicInteger attemptCounter = new AtomicInteger(0);

    public ContainerClusterInvocationContext(String baseDisplayName, ClusterConfig clusterConfig, boolean isCombined) {
        this.baseDisplayName = baseDisplayName;
        this.clusterConfig = clusterConfig;
        this.isCombined = isCombined;
    }

    @Override
    public String getDisplayName(int invocationIndex) {
        // The MetadataVersion tag is this checkout's default, not what the image formats with, so
        // it would mislabel every container run; the version the cluster finalized is logged once
        // it is up instead.
        String tags = clusterConfig.displayTags().stream()
            .filter(tag -> !tag.startsWith("MetadataVersion="))
            .collect(Collectors.joining(","));
        return String.format("%s [%d] Type=Container-%s, %s", baseDisplayName, invocationIndex,
            isCombined ? "Combined" : "Isolated", tags);
    }

    @Override
    public List<Extension> getAdditionalExtensions() {
        ContainerClusterInstance clusterInstance = new ContainerClusterInstance(clusterConfig, isCombined);
        return List.of(
            (BeforeEachCallback) context -> {
                attemptCounter.incrementAndGet();
                // The listener and image tags repeat on every invocation; the name up to them identifies it.
                clusterInstance.setTestName(context.getRequiredTestClass().getSimpleName() + "."
                    + context.getDisplayName().replaceFirst(",?\\s*BrokerSecurityProtocol=.*", ""));
                if (clusterConfig.isAutoStart()) {
                    try {
                        clusterInstance.start();
                        clusterInstance.waitForReadyBrokers();
                        clusterInstance.logFinalizedMetadataVersion();
                    } catch (Exception e) {
                        clusterInstance.setLogDir(buildLogDir(context));
                        throw e;
                    }
                }
            },
            (TestExecutionExceptionHandler) (context, throwable) -> {
                clusterInstance.setLogDir(buildLogDir(context));
                throw throwable;
            },
            (AfterTestExecutionCallback) context -> {
                if (context.getExecutionException().isPresent() || KEEP_LOGS) {
                    clusterInstance.setLogDir(buildLogDir(context));
                }
            },
            (AfterEachCallback) context -> clusterInstance.stop(),
            new ClusterInstanceParameterResolver(clusterInstance),
            new ClusterParameterResolver(clusterConfig.parameters())
        );
    }

    /**
     * Writes the container logs of passing tests too, not only of failed ones, e.g. to compare a
     * flaky test's passing and failing runs.
     */
    public static final String KEEP_LOGS_PROPERTY = "kafka.systemtests.keep.logs";
    private static final boolean KEEP_LOGS = Boolean.getBoolean(KEEP_LOGS_PROPERTY);

    private static final String SESSION_TIMESTAMP =
        LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd_HH-mm-ss_SSS"));

    /**
     * Most filesystems cap a single path component at 255 bytes, and a templated display name
     * carrying every cluster tag blows past that, so {@code createDirectories} fails and no logs
     * are written at all. Keep a readable prefix and append a hash of the full name so distinct
     * invocations still get distinct directories.
     */
    private static final int MAX_PATH_COMPONENT_LENGTH = 120;

    private Path buildLogDir(ExtensionContext context) {
        String className = context.getRequiredTestClass().getSimpleName();
        String methodName = context.getRequiredTestMethod().getName();
        String displayName = context.getDisplayName()
            .replaceAll("[^a-zA-Z0-9._-]", "_");
        if (displayName.length() > MAX_PATH_COMPONENT_LENGTH) {
            String suffix = "_" + Integer.toHexString(displayName.hashCode());
            displayName = displayName.substring(0, MAX_PATH_COMPONENT_LENGTH - suffix.length()) + suffix;
        }
        return Path.of("build", "test-logs", SESSION_TIMESTAMP, className, methodName,
            displayName, "attempt-" + attemptCounter.get());
    }
}
