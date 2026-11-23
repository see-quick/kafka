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

package org.apache.kafka.common.test.api;

import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.server.common.Feature;
import org.apache.kafka.server.common.MetadataVersion;

import java.io.File;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.kafka.common.test.api.TestKitDefaults.DEFAULT_BROKER_LISTENER_NAME;
import static org.apache.kafka.common.test.api.TestKitDefaults.DEFAULT_BROKER_SECURITY_PROTOCOL;
import static org.apache.kafka.common.test.api.TestKitDefaults.DEFAULT_CONTROLLER_LISTENER_NAME;
import static org.apache.kafka.common.test.api.TestKitDefaults.DEFAULT_CONTROLLER_SECURITY_PROTOCOL;

/**
 * Represents an immutable requested configuration of a Kafka cluster for integration testing.
 */
public class ClusterConfig {

    private final Set<Type> types;
    private final Set<ExecutionMode> executionModes;
    private final int brokers;
    private final int controllers;
    private final int disksPerBroker;
    private final boolean autoStart;
    private final SecurityProtocol brokerSecurityProtocol;
    private final ListenerName brokerListenerName;
    private final SecurityProtocol controllerSecurityProtocol;
    private final ListenerName controllerListenerName;
    private final File trustStoreFile;
    private final MetadataVersion metadataVersion;
    private final String saslMechanism;

    private final Map<String, String> serverProperties;
    private final List<String> tags;
    private final Map<Integer, Map<String, String>> perServerProperties;
    private final Map<Feature, Short> features;
    private final boolean standalone;
    private final boolean initialControllers;
    private final boolean networkFaults;
    private final boolean tieredStorage;
    private final Map<String, String> parameters;
    private final String containerImage;
    private final Map<String, String> extraEnv;
    private final Map<String, byte[]> filesToMount;
    private final Map<String, Object> clientSslConfig;
    private final Map<String, Object> clientSaslConfig;

    @SuppressWarnings("checkstyle:ParameterNumber")
    private ClusterConfig(Set<Type> types, Set<ExecutionMode> executionModes, int brokers, int controllers,
                  int disksPerBroker, boolean autoStart,
                  SecurityProtocol brokerSecurityProtocol, ListenerName brokerListenerName,
                  SecurityProtocol controllerSecurityProtocol, ListenerName controllerListenerName, File trustStoreFile,
                  MetadataVersion metadataVersion, String saslMechanism, Map<String, String> serverProperties,
                  Map<Integer, Map<String, String>> perServerProperties, List<String> tags, Map<Feature, Short> features,
                  boolean standalone, boolean initialControllers, String containerImage, Map<String, String> extraEnv, Map<String, byte[]> filesToMount,
                  Map<String, Object> clientSslConfig, Map<String, Object> clientSaslConfig, boolean networkFaults,
                  boolean tieredStorage, Map<String, String> parameters) {
        // do fail fast. the following values are invalid for kraft modes.
        if (brokers < 0) throw new IllegalArgumentException("Number of brokers must be greater or equal to zero.");
        if (controllers < 0) throw new IllegalArgumentException("Number of controller must be greater or equal to zero.");
        if (disksPerBroker <= 0) throw new IllegalArgumentException("Number of disks must be greater than zero.");
        if (standalone && initialControllers) throw new IllegalArgumentException("standalone and initialControllers are mutually exclusive.");

        this.types = Objects.requireNonNull(types);
        this.executionModes = Objects.requireNonNull(executionModes);
        this.brokers = brokers;
        this.controllers = controllers;
        this.disksPerBroker = disksPerBroker;
        this.autoStart = autoStart;
        this.brokerSecurityProtocol = Objects.requireNonNull(brokerSecurityProtocol);
        this.brokerListenerName = Objects.requireNonNull(brokerListenerName);
        this.controllerSecurityProtocol = Objects.requireNonNull(controllerSecurityProtocol);
        this.controllerListenerName = Objects.requireNonNull(controllerListenerName);
        this.trustStoreFile = trustStoreFile;
        this.metadataVersion = Objects.requireNonNull(metadataVersion);
        this.saslMechanism = saslMechanism;
        this.serverProperties = Objects.requireNonNull(serverProperties);
        this.perServerProperties = Objects.requireNonNull(perServerProperties);
        this.tags = Objects.requireNonNull(tags);
        this.features = Objects.requireNonNull(features);
        this.standalone = standalone;
        this.initialControllers = initialControllers;
        this.networkFaults = networkFaults;
        this.tieredStorage = tieredStorage;
        this.parameters = Collections.unmodifiableMap(new LinkedHashMap<>(parameters));
        this.containerImage = containerImage;
        this.extraEnv = Objects.requireNonNull(extraEnv);
        this.filesToMount = Objects.requireNonNull(filesToMount);
        this.clientSslConfig = Objects.requireNonNull(clientSslConfig);
        this.clientSaslConfig = Objects.requireNonNull(clientSaslConfig);
    }

    public Set<Type> clusterTypes() {
        return types;
    }

    public Set<ExecutionMode> executionModes() {
        return executionModes;
    }

    public int numBrokers() {
        return brokers;
    }

    public int numControllers() {
        return controllers;
    }

    public int numDisksPerBroker() {
        return disksPerBroker;
    }

    public boolean isAutoStart() {
        return autoStart;
    }

    public Map<String, String> serverProperties() {
        return serverProperties;
    }

    public SecurityProtocol brokerSecurityProtocol() {
        return brokerSecurityProtocol;
    }

    public ListenerName controllerListenerName() {
        return controllerListenerName;
    }

    public SecurityProtocol controllerSecurityProtocol() {
        return controllerSecurityProtocol;
    }

    public ListenerName brokerListenerName() {
        return brokerListenerName;
    }

    public Optional<File> trustStoreFile() {
        return Optional.ofNullable(trustStoreFile);
    }

    public MetadataVersion metadataVersion() {
        return metadataVersion;
    }

    public String saslMechanism() {
        return saslMechanism;
    }

    public boolean standalone() {
        return standalone;
    }

    /** A dynamic quorum formatted with every controller as an initial voter. Container clusters only. */
    public boolean initialControllers() {
        return initialControllers;
    }

    /** Whether the brokers run tiered storage with {@code LocalTieredStorage}. Container clusters only. */
    public boolean tieredStorage() {
        return tieredStorage;
    }

    /** Whether the container runtime routes the nodes' listeners through Toxiproxy for fault injection. */
    public boolean networkFaults() {
        return networkFaults;
    }

    /** The {@link ClusterParameter} values of this invocation, by name. */
    public Map<String, String> parameters() {
        return parameters;
    }

    public Map<Integer, Map<String, String>> perServerOverrideProperties() {
        return perServerProperties;
    }

    public List<String> tags() {
        return tags;
    }

    public Map<Feature, Short> features() {
        return features;
    }

    /**
     * Returns the Docker image to use for container-based tests, or empty if the default should be used.
     * Format: "apache/kafka:4.2.0" or just a version like "4.2.0" (resolved by KafkaContainerCluster).
     */
    public Optional<String> containerImage() {
        return Optional.ofNullable(containerImage);
    }

    /**
     * Extra environment variables applied to every container node, on top of the cluster's own
     * computed configuration and any TLS environment the runtime generates. Only populatable
     * programmatically (e.g. from a {@code @ClusterTemplate} generator method); values known at
     * annotation time belong in {@link #serverProperties()}, which the container runtime maps to
     * environment variables itself.
     */
    public Map<String, String> extraEnv() {
        return extraEnv;
    }

    /**
     * Files to copy into every container node before it starts, keyed by absolute container path.
     * See {@link #extraEnv()} for why this is programmatic rather than annotation-driven.
     */
    public Map<String, byte[]> filesToMount() {
        return filesToMount;
    }

    /**
     * Client-side SSL configuration (e.g. {@code ssl.truststore.location}) to merge into a
     * container-based cluster's {@code ClusterInstance.setClientSslConfig}. Leave empty for a
     * TLS listener and the container runtime generates the broker's stores and the matching
     * client trust itself; populate it, alongside {@link #filesToMount()}, only to bring bespoke
     * certificates, in which case the runtime generates nothing.
     */
    public Map<String, Object> clientSslConfig() {
        return clientSslConfig;
    }

    /**
     * Client-side SASL configuration. Leave empty and the container runtime authenticates the
     * client as the admin user it created for the broker's mechanism; populate it to log in as
     * someone else.
     */
    public Map<String, Object> clientSaslConfig() {
        return clientSaslConfig;
    }

    public Set<String> displayTags() {
        Set<String> displayTags = new LinkedHashSet<>(tags);
        parameters.forEach((name, value) -> displayTags.add(name + "=" + value));
        displayTags.add("MetadataVersion=" + metadataVersion);
        displayTags.add("BrokerSecurityProtocol=" + brokerSecurityProtocol.name());
        displayTags.add("BrokerListenerName=" + brokerListenerName);
        displayTags.add("ControllerSecurityProtocol=" + controllerSecurityProtocol.name());
        displayTags.add("ControllerListenerName=" + controllerListenerName);
        if (saslMechanism != null) {
            displayTags.add("SaslMechanism=" + saslMechanism);
        }
        if (containerImage != null) {
            displayTags.add("ContainerImage=" + containerImage);
        }
        if (networkFaults) {
            displayTags.add("NetworkFaults");
        }
        return displayTags;
    }

    public static Builder defaultBuilder() {
        return new Builder()
                .setTypes(Stream.of(Type.KRAFT, Type.CO_KRAFT).collect(Collectors.toSet()))
                .setExecutionModes(Set.of(ExecutionMode.IN_MEMORY))
                .setBrokers(1)
                .setControllers(1)
                .setDisksPerBroker(1)
                .setAutoStart(true)
                .setBrokerSecurityProtocol(DEFAULT_BROKER_SECURITY_PROTOCOL)
                .setBrokerListenerName(ListenerName.normalised(DEFAULT_BROKER_LISTENER_NAME))
                .setControllerSecurityProtocol(DEFAULT_CONTROLLER_SECURITY_PROTOCOL)
                .setControllerListenerName(ListenerName.normalised(DEFAULT_CONTROLLER_LISTENER_NAME))
                .setMetadataVersion(MetadataVersion.latestTesting());
    }

    public static Builder builder() {
        return new Builder();
    }

    public static Builder builder(ClusterConfig clusterConfig) {
        return new Builder()
                .setTypes(clusterConfig.types)
                .setExecutionModes(clusterConfig.executionModes)
                .setBrokers(clusterConfig.brokers)
                .setControllers(clusterConfig.controllers)
                .setDisksPerBroker(clusterConfig.disksPerBroker)
                .setAutoStart(clusterConfig.autoStart)
                .setBrokerSecurityProtocol(clusterConfig.brokerSecurityProtocol)
                .setBrokerListenerName(clusterConfig.brokerListenerName)
                .setControllerSecurityProtocol(clusterConfig.controllerSecurityProtocol)
                .setControllerListenerName(clusterConfig.controllerListenerName)
                .setTrustStoreFile(clusterConfig.trustStoreFile)
                .setMetadataVersion(clusterConfig.metadataVersion)
                .setSaslMechanism(clusterConfig.saslMechanism)
                .setServerProperties(clusterConfig.serverProperties)
                .setPerServerProperties(clusterConfig.perServerProperties)
                .setTags(clusterConfig.tags)
                .setFeatures(clusterConfig.features)
                .setStandalone(clusterConfig.standalone)
                .setInitialControllers(clusterConfig.initialControllers)
                .setNetworkFaults(clusterConfig.networkFaults)
                .setTieredStorage(clusterConfig.tieredStorage)
                .setParameters(clusterConfig.parameters)
                .setContainerImage(clusterConfig.containerImage)
                .setExtraEnv(clusterConfig.extraEnv)
                .setFilesToMount(clusterConfig.filesToMount)
                .setClientSslConfig(clusterConfig.clientSslConfig)
                .setClientSaslConfig(clusterConfig.clientSaslConfig);
    }

    public static class Builder {
        private Set<Type> types;
        private Set<ExecutionMode> executionModes = Set.of(ExecutionMode.IN_MEMORY);
        private int brokers;
        private int controllers;
        private int disksPerBroker;
        private boolean autoStart;
        private SecurityProtocol brokerSecurityProtocol;
        private ListenerName brokerListenerName;
        private SecurityProtocol controllerSecurityProtocol;
        private ListenerName controllerListenerName;
        private File trustStoreFile;
        private MetadataVersion metadataVersion;
        private String saslMechanism;
        private Map<String, String> serverProperties = Map.of();
        private Map<Integer, Map<String, String>> perServerProperties = Map.of();
        private List<String> tags = List.of();
        private Map<Feature, Short> features = Map.of();
        private boolean standalone = false;
        private boolean initialControllers = false;
        private boolean networkFaults = false;
        private boolean tieredStorage = false;
        private Map<String, String> parameters = Map.of();
        private String containerImage;
        private Map<String, String> extraEnv = Map.of();
        private Map<String, byte[]> filesToMount = Map.of();
        private Map<String, Object> clientSslConfig = Map.of();
        private Map<String, Object> clientSaslConfig = Map.of();

        private Builder() {}

        public Builder setTypes(Set<Type> types) {
            this.types = Set.copyOf(types);
            return this;
        }

        public Builder setExecutionModes(Set<ExecutionMode> executionModes) {
            this.executionModes = Set.copyOf(executionModes);
            return this;
        }

        public Builder setBrokers(int brokers) {
            this.brokers = brokers;
            return this;
        }

        public Builder setControllers(int controllers) {
            this.controllers = controllers;
            return this;
        }

        public Builder setDisksPerBroker(int disksPerBroker) {
            this.disksPerBroker = disksPerBroker;
            return this;
        }

        public Builder setAutoStart(boolean autoStart) {
            this.autoStart = autoStart;
            return this;
        }

        public Builder setBrokerSecurityProtocol(SecurityProtocol securityProtocol) {
            this.brokerSecurityProtocol = securityProtocol;
            return this;
        }

        public Builder setBrokerListenerName(ListenerName listenerName) {
            this.brokerListenerName = listenerName;
            return this;
        }

        public Builder setControllerSecurityProtocol(SecurityProtocol securityProtocol) {
            this.controllerSecurityProtocol = securityProtocol;
            return this;
        }

        public Builder setControllerListenerName(ListenerName listenerName) {
            this.controllerListenerName = listenerName;
            return this;
        }

        public Builder setTrustStoreFile(File trustStoreFile) {
            this.trustStoreFile = trustStoreFile;
            return this;
        }

        public Builder setMetadataVersion(MetadataVersion metadataVersion) {
            this.metadataVersion = metadataVersion;
            return this;
        }

        public Builder setSaslMechanism(String saslMechanism) {
            this.saslMechanism = saslMechanism;
            return this;
        }

        public Builder setServerProperties(Map<String, String> serverProperties) {
            this.serverProperties = Map.copyOf(serverProperties);
            return this;
        }

        public Builder setPerServerProperties(Map<Integer, Map<String, String>> perServerProperties) {
            this.perServerProperties = Collections.unmodifiableMap(
                    perServerProperties.entrySet().stream()
                            .collect(Collectors.toMap(Map.Entry::getKey, e -> Map.copyOf(e.getValue()))));
            return this;
        }

        public Builder setTags(List<String> tags) {
            this.tags = List.copyOf(tags);
            return this;
        }

        public Builder setFeatures(Map<Feature, Short> features) {
            this.features = Collections.unmodifiableMap(features);
            return this;
        }

        public Builder setStandalone(boolean standalone) {
            this.standalone = standalone;
            return this;
        }

        public Builder setInitialControllers(boolean initialControllers) {
            this.initialControllers = initialControllers;
            return this;
        }

        public Builder setTieredStorage(boolean tieredStorage) {
            this.tieredStorage = tieredStorage;
            return this;
        }

        public Builder setParameters(Map<String, String> parameters) {
            this.parameters = parameters;
            return this;
        }

        public Builder setNetworkFaults(boolean networkFaults) {
            this.networkFaults = networkFaults;
            return this;
        }

        public Builder setContainerImage(String containerImage) {
            this.containerImage = containerImage;
            return this;
        }

        public Builder setExtraEnv(Map<String, String> extraEnv) {
            this.extraEnv = Map.copyOf(extraEnv);
            return this;
        }

        public Builder setFilesToMount(Map<String, byte[]> filesToMount) {
            this.filesToMount = Map.copyOf(filesToMount);
            return this;
        }

        public Builder setClientSslConfig(Map<String, Object> clientSslConfig) {
            this.clientSslConfig = Map.copyOf(clientSslConfig);
            return this;
        }

        public Builder setClientSaslConfig(Map<String, Object> clientSaslConfig) {
            this.clientSaslConfig = Map.copyOf(clientSaslConfig);
            return this;
        }

        /**
         * Returns a shallow copy of this builder so that shared base settings
         * can be reused while varying individual fields (e.g., containerImage).
         */
        public Builder copy() {
            Builder b = new Builder();
            b.types = this.types;
            b.executionModes = this.executionModes;
            b.brokers = this.brokers;
            b.controllers = this.controllers;
            b.disksPerBroker = this.disksPerBroker;
            b.autoStart = this.autoStart;
            b.brokerSecurityProtocol = this.brokerSecurityProtocol;
            b.brokerListenerName = this.brokerListenerName;
            b.controllerSecurityProtocol = this.controllerSecurityProtocol;
            b.controllerListenerName = this.controllerListenerName;
            b.trustStoreFile = this.trustStoreFile;
            b.metadataVersion = this.metadataVersion;
            b.saslMechanism = this.saslMechanism;
            b.serverProperties = this.serverProperties;
            b.perServerProperties = this.perServerProperties;
            b.tags = this.tags;
            b.features = this.features;
            b.standalone = this.standalone;
            b.initialControllers = this.initialControllers;
            b.networkFaults = this.networkFaults;
            b.tieredStorage = this.tieredStorage;
            b.parameters = this.parameters;
            b.containerImage = this.containerImage;
            b.extraEnv = this.extraEnv;
            b.filesToMount = this.filesToMount;
            b.clientSslConfig = this.clientSslConfig;
            b.clientSaslConfig = this.clientSaslConfig;
            return b;
        }

        public ClusterConfig build() {
            return new ClusterConfig(types, executionModes, brokers, controllers, disksPerBroker, autoStart,
                    brokerSecurityProtocol, brokerListenerName, controllerSecurityProtocol, controllerListenerName,
                    trustStoreFile, metadataVersion, saslMechanism, serverProperties, perServerProperties, tags,
                    features, standalone, initialControllers, containerImage, extraEnv, filesToMount, clientSslConfig, clientSaslConfig,
                    networkFaults, tieredStorage, parameters);
        }
    }
}
