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

package org.apache.kafka.common.test.container;

import kafka.server.ControllerServer;
import kafka.server.KafkaBroker;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.FinalizedVersionRange;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.JaasUtils;
import org.apache.kafka.common.test.api.ClusterConfig;
import org.apache.kafka.common.test.api.ExecutionMode;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.junit.RaftClusterInvocationContext;
import org.apache.kafka.server.authorizer.Authorizer;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.fault.FaultHandlerException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/**
 * Implementation of {@link ClusterInstance} backed by Docker containers via testcontainers.
 * This provides only client-accessible operations. Methods that require access to in-process
 * server internals (e.g., {@link #brokers()}, {@link #controllers()}) throw
 * {@link UnsupportedOperationException}.
 */
public class ContainerClusterInstance implements ClusterInstance {

    /**
     * The listener containers on {@link #network()} connect through, with the client protocol.
     * Tests that want inter-broker traffic secured like client traffic, as ducktape's
     * {@code interbroker_security_protocol} does, set {@code inter.broker.listener.name} to it.
     */
    public static final String NETWORK_LISTENER = Listener.NETWORK;
    /** The separate inter-broker listener, for tests that open, move or close it; see {@link BrokerListeners}. */
    public static final String INTERNAL_LISTENER = Listener.INTERNAL;
    private static final String GSSAPI = "GSSAPI";

    private static final Logger LOG = LoggerFactory.getLogger(ContainerClusterInstance.class);
    private static final String DEFAULT_SASL_MECHANISM = "PLAIN";
    private static final int READY_POLL_TIMEOUT_MS = 10_000;
    // Readable by the image's unprivileged user, and outside SECRETS_DIR so it cannot be mistaken
    // for the broker's own stores.
    private static final String NETWORK_CLIENT_TRUSTSTORE = "/tmp/kafka-client-truststore.p12";
    private static final String NETWORK_CLIENT_KEYSTORE = "/tmp/kafka-client-keystore.p12";

    /** Name prefix of the thread pinging the container runtime, see {@link #startRuntimeKeepAlive}. */
    public static final String RUNTIME_KEEP_ALIVE_THREAD_PREFIX = "container-runtime-keepalive-";
    private static final long RUNTIME_KEEP_ALIVE_INTERVAL_MS = 3_000;
    /** System property naming the storage test fixtures jar that {@code tieredStorage} clusters load {@code LocalTieredStorage} from. */
    public static final String TIERED_STORAGE_PLUGIN_PROPERTY = "kafka.systemtests.storage.test.fixtures.jar";
    private static final String TIERED_STORAGE_PLUGIN_PATH = "/opt/kafka-test-plugins/kafka-storage-test-fixtures.jar";

    private final ClusterConfig clusterConfig;
    private final KafkaContainerCluster cluster;
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    private final ListenerName listenerName;
    private final boolean isCombined;
    private final String saslMechanism;
    // Null unless the broker listener is TLS and the config brought no material of its own.
    private final ContainerSslManager sslManager;
    private final String[] brokerHosts;
    // Null unless GSSAPI is enabled on the brokers, for clients or between brokers.
    private ContainerKerberosManager kerberos;
    // Null unless -PkafkaSystemTestsMemoryProbe=true, see ContainerMemoryProbe.
    private final ContainerMemoryProbe memoryProbe;
    // Pings the container runtime while the cluster runs, see startRuntimeKeepAlive.
    private ScheduledExecutorService runtimeKeepAlive;
    private volatile String testName;

    public ContainerClusterInstance(ClusterConfig clusterConfig, boolean isCombined) {
        this.clusterConfig = clusterConfig;
        this.isCombined = isCombined;
        this.listenerName = clusterConfig.brokerListenerName();
        this.saslMechanism = resolveSaslMechanism(clusterConfig);
        this.sslManager = createSslManager(clusterConfig);
        boolean brokersUseKerberos = brokersUseGssapi(clusterConfig, saslMechanism);
        if (brokersUseKerberos && clusterConfig.networkFaults()) {
            // Through Toxiproxy every node is dialled as "toxiproxy", which has no service principal.
            throw new IllegalArgumentException("networkFaults is not supported with GSSAPI yet");
        }

        // The config's own env and files win over the generated defaults, so a test can still
        // override any single KAFKA_SSL_* setting without bringing its own certificates.
        Map<String, String> extraEnv = new HashMap<>();
        Map<String, byte[]> filesToMount = new HashMap<>();
        if (sslManager != null) {
            extraEnv.putAll(sslManager.brokerEnv());
            filesToMount.putAll(sslManager.filesToMount());
        }
        this.brokerHosts = ContainerSslManager.sanDnsNames(clusterConfig.numBrokers(), clusterConfig.numControllers());
        if (brokersUseKerberos) {
            // The nodes are created with the cluster below, so their Kerberos environment goes
            // in here; nodes created later get it from ensureKerberos. The per-listener GSSAPI
            // logins come from the listener plan, see KafkaContainerCluster.
            extraEnv.putAll(kerberosBrokerEnv());
        }
        Map<String, String> serverProperties = new HashMap<>();
        if (clusterConfig.tieredStorage()) {
            serverProperties.putAll(tieredStorageProperties(clusterConfig.numBrokers()));
            filesToMount.put(TIERED_STORAGE_PLUGIN_PATH, tieredStoragePlugin());
        }
        // The test's own properties win, so it can tune the tiered storage defaults.
        serverProperties.putAll(clusterConfig.serverProperties());
        extraEnv.putAll(clusterConfig.extraEnv());
        filesToMount.putAll(clusterConfig.filesToMount());

        KafkaNodeConfig.Builder nodeConfig = KafkaNodeConfig.builder()
            .securityProtocol(clusterConfig.brokerSecurityProtocol())
            .saslMechanism(saslMechanism)
            .serverProperties(serverProperties)
            .networkFaults(clusterConfig.networkFaults())
            .disksPerBroker(clusterConfig.numDisksPerBroker())
            .standalone(clusterConfig.standalone())
            .initialControllers(clusterConfig.initialControllers())
            .extraEnv(extraEnv)
            .filesToMount(filesToMount);
        if (brokersUseKerberos) {
            for (int nodeId = 0; nodeId < brokerHosts.length - 1; nodeId++) {
                // With native GSS each broker initiates as kafka/<its alias>, see brokerNodeEnv.
                for (Map.Entry<String, String> env : ContainerKerberosManager.brokerNodeEnv(KafkaContainerCluster.DNS_PREFIX + nodeId).entrySet()) {
                    nodeConfig.putExtraEnvForNode(nodeId, env.getKey(), env.getValue());
                }
            }
        }
        this.cluster = new KafkaContainerCluster(
            clusterConfig.numBrokers(),
            clusterConfig.numControllers(),
            isCombined,
            nodeConfig.build(),
            clusterConfig.containerImage().orElse(null)
        );
        this.memoryProbe = ContainerMemoryProbe.enabled()
            ? new ContainerMemoryProbe(cluster.instanceId(), cluster::nodeContainerNames)
            : null;
        if (brokersUseKerberos) {
            kerberos = new ContainerKerberosManager(cluster.network(), cluster.instanceId(), brokerHosts);
        }
    }

    /**
     * Creates the KDC for a GSSAPI listener a test adds after the cluster was configured, and
     * gives every node re-created from now on its Kerberos environment; the KDC starts right
     * away when the cluster already runs, else with it. The per-listener GSSAPI logins come from
     * the listener plan, see {@link KafkaContainerCluster#listeners()}.
     */
    private void ensureKerberos() {
        if (kerberos != null) {
            return;
        }
        kerberos = new ContainerKerberosManager(cluster.network(), cluster.instanceId(), brokerHosts);
        kerberosBrokerEnv().forEach(cluster::addSharedEnv);
        for (int nodeId = 0; nodeId < brokerHosts.length - 1; nodeId++) {
            // With native GSS each broker initiates as kafka/<its alias>, see brokerNodeEnv.
            for (Map.Entry<String, String> env : ContainerKerberosManager.brokerNodeEnv(KafkaContainerCluster.DNS_PREFIX + nodeId).entrySet()) {
                cluster.addSharedEnvForNode(nodeId, env.getKey(), env.getValue());
            }
        }
        if (started.get()) {
            startKerberos();
        }
    }

    private void startKerberos() {
        // Brokers log in to the KDC as they start, and its keytab only exists once it runs.
        kerberos.start();
        kerberos.brokerFiles().forEach(cluster::mountOnEveryNode);
    }

    /** The listeners the brokers are created with; changes apply to nodes restarted afterwards. */
    public BrokerListeners listeners() {
        return cluster.listeners();
    }

    /**
     * Opens a container-side listener {@code name} on every broker restarted from now on, what
     * ducktape's security rolling upgrade does with a new secured client port. The TLS material
     * exists from the start; a KDC or SCRAM user is provisioned here if the mechanisms need one.
     */
    public void openListener(String name, SecurityProtocol protocol, String... mechanisms) {
        cluster.listeners().open(name, protocol, List.of(mechanisms));
        provisionFor(List.of(mechanisms));
    }

    /** The SASL mechanisms the client listeners accept for brokers restarted from now on. */
    public void setClientSaslMechanisms(String... mechanisms) {
        cluster.listeners().setClientMechanisms(List.of(mechanisms));
        provisionFor(List.of(mechanisms));
    }

    /** Opens or changes the INTERNAL listener for brokers restarted from now on ({@code mechanism} null unless SASL). */
    public void setInternalListener(SecurityProtocol protocol, String mechanism) {
        setInternalListener(protocol, mechanism, false);
    }

    /**
     * {@link #setInternalListener(SecurityProtocol, String)} requiring a client certificate when
     * {@code mutualTls}, so brokers authenticate to each other as
     * {@link ContainerSslManager#BROKER_PRINCIPAL}, as ducktape's {@code ssl.client.auth=required} brokers do.
     */
    public void setInternalListener(SecurityProtocol protocol, String mechanism, boolean mutualTls) {
        cluster.listeners().setInternal(protocol, mechanism, mutualTls);
        provisionFor(mechanism == null ? List.of() : List.of(mechanism));
    }

    /**
     * Restarts any node, controller included, on its current image with the listeners and
     * environment as they are now; see {@link #restartBroker(int)}.
     */
    public void restartNode(int nodeId) {
        cluster.restartNode(nodeId);
    }

    /** Closes the INTERNAL listener on brokers restarted from now on; inter-broker traffic must have moved. */
    public void closeInternalListener() {
        cluster.listeners().closeInternal();
    }

    /** Moves inter-broker traffic to {@code listener} on brokers restarted from now on. */
    public void setInterBrokerListener(String listener, String mechanism) {
        cluster.listeners().setInterBroker(listener, mechanism);
    }

    private void provisionFor(List<String> mechanisms) {
        if (mechanisms.contains(GSSAPI)) {
            ensureKerberos();
        }
        if (started.get() && mechanisms.stream().anyMatch(m -> m.startsWith("SCRAM-"))) {
            cluster.createScramUsers();
        }
    }

    /**
     * Restarts a broker on its current image with the listeners and environment as they are now:
     * ducktape's {@code restart_node} after the test changed the service's configuration. Returns
     * once the node listens; the caller waits for what it needs beyond that, e.g. full ISRs.
     */
    public void restartBroker(int brokerId) {
        cluster.restartNode(brokerId);
    }

    /**
     * Whether the brokers accept or speak GSSAPI anywhere: as the clients' mechanism, among
     * {@code sasl.enabled.mechanisms}, or between brokers (e.g. PLAIN clients over GSSAPI
     * inter-broker, a row of ducktape's replication_test). Any of them needs the KDC.
     */
    private static boolean brokersUseGssapi(ClusterConfig clusterConfig, String clientMechanism) {
        if (!isSasl(clusterConfig.brokerSecurityProtocol())) {
            return false;
        }
        Map<String, String> serverProperties = clusterConfig.serverProperties();
        String enabled = serverProperties.getOrDefault(BrokerSecurityConfigs.SASL_ENABLED_MECHANISMS_CONFIG, "");
        return GSSAPI.equals(clientMechanism)
            || Arrays.stream(enabled.split(",")).map(String::trim).anyMatch(GSSAPI::equals)
            || GSSAPI.equals(serverProperties.get(BrokerSecurityConfigs.SASL_MECHANISM_INTER_BROKER_PROTOCOL_CONFIG));
    }

    /** Whether the clients authenticate with Kerberos, as opposed to only the brokers among themselves. */
    private boolean clientUsesKerberos() {
        return kerberos != null && GSSAPI.equals(saslMechanism);
    }

    /** The broker settings GSSAPI needs on every node: the service name and the JVM's Kerberos environment. */
    private static Map<String, String> kerberosBrokerEnv() {
        Map<String, String> env = new HashMap<>(ContainerKerberosManager.brokerEnv());
        env.put("KAFKA_SASL_KERBEROS_SERVICE_NAME", ContainerKerberosManager.SERVICE_NAME);
        return env;
    }

    /**
     * Generates the broker's TLS material when the config asks for a TLS listener but supplies
     * none, mirroring how the in-memory cluster provisions its own {@code SslManager}. The store
     * encodings follow the broker's {@code ssl.keystore.type} / {@code ssl.truststore.type}
     * server properties (PKCS12 unless set), which is how a test asks for PEM on the broker.
     */
    private static ContainerSslManager createSslManager(ClusterConfig clusterConfig) {
        // Generated for every cluster, not only TLS ones: a test can open a TLS listener later
        // (security rolling upgrade), and brokers ignore ssl.* settings no listener uses.
        if (!clusterConfig.clientSslConfig().isEmpty()) {
            return null;
        }
        Map<String, String> serverProperties = clusterConfig.serverProperties();
        return new ContainerSslManager(
            serverProperties.getOrDefault(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, ContainerSslManager.DEFAULT_STORE_TYPE),
            serverProperties.getOrDefault(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, ContainerSslManager.DEFAULT_STORE_TYPE),
            // Plus the Toxiproxy alias, which nodes and container clients dial with network faults on.
            Stream.concat(Arrays.stream(ContainerSslManager.sanDnsNames(clusterConfig.numBrokers(), clusterConfig.numControllers())),
                Stream.of(KafkaNetworkFaults.TOXIPROXY_ALIAS)).toArray(String[]::new));
    }

    /**
     * The mechanism the client authenticates with: an explicit {@link ClusterConfig#saslMechanism()},
     * else the first of the broker's {@code sasl.enabled.mechanisms}, else PLAIN like the in-memory
     * cluster. Null for non-SASL listeners.
     */
    private static String resolveSaslMechanism(ClusterConfig clusterConfig) {
        if (!isSasl(clusterConfig.brokerSecurityProtocol())) {
            return null;
        }
        if (clusterConfig.saslMechanism() != null) {
            return clusterConfig.saslMechanism();
        }
        String enabledMechanisms = clusterConfig.serverProperties().get(BrokerSecurityConfigs.SASL_ENABLED_MECHANISMS_CONFIG);
        if (enabledMechanisms != null && !enabledMechanisms.isBlank()) {
            return enabledMechanisms.split(",")[0].trim();
        }
        return DEFAULT_SASL_MECHANISM;
    }

    private static boolean isSsl(SecurityProtocol protocol) {
        return protocol == SecurityProtocol.SSL || protocol == SecurityProtocol.SASL_SSL;
    }

    private static boolean isSasl(SecurityProtocol protocol) {
        return protocol == SecurityProtocol.SASL_PLAINTEXT || protocol == SecurityProtocol.SASL_SSL;
    }

    @Override
    public Type type() {
        return isCombined ? Type.CO_KRAFT : Type.KRAFT;
    }

    @Override
    public ExecutionMode executionMode() {
        return ExecutionMode.CONTAINER;
    }

    @Override
    public ClusterConfig config() {
        return clusterConfig;
    }

    @Override
    public Set<Integer> controllerIds() {
        return cluster.controllerIds();
    }

    @Override
    public Set<Integer> brokerIds() {
        return cluster.brokerIds();
    }

    /** See {@link KafkaContainerCluster#companionVolumeName(String)}. */
    public String companionVolumeName(String suffix) {
        return cluster.companionVolumeName(suffix);
    }

    /** What node {@code nodeId} has logged so far, e.g. to check that a broker never logged something. */
    public String nodeLogs(int nodeId) {
        return cluster.nodeLogs(nodeId);
    }

    @Override
    public ListenerName clientListener() {
        return listenerName;
    }

    @Override
    public ListenerName controllerListenerName() {
        return clusterConfig.controllerListenerName();
    }

    @Override
    public String bootstrapServers() {
        return cluster.bootstrapServers();
    }

    @Override
    public String bootstrapControllers() {
        return cluster.bootstrapControllers();
    }

    @Override
    public String clusterId() {
        return cluster.clusterId();
    }

    /**
     * The Docker network the cluster's containers share. Companion containers join it and connect
     * through {@link #networkBootstrapServers()}.
     */
    public Network network() {
        return cluster.network();
    }

    /**
     * Bootstrap servers for a container on {@link #network()}. They go through a listener of their
     * own with the same security protocol as {@link #clientListener()}; connect with
     * {@link #networkClientConfig()}.
     */
    public String networkBootstrapServers() {
        return cluster.networkBootstrapServers();
    }

    /** {@link #networkBootstrapServers()} over another container-side listener, e.g. one a test opened. */
    public String networkBootstrapServers(String listener) {
        return cluster.networkBootstrapServers(listener);
    }

    /**
     * {@link #networkClientConfig()} for a client on another container-side listener, with the
     * listener's protocol and {@code mechanism} (one the listener accepts; null unless SASL).
     */
    public Map<String, String> networkClientConfig(String listener, String mechanism) {
        BrokerListeners.Spec spec = cluster.listeners().spec(listener);
        Map<String, String> config = new LinkedHashMap<>();
        config.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, spec.protocol().name);
        if (spec.sasl()) {
            if (mechanism == null || !spec.mechanisms().contains(mechanism)) {
                throw new IllegalArgumentException("Listener " + listener + " accepts " + spec.mechanisms() + ", not " + mechanism);
            }
            config.put(SaslConfigs.SASL_MECHANISM, mechanism);
            if (GSSAPI.equals(mechanism)) {
                config.putAll(ContainerKerberosManager.containerClientSaslConfig());
            } else {
                config.put(SaslConfigs.SASL_JAAS_CONFIG, adminJaasConfig(mechanism));
            }
        }
        if (isSsl(spec.protocol())) {
            if (sslManager == null) {
                throw new UnsupportedOperationException("The cluster brings its own TLS material, which cannot be handed to "
                    + "a container client; only the generated material can");
            }
            config.putAll(sslManager.containerClientSslConfig(NETWORK_CLIENT_TRUSTSTORE));
            if (spec.mutualTls()) {
                // The broker's own credentials, as ducktape's ACL commands use the broker keystore.
                config.putAll(sslManager.containerClientKeyStoreConfig(NETWORK_CLIENT_KEYSTORE));
            }
        }
        return config;
    }

    /**
     * Client configuration for a client inside a container on {@link #network()}: the security
     * protocol, SASL credentials and truststore, the latter expected at the path
     * {@link #networkClientFiles()} names. Empty apart from the protocol on a PLAINTEXT cluster.
     */
    public Map<String, String> networkClientConfig() {
        SecurityProtocol protocol = clusterConfig.brokerSecurityProtocol();
        Map<String, String> config = new LinkedHashMap<>();
        config.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, protocol.name);
        if (clientUsesKerberos()) {
            config.put(SaslConfigs.SASL_MECHANISM, GSSAPI);
            config.putAll(ContainerKerberosManager.containerClientSaslConfig());
        } else {
            setClientSaslConfig(Map.of()).forEach((key, value) ->
                config.put(key, value instanceof Password ? ((Password) value).value() : String.valueOf(value)));
        }
        if (isSsl(protocol)) {
            if (sslManager == null) {
                throw new UnsupportedOperationException("The cluster brings its own TLS material, which cannot be handed to "
                    + "a container client; only the generated material can");
            }
            config.putAll(sslManager.containerClientSslConfig(NETWORK_CLIENT_TRUSTSTORE));
        }
        return config;
    }

    /**
     * Files a container client needs for {@link #networkClientConfig()}, keyed by path in the
     * container: the client truststore on a TLS cluster, nothing otherwise.
     */
    public Map<String, byte[]> networkClientFiles() {
        Map<String, byte[]> files = new HashMap<>();
        if (sslManager != null) {
            files.put(NETWORK_CLIENT_TRUSTSTORE, sslManager.clientTrustStore());
            files.put(NETWORK_CLIENT_KEYSTORE, sslManager.brokerKeyStore());
        }
        if (kerberos != null) {
            files.putAll(kerberos.containerClientFiles());
        }
        return files;
    }

    /**
     * Environment a container client's JVM needs for {@link #networkClientConfig()}: its Kerberos
     * setup on a GSSAPI cluster, nothing otherwise.
     */
    public Map<String, String> networkClientEnv() {
        return clientUsesKerberos() ? ContainerKerberosManager.containerClientEnv() : Map.of();
    }

    /**
     * {@link #networkClientEnv()} for a client on another listener with {@code mechanism}: the
     * Kerberos JVM setup for GSSAPI, and an empty {@code KAFKA_OPTS} for anything else, clearing
     * what the default listener may have set, so a client only carries the JVM options its own
     * mechanism needs.
     */
    public Map<String, String> networkClientEnv(String listener, String mechanism) {
        if (GSSAPI.equals(mechanism)) {
            if (kerberos == null) {
                throw new IllegalStateException("No KDC for a GSSAPI client on listener " + listener);
            }
            return ContainerKerberosManager.containerClientEnv();
        }
        return Map.of("KAFKA_OPTS", "");
    }

    /**
     * The image the brokers were created on. Companion containers use it so they run the same
     * Kafka distribution, e.g. its {@code bin/connect-*.sh} and {@code libs/}.
     */
    public String image() {
        return cluster.image();
    }

    /**
     * Keeps a companion container's logs so they are collected with the cluster's, i.e. into the
     * test's log directory when the test fails.
     */
    public void retainCompanionLog(String fileName, String logs) {
        cluster.retainCompanionLog(fileName, logs);
    }

    public Map<Integer, GenericContainer<?>> containers() {
        return cluster.containers();
    }

    /**
     * Brokers offloading to Kafka's test plugin {@code LocalTieredStorage}, as ducktape's tiered
     * storage tests run: the plugin from the storage module's test fixtures jar on its own class
     * path, its segments under {@code /tmp} in the container (not in the log dir, where Kafka would
     * take the directory for a partition), and remote log metadata over the PLAINTEXT INTERNAL
     * listener.
     */
    private static Map<String, String> tieredStorageProperties(int brokers) {
        return Map.of(
            "remote.log.storage.system.enable", "true",
            "remote.log.storage.manager.class.name", "org.apache.kafka.server.log.remote.storage.LocalTieredStorage",
            "remote.log.storage.manager.class.path", TIERED_STORAGE_PLUGIN_PATH,
            "rsm.config.dir", "/tmp/kafka-tiered-storage",
            "remote.log.metadata.manager.listener.name", Listener.INTERNAL,
            "rlmm.config.remote.log.metadata.topic.replication.factor", String.valueOf(Math.min(brokers, 3)));
    }

    /** The storage test fixtures jar holding {@code LocalTieredStorage}, which the systemTest task passes in. */
    private static byte[] tieredStoragePlugin() {
        String jar = System.getProperty(TIERED_STORAGE_PLUGIN_PROPERTY);
        if (jar == null) {
            throw new IllegalStateException("tieredStorage needs the storage test fixtures jar in the system property "
                + TIERED_STORAGE_PLUGIN_PROPERTY + ", which the systemTest Gradle task sets");
        }
        try {
            return Files.readAllBytes(Path.of(jar));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read the tiered storage plugin " + jar, e);
        }
    }

    /**
     * Pings the container runtime every few seconds while the cluster runs. Podman's API service
     * closes connections that sit idle, and the Docker client only finds out when it next uses one:
     * after a test spent a while talking to Kafka alone (waiting on consumption, say), the next
     * runtime call (stopping a client, checking a node) fails with NoHttpResponseException. Regular
     * pings keep the pooled connection in use.
     */
    private void startRuntimeKeepAlive() {
        runtimeKeepAlive = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, RUNTIME_KEEP_ALIVE_THREAD_PREFIX + cluster.instanceId());
            thread.setDaemon(true);
            return thread;
        });
        runtimeKeepAlive.scheduleWithFixedDelay(() -> {
            try {
                DockerClientFactory.lazyClient().pingCmd().exec();
            } catch (RuntimeException e) {
                // A stale connection failing here is what the ping is for; the next one is fresh.
                LOG.debug("Container runtime keep-alive ping failed", e);
            }
        }, RUNTIME_KEEP_ALIVE_INTERVAL_MS, RUNTIME_KEEP_ALIVE_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    public void setLogDir(Path logDir) {
        cluster.setLogDir(logDir);
    }

    /** The test this cluster runs for, as the memory probe reports it. */
    public void setTestName(String testName) {
        this.testName = testName;
    }

    @Override
    public void start() {
        if (started.compareAndSet(false, true)) {
            if (kerberos != null) {
                startKerberos();
            }
            cluster.start();
            if (memoryProbe != null) {
                memoryProbe.start();
            }
            startRuntimeKeepAlive();
            // The cluster's port waits pass as soon as the runtime forwards the host ports, before
            // the brokers serve; a test that starts the cluster itself (autoStart = NO) expects
            // start() to return a cluster it can use, as the in-memory one does.
            try {
                waitForReadyBrokers();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for the brokers to become ready", e);
            }
        }
    }

    @Override
    public boolean started() {
        return started.get();
    }

    @Override
    public void stop() {
        if (stopped.compareAndSet(false, true)) {
            if (runtimeKeepAlive != null) {
                runtimeKeepAlive.shutdownNow();
            }
            if (memoryProbe != null) {
                memoryProbe.stop(testName);
            }
            cluster.stop();
            if (kerberos != null) {
                kerberos.close();
            }
            if (sslManager != null) {
                try {
                    sslManager.close();
                } catch (IOException e) {
                    LOG.warn("Failed to delete the client truststore", e);
                }
            }
        }
    }

    @Override
    public boolean stopped() {
        return stopped.get();
    }

    @Override
    public void shutdownBroker(int brokerId) {
        cluster.stopBroker(brokerId);
    }

    @Override
    public void startBroker(int brokerId) {
        cluster.startBroker(brokerId);
    }

    /**
     * Network faults for this cluster: Toxiproxy latency, bandwidth and cut connections with
     * {@code @ClusterSystemTest(networkFaults = true)}, and full isolation of a node on any cluster.
     */
    public KafkaNetworkFaults networkFaults() {
        return cluster.networkFaults();
    }

    /** Where other controllers reach {@code controllerId}, e.g. for {@code AddRaftVoter}. */
    public String controllerAddress(int controllerId) {
        return cluster.controllerAddress(controllerId);
    }

    /** Every broker's log directories, one per {@code disksPerBroker}. */
    public List<String> logDirs() {
        return cluster.logDirs();
    }

    /**
     * Makes log directory {@code dirIndex} of broker {@code brokerId} read-only, so Kafka takes it
     * offline on its next write to a new file, see {@link KafkaContainerCluster#failLogDir}.
     */
    public void failLogDir(int brokerId, int dirIndex) {
        cluster.failLogDir(brokerId, dirIndex);
    }

    /** Labels a container that runs next to this cluster, so the cluster's stop removes it too. */
    void labelAsCompanion(GenericContainer<?> container) {
        container.withLabel(KafkaContainerCluster.COMPANION_LABEL, cluster.instanceId());
    }

    /**
     * Kills a broker with SIGKILL, i.e. an unclean shutdown, where {@link #shutdownBroker(int)}
     * stops it cleanly. Container clusters only; bring it back with {@link #startBroker(int)} and
     * wait with {@link #waitForReadyBrokers()}. In a combined cluster this kills the node's
     * controller too.
     */
    public void killBroker(int brokerId) {
        if (!cluster.brokerIds().contains(brokerId)) {
            throw new IllegalArgumentException("Node " + brokerId + " is not a broker, brokers are " + cluster.brokerIds());
        }
        cluster.killNode(brokerId);
    }

    /**
     * Kills a controller with SIGKILL. In a combined cluster this kills the node's broker too.
     * Bring it back with {@link #startController(int)}.
     */
    public void killController(int controllerId) {
        if (!cluster.controllerIds().contains(controllerId)) {
            throw new IllegalArgumentException("Node " + controllerId + " is not a controller, controllers are " + cluster.controllerIds());
        }
        cluster.killNode(controllerId);
    }

    /**
     * Stops a controller with SIGTERM, i.e. a clean shutdown, where {@link #killController(int)}
     * kills it. In a combined cluster this stops the node's broker too.
     */
    public void shutdownController(int controllerId) {
        if (!cluster.controllerIds().contains(controllerId)) {
            throw new IllegalArgumentException("Node " + controllerId + " is not a controller, controllers are " + cluster.controllerIds());
        }
        cluster.stopBroker(controllerId);
    }

    /**
     * Starts a controller stopped by {@link #shutdownController(int)} or {@link #killController(int)},
     * over its existing data.
     */
    public void startController(int controllerId) {
        if (!cluster.controllerIds().contains(controllerId)) {
            throw new IllegalArgumentException("Node " + controllerId + " is not a controller, controllers are " + cluster.controllerIds());
        }
        cluster.startBroker(controllerId);
    }

    /**
     * Starts the cluster without {@code nodeIds}, ducktape's {@code nodes_to_skip}: e.g. a
     * controller of a standalone dynamic quorum that is only started, and then added as a voter,
     * once the cluster serves. Such a node starts on its first {@link #startBroker(int)} or
     * {@link #startController(int)}. For tests declaring {@code autoStart = AutoStart.NO}.
     */
    public void startWithoutNodes(Set<Integer> nodeIds) {
        cluster.deferNodes(nodeIds);
        start();
    }

    /**
     * Empties a stopped or killed node's data volume, ducktape's {@code clean_node}: the node
     * formats itself again when started and rebuilds its state from the quorum. See
     * {@link KafkaContainerCluster#wipeNodeData(int)}.
     */
    public void wipeNodeData(int nodeId) {
        cluster.wipeNodeData(nodeId);
    }

    /**
     * Re-creates a broker on another image over its data, keeping its id, network alias and
     * client port, i.e. one step of a rolling upgrade. Container clusters only; the caller waits
     * for readiness ({@link #waitForReadyBrokers()}) as after {@link #startBroker(int)}.
     */
    public void replaceBroker(int brokerId, String image) {
        cluster.replaceNode(brokerId, image);
    }

    @Override
    public void restartBroker(int brokerId, Map<String, Object> propOverrides) {
        overrideServerProperties(propOverrides);
        restartBroker(brokerId);
    }

    /**
     * Server properties every node restarted from now on gets, over everything the cluster was
     * configured with: ducktape's {@code server_prop_overrides} changed before a
     * {@code restart_cluster}, e.g. an authorizer and its super users.
     */
    public void overrideServerProperties(Map<String, Object> propOverrides) {
        propOverrides.forEach((key, value) ->
            cluster.putEnvOverride("KAFKA_" + key.replace(".", "_").toUpperCase(Locale.ROOT), String.valueOf(value)));
    }

    @Override
    public void restartBrokersWithSwappedClientListenerPorts(int brokerId1, int brokerId2) {
        throw new UnsupportedOperationException("Not yet implemented for container-based clusters");
    }

    /**
     * Logs the {@code metadata.version} the cluster finalized. The image formats storage with its
     * own release's default and nothing in this checkout chooses it, so this is the only place the
     * actual value shows up; tests that need a feature gate on it through {@code describeFeatures}.
     */
    public void logFinalizedMetadataVersion() {
        try (Admin admin = admin()) {
            FinalizedVersionRange range = admin.describeFeatures().featureMetadata().get()
                .finalizedFeatures().get(MetadataVersion.FEATURE_NAME);
            if (range == null) {
                LOG.warn("Cluster on {} reports no finalized {}", config().containerImage().orElse("default image"),
                    MetadataVersion.FEATURE_NAME);
                return;
            }
            short level = range.maxVersionLevel();
            String name;
            try {
                name = MetadataVersion.fromFeatureLevel(level).toString();
            } catch (IllegalArgumentException e) {
                name = "newer than this checkout";
            }
            LOG.info("Cluster on {} finalized {} {} (level {})", config().containerImage().orElse("default image"),
                MetadataVersion.FEATURE_NAME, name, level);
        } catch (ExecutionException e) {
            LOG.warn("Could not describe features of the cluster", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Waits until every broker shows up in {@code describeCluster}. A broker whose container has
     * exited never will, so the wait ends as soon as one has, and the failure carries that
     * broker's own last error (see {@link KafkaContainerCluster#exitedBrokers()}) instead of
     * only the symptom after the full timeout. The admin's API timeout is short so an
     * unreachable broker does not hold each poll for the default minute, which would leave the
     * exit check running twice in the whole wait.
     */
    @Override
    public void waitForReadyBrokers() throws InterruptedException {
        Map<String, Object> pollConfig = Map.of(
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, READY_POLL_TIMEOUT_MS,
            AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, READY_POLL_TIMEOUT_MS);
        try (Admin admin = admin(pollConfig)) {
            RaftClusterInvocationContext.waitForCondition(
                () -> {
                    failIfBrokerExited();
                    try {
                        // Brokers the cluster expects up, not the configured count: a node left
                        // out of the start (startWithoutNodes) or stopped is not waited for.
                        int readyBrokers = admin.describeCluster().nodes().get().size();
                        return readyBrokers >= cluster.runningBrokerCount();
                    } catch (InterruptedException | ExecutionException e) {
                        return false;
                    }
                },
                "Brokers did not become ready",
                120_000L
            );
        }
    }

    private void failIfBrokerExited() {
        List<String> exited = cluster.exitedBrokers();
        if (!exited.isEmpty()) {
            throw new AssertionError("Broker container exited while waiting for brokers to become ready: "
                + String.join(System.lineSeparator(), exited));
        }
    }

    /**
     * Authenticates the client as the admin user the cluster created for its mechanism (see
     * {@link KafkaContainerCluster}), unless the config supplies its own
     * {@link ClusterConfig#clientSaslConfig()}, which then wins wholesale.
     */
    @Override
    public Map<String, Object> setClientSaslConfig(Map<String, Object> configs) {
        SecurityProtocol protocol = clusterConfig.brokerSecurityProtocol();
        if (!isSasl(protocol)) {
            return configs;
        }
        Map<String, Object> merged = new HashMap<>(configs);
        if (!clusterConfig.clientSaslConfig().isEmpty()) {
            merged.putAll(clusterConfig.clientSaslConfig());
            return merged;
        }
        merged.putIfAbsent(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, protocol.name);
        merged.putIfAbsent(SaslConfigs.SASL_MECHANISM, saslMechanism);
        if (clientUsesKerberos()) {
            kerberos.hostClientSaslConfig().forEach(merged::putIfAbsent);
        } else {
            merged.putIfAbsent(SaslConfigs.SASL_JAAS_CONFIG, adminJaasConfig(saslMechanism));
        }
        return merged;
    }

    private static String adminJaasConfig(String mechanism) {
        if (DEFAULT_SASL_MECHANISM.equals(mechanism)) {
            return String.format(
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"%s\" password=\"%s\";",
                JaasUtils.KAFKA_PLAIN_ADMIN, JaasUtils.KAFKA_PLAIN_ADMIN_PASSWORD);
        }
        if (mechanism.startsWith("SCRAM-")) {
            return String.format(
                "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"%s\" password=\"%s\";",
                JaasUtils.KAFKA_SCRAM_ADMIN, JaasUtils.KAFKA_SCRAM_ADMIN_PASSWORD);
        }
        throw new UnsupportedOperationException("No default client credentials for SASL mechanism " + mechanism
            + "; populate ClusterConfig.clientSaslConfig() instead");
    }

    @Override
    public void waitTopicCreation(String topic, int partitions) throws InterruptedException {
        if (partitions <= 0) {
            throw new IllegalArgumentException("Partition count must be > 0, but was " + partitions);
        }

        try (Admin admin = admin()) {
            RaftClusterInvocationContext.waitForCondition(() -> {
                try {
                    TopicDescription desc = admin.describeTopics(List.of(topic))
                        .topicNameValues().get(topic).get();
                    return desc.partitions().size() == partitions;
                } catch (InterruptedException | ExecutionException e) {
                    return false;
                }
            }, topic + " not created with " + partitions + " partitions after timeout");
        }
    }

    @Override
    public List<Integer> controllerBoundPorts() {
        throw new UnsupportedOperationException("Not yet implemented for container-based clusters");
    }

    @Override
    public List<Integer> brokerBoundPorts() {
        throw new UnsupportedOperationException("Not yet implemented for container-based clusters");
    }

    /**
     * Points the client at the CA the broker's certificate was issued by: the generated one, or
     * the config's own {@link ClusterConfig#clientSslConfig()} when it brought its own material.
     * Hostname verification is left on; the generated certificate covers {@code localhost}.
     */
    @Override
    public Map<String, Object> setClientSslConfig(Map<String, Object> configs) {
        SecurityProtocol protocol = clusterConfig.brokerSecurityProtocol();
        if (!isSsl(protocol)) {
            return configs;
        }
        Map<String, Object> merged = new HashMap<>(configs);
        merged.putIfAbsent(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, protocol.name);
        merged.putAll(sslManager != null ? sslManager.clientSslConfig() : clusterConfig.clientSslConfig());
        return merged;
    }

    @Override
    public Set<GroupProtocol> supportedGroupProtocols() {
        throw new UnsupportedOperationException("Not yet implemented for container-based clusters");
    }

    @Override
    public void waitTopicDeletion(String topic) {
        throw new UnsupportedOperationException("Not yet implemented for container-based clusters");
    }

    @Override
    public void ensureConsistentMetadata() {
        throw new UnsupportedOperationException("Not yet implemented for container-based clusters");
    }

    @Override
    public void ensureConsistentMetadata(Collection<KafkaBroker> brokers, Collection<ControllerServer> controllers) {
        throw new UnsupportedOperationException("Not yet implemented for container-based clusters");
    }

    @Override
    public Map<Integer, KafkaBroker> brokers() {
        throw new UnsupportedOperationException(
            "Requires in-process access to KafkaBroker instances; not available in container-based clusters");
    }

    @Override
    public Map<Integer, ControllerServer> controllers() {
        throw new UnsupportedOperationException(
            "Requires in-process access to ControllerServer instances; not available in container-based clusters");
    }

    @Override
    public Map<Integer, KafkaBroker> aliveBrokers() {
        throw new UnsupportedOperationException(
            "Requires in-process access to KafkaBroker instances; not available in container-based clusters");
    }

    @Override
    public Optional<FaultHandlerException> firstFatalException() {
        throw new UnsupportedOperationException(
            "Requires in-process access to fault handlers; not available in container-based clusters");
    }

    @Override
    public Optional<FaultHandlerException> firstNonFatalException() {
        throw new UnsupportedOperationException(
            "Requires in-process access to fault handlers; not available in container-based clusters");
    }

    @Override
    public List<Authorizer> authorizers() {
        throw new UnsupportedOperationException(
            "Requires in-process access to Authorizer instances; not available in container-based clusters");
    }

    @Override
    public void waitAcls(AclBindingFilter filter, Collection<AccessControlEntry> entries) {
        throw new UnsupportedOperationException(
            "Requires in-process access to Authorizer instances; not available in container-based clusters");
    }
}
