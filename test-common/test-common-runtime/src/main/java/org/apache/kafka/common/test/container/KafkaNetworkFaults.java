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

import com.github.dockerjava.api.model.ContainerNetwork;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.ToxiproxyContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.Toxic;
import eu.rekawek.toxiproxy.model.ToxicDirection;

/**
 * Network faults for a container cluster, the counterpart of ducktape's Trogdor network faults.
 *
 * <p>With {@code @ClusterSystemTest(networkFaults = true)} every node's INTERNAL, CONTROLLER and
 * NETWORK listener is reached through a Toxiproxy container: the nodes advertise
 * {@code toxiproxy:<port>} and the quorum voters point there too, so inter-broker, broker-to-
 * controller, controller-to-controller and container-client traffic all pass a proxy per node and
 * listener. Faults on a node's proxies act on every connection <em>to</em> that node:
 * {@link #addLatency}, {@link #limitBandwidth} and {@link #cutConnections}. Toxiproxy cannot touch
 * the node's own outgoing connections, so cutting connections is not a partition: the node still
 * heartbeats to the controller. The test JVM's clients use the EXTERNAL listener on a host port
 * and bypass the proxies.
 *
 * <p>{@link #isolate} is the full partition, in both directions and for clients too: the node's
 * container is disconnected from the cluster network, and {@link #reconnect} attaches it again
 * under the same address. It needs no Toxiproxy, so it works on every container cluster.
 */
public final class KafkaNetworkFaults {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaNetworkFaults.class);

    static final String TOXIPROXY_ALIAS = "toxiproxy";
    private static final String TOXIPROXY_IMAGE = "ghcr.io/shopify/toxiproxy:2.5.0";
    private static final int PROXY_PORT_BASE = 20000;
    private static final List<String> PROXIED_LISTENERS = List.of(Listener.CONTROLLER, Listener.INTERNAL, Listener.NETWORK);

    private final Network network;
    private final String clusterId;
    // The cluster's live node map, which a retried start refills with new containers.
    private final Map<Integer, GenericContainer<?>> nodes;
    private final boolean proxied;
    private final Map<Integer, List<Proxy>> proxies = new HashMap<>();
    // Node id -> IP on the cluster network, for the nodes isolate() disconnected.
    private final Map<Integer, String> isolated = new HashMap<>();
    private ToxiproxyContainer toxiproxy;

    KafkaNetworkFaults(Network network, String clusterId, Map<Integer, GenericContainer<?>> nodes, boolean proxied) {
        this.network = network;
        this.clusterId = clusterId;
        this.nodes = nodes;
        this.proxied = proxied;
    }

    boolean proxied() {
        return proxied;
    }

    /** The port of a node's listener on the Toxiproxy container. */
    static int proxyPort(int nodeId, String listener) {
        return PROXY_PORT_BASE + nodeId * 10 + PROXIED_LISTENERS.indexOf(listener);
    }

    /** Starts Toxiproxy and a route per node and listener; a no-op without {@code networkFaults}. */
    @SuppressWarnings("resource")
    void start(Map<Integer, Set<String>> listenersByNode) {
        if (!proxied || toxiproxy != null) {
            return;
        }
        toxiproxy = new ToxiproxyContainer(DockerImageName.parse(TOXIPROXY_IMAGE))
            .withNetwork(network)
            .withNetworkAliases(TOXIPROXY_ALIAS)
            .withLabel(KafkaContainerCluster.COMPANION_LABEL, clusterId)
            .withCreateContainerCmdModifier(ContainerUtils::logToFile)
            .withLogConsumer(ContainerLogs.toLogger("toxiproxy-container", "toxiproxy"));
        toxiproxy.start();
        ToxiproxyClient client = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort());
        listenersByNode.forEach((nodeId, listeners) -> {
            for (String listener : listeners) {
                String name = KafkaContainerCluster.DNS_PREFIX + nodeId + "-" + listener;
                String upstream = KafkaContainerCluster.DNS_PREFIX + nodeId + ":" + KafkaContainerCluster.fixedContainerPort(listener);
                try {
                    proxies.computeIfAbsent(nodeId, id -> new ArrayList<>())
                        .add(client.createProxy(name, "0.0.0.0:" + proxyPort(nodeId, listener), upstream));
                } catch (IOException e) {
                    throw new RuntimeException("Could not create Toxiproxy route " + name + " to " + upstream, e);
                }
            }
        });
        LOG.info("Toxiproxy routes the listeners of nodes {}", proxies.keySet());
    }

    /** Delays everything sent back from {@code nodeId} by {@code latency}. */
    public void addLatency(int nodeId, Duration latency) {
        forEachProxy(nodeId, proxy -> proxy.toxics().latency("latency", ToxicDirection.DOWNSTREAM, latency.toMillis()));
    }

    /** Limits traffic to and from {@code nodeId} to {@code kilobytesPerSecond} in each direction. */
    public void limitBandwidth(int nodeId, long kilobytesPerSecond) {
        forEachProxy(nodeId, proxy -> {
            proxy.toxics().bandwidth("bandwidth-down", ToxicDirection.DOWNSTREAM, kilobytesPerSecond);
            proxy.toxics().bandwidth("bandwidth-up", ToxicDirection.UPSTREAM, kilobytesPerSecond);
        });
    }

    /** Closes every connection to {@code nodeId} and refuses new ones, until {@link #restoreConnections}. */
    public void cutConnections(int nodeId) {
        forEachProxy(nodeId, Proxy::disable);
    }

    /** Accepts connections to {@code nodeId} again after {@link #cutConnections}. */
    public void restoreConnections(int nodeId) {
        forEachProxy(nodeId, Proxy::enable);
    }

    /** Removes the latency and bandwidth limits from {@code nodeId}. */
    public void clearToxics(int nodeId) {
        forEachProxy(nodeId, proxy -> {
            for (Toxic toxic : proxy.toxics().getAll()) {
                toxic.remove();
            }
        });
    }

    /** Partitions {@code nodeId} from everything else by disconnecting it from the cluster network. */
    public void isolate(int nodeId) {
        GenericContainer<?> container = node(nodeId);
        String networkId = network.getId();
        ContainerNetwork attachment = container.getContainerInfo() == null ? null : DockerClientFactory.lazyClient()
            .inspectContainerCmd(container.getContainerId()).exec().getNetworkSettings().getNetworks().values().stream()
            .filter(n -> networkId.equals(n.getNetworkID())).findFirst().orElse(null);
        if (attachment == null) {
            throw new IllegalStateException("Node " + nodeId + " is not attached to the cluster network");
        }
        LOG.info("Isolating node {} ({}) from the cluster network", nodeId, attachment.getIpAddress());
        ContainerUtils.retryOnDockerFailure(() -> DockerClientFactory.lazyClient().disconnectFromNetworkCmd()
            .withNetworkId(networkId).withContainerId(container.getContainerId()).withForce(true).exec(),
            "disconnect node " + nodeId);
        isolated.put(nodeId, attachment.getIpAddress());
    }

    /** Attaches a node {@link #isolate}d before again, under the same alias and address. */
    public void reconnect(int nodeId) {
        String ip = isolated.get(nodeId);
        if (ip == null) {
            throw new IllegalStateException("Node " + nodeId + " is not isolated");
        }
        // The same address, so peers that cached kafka-<id> do not wait out the JVM's DNS cache.
        ContainerNetwork attachment = new ContainerNetwork()
            .withAliases(KafkaContainerCluster.DNS_PREFIX + nodeId)
            .withIpamConfig(new ContainerNetwork.Ipam().withIpv4Address(ip));
        LOG.info("Reconnecting node {} ({}) to the cluster network", nodeId, ip);
        ContainerUtils.retryOnDockerFailure(() -> DockerClientFactory.lazyClient().connectToNetworkCmd()
            .withNetworkId(network.getId()).withContainerId(node(nodeId).getContainerId())
            .withContainerNetwork(attachment).exec(),
            "reconnect node " + nodeId);
        isolated.remove(nodeId);
    }

    /** Undoes every fault: reconnects isolated nodes, restores connections, removes toxics. */
    public void reset() {
        for (Integer nodeId : List.copyOf(isolated.keySet())) {
            reconnect(nodeId);
        }
        for (Integer nodeId : proxies.keySet()) {
            restoreConnections(nodeId);
            clearToxics(nodeId);
        }
    }

    void stop() {
        if (toxiproxy != null) {
            try {
                toxiproxy.stop();
            } catch (RuntimeException e) {
                LOG.warn("Error stopping Toxiproxy", e);
            }
            toxiproxy = null;
        }
        proxies.clear();
    }

    private GenericContainer<?> node(int nodeId) {
        GenericContainer<?> container = nodes.get(nodeId);
        if (container == null) {
            throw new IllegalArgumentException("Unknown node " + nodeId + ", nodes are " + nodes.keySet());
        }
        return container;
    }

    @FunctionalInterface
    private interface ProxyAction {
        void apply(Proxy proxy) throws IOException;
    }

    private void forEachProxy(int nodeId, ProxyAction action) {
        if (!proxied) {
            throw new IllegalStateException("Toxiproxy faults need @ClusterSystemTest(networkFaults = true)");
        }
        List<Proxy> nodeProxies = proxies.get(nodeId);
        if (nodeProxies == null) {
            throw new IllegalArgumentException("No Toxiproxy routes for node " + nodeId + ", routed nodes are " + proxies.keySet());
        }
        for (Proxy proxy : nodeProxies) {
            try {
                action.apply(proxy);
            } catch (IOException e) {
                throw new RuntimeException("Toxiproxy request for " + proxy.getName() + " failed", e);
            }
        }
    }
}
