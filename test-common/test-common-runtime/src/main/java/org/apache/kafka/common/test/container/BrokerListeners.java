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

import org.apache.kafka.common.security.auth.SecurityProtocol;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The broker listeners a cluster's nodes are created with, mutable so that a test can change
 * them between rolling restarts the way ducktape's security rolling upgrade test does: open a
 * secured listener next to the PLAINTEXT one, add a SASL mechanism, open or close the separate
 * inter-broker listener, move inter-broker traffic. A node picks up the plan when it is
 * (re)created, see {@link KafkaContainerCluster#restartNode(int)}.
 *
 * <p>Listeners: {@code EXTERNAL} (the test JVM, through a host port) and {@code NETWORK}
 * (containers, {@code kafka-<id>:9095}) are the client listeners and share the client protocol
 * and mechanisms, ducktape's single client port. {@code INTERNAL} ({@code kafka-<id>:9094}) is
 * the separate inter-broker listener, PLAINTEXT unless changed, and can be closed. Extra
 * listeners are container-side only ({@code kafka-<id>:<port>}), what ducktape opens as a new
 * secured client port.
 */
public final class BrokerListeners {
    /** The first container port of an extra listener; the fixed ones are below it. */
    static final int FIRST_EXTRA_PORT = 9096;

    /**
     * A listener's security protocol, the SASL mechanisms it accepts (none unless SASL), and
     * whether a TLS listener requires a client certificate ({@code ssl.client.auth=required}, as
     * ducktape's brokers do, which makes the broker's principal its certificate's DN).
     */
    public record Spec(SecurityProtocol protocol, List<String> mechanisms, boolean mutualTls) {
        public Spec {
            mechanisms = List.copyOf(mechanisms);
        }

        static Spec of(SecurityProtocol protocol, List<String> mechanisms) {
            return of(protocol, mechanisms, false);
        }

        static Spec of(SecurityProtocol protocol, List<String> mechanisms, boolean mutualTls) {
            return new Spec(protocol, isSasl(protocol) ? mechanisms : List.of(), isSsl(protocol) && mutualTls);
        }

        boolean sasl() {
            return isSasl(protocol);
        }
    }

    private Spec client;
    private Optional<Spec> internal = Optional.of(Spec.of(SecurityProtocol.PLAINTEXT, List.of()));
    private final Map<String, Spec> extras = new LinkedHashMap<>();
    private final Map<String, Integer> extraPorts = new LinkedHashMap<>();
    private String interBrokerListener = Listener.INTERNAL;
    private String interBrokerMechanism;
    private boolean interBrokerExplicit;

    BrokerListeners(SecurityProtocol clientProtocol, List<String> clientMechanisms) {
        this.client = Spec.of(clientProtocol, clientMechanisms);
    }

    public Spec client() {
        return client;
    }

    public Optional<Spec> internal() {
        return internal;
    }

    public Map<String, Spec> extras() {
        return Map.copyOf(extras);
    }

    /** The container port of {@code listener}, for the listeners other than EXTERNAL and CONTROLLER. */
    public int port(String listener) {
        switch (listener) {
            case Listener.INTERNAL:
                return KafkaContainerCluster.INTERNAL_PORT;
            case Listener.NETWORK:
                return KafkaContainerCluster.NETWORK_PORT;
            default:
                Integer port = extraPorts.get(listener);
                if (port == null) {
                    throw new IllegalArgumentException("No container port for listener " + listener + "; open it first");
                }
                return port;
        }
    }

    /** The spec of {@code listener}, any listener a client can be pointed at. */
    public Spec spec(String listener) {
        switch (listener) {
            case Listener.EXTERNAL:
            case Listener.NETWORK:
                return client;
            case Listener.INTERNAL:
                return internal.orElseThrow(() -> new IllegalArgumentException("The INTERNAL listener is closed"));
            default:
                Spec spec = extras.get(listener);
                if (spec == null) {
                    throw new IllegalArgumentException("No listener " + listener);
                }
                return spec;
        }
    }

    /** Name of the inter-broker listener, INTERNAL unless moved. */
    public String interBrokerListener() {
        return interBrokerListener;
    }

    /** The inter-broker SASL mechanism, null unless set. */
    public String interBrokerMechanism() {
        return interBrokerMechanism;
    }

    /** Whether a test moved inter-broker traffic, which then wins over server properties naming the listener. */
    boolean interBrokerExplicit() {
        return interBrokerExplicit;
    }

    /** Changes the SASL mechanisms the client listeners accept, e.g. GSSAPI then GSSAPI and PLAIN. */
    public void setClientMechanisms(List<String> mechanisms) {
        if (!client.sasl()) {
            throw new IllegalStateException("The client listeners are " + client.protocol() + ", not SASL");
        }
        this.client = Spec.of(client.protocol(), mechanisms);
    }

    /** Opens the INTERNAL listener with {@code protocol}, or changes it; {@code mechanism} is null for a non-SASL protocol. */
    public void setInternal(SecurityProtocol protocol, String mechanism) {
        setInternal(protocol, mechanism, false);
    }

    /** {@link #setInternal(SecurityProtocol, String)}, requiring a client certificate when {@code mutualTls}. */
    public void setInternal(SecurityProtocol protocol, String mechanism, boolean mutualTls) {
        this.internal = Optional.of(Spec.of(protocol, mechanism == null ? List.of() : List.of(mechanism), mutualTls));
    }

    /** Closes the INTERNAL listener; inter-broker traffic must have been moved off it first. */
    public void closeInternal() {
        if (Listener.INTERNAL.equals(interBrokerListener)) {
            throw new IllegalStateException("INTERNAL is the inter-broker listener, move it first");
        }
        this.internal = Optional.empty();
    }

    /** Opens an extra container-side listener {@code name} on the next free container port. */
    public int open(String name, SecurityProtocol protocol, List<String> mechanisms) {
        if (Set.of(Listener.EXTERNAL, Listener.INTERNAL, Listener.NETWORK, Listener.CONTROLLER).contains(name) || extras.containsKey(name)) {
            throw new IllegalArgumentException("Listener " + name + " exists");
        }
        int port = FIRST_EXTRA_PORT + extraPorts.size();
        extras.put(name, Spec.of(protocol, mechanisms));
        extraPorts.put(name, port);
        return port;
    }

    /** Moves inter-broker traffic to {@code listener}, authenticating with {@code mechanism} (null for a non-SASL listener). */
    public void setInterBroker(String listener, String mechanism) {
        Spec spec = spec(listener);
        if (spec.sasl() && (mechanism == null || !spec.mechanisms().contains(mechanism))) {
            throw new IllegalArgumentException("Listener " + listener + " accepts " + spec.mechanisms() + ", not " + mechanism);
        }
        this.interBrokerListener = listener;
        this.interBrokerMechanism = spec.sasl() ? mechanism : null;
        this.interBrokerExplicit = true;
    }

    /** Every listener a broker binds, in {@code name=port} order: EXTERNAL first, then the container-side ones. */
    Map<String, Integer> brokerPorts() {
        Map<String, Integer> ports = new LinkedHashMap<>();
        ports.put(Listener.EXTERNAL, KafkaContainerCluster.KAFKA_PORT);
        internal.ifPresent(spec -> ports.put(Listener.INTERNAL, KafkaContainerCluster.INTERNAL_PORT));
        ports.put(Listener.NETWORK, KafkaContainerCluster.NETWORK_PORT);
        ports.putAll(extraPorts);
        return ports;
    }

    /** The security protocol of every listener a broker names, closed INTERNAL included so properties naming it validate. */
    Map<String, String> protocolMap() {
        Map<String, String> map = new LinkedHashMap<>();
        map.put(Listener.EXTERNAL, client.protocol().name);
        map.put(Listener.INTERNAL, internal.map(spec -> spec.protocol().name).orElse(Listener.PLAINTEXT));
        map.put(Listener.NETWORK, client.protocol().name);
        extras.forEach((name, spec) -> map.put(name, spec.protocol().name));
        map.put(Listener.CONTROLLER, Listener.PLAINTEXT);
        return map;
    }

    /** The listeners requiring a client certificate, for {@code listener.name.*.ssl.client.auth}. */
    List<String> mutualTlsListeners() {
        List<String> listeners = new ArrayList<>();
        if (client.mutualTls()) {
            listeners.add(Listener.EXTERNAL);
            listeners.add(Listener.NETWORK);
        }
        internal.filter(Spec::mutualTls).ifPresent(spec -> listeners.add(Listener.INTERNAL));
        extras.forEach((name, spec) -> {
            if (spec.mutualTls()) {
                listeners.add(name);
            }
        });
        return listeners;
    }

    /** The SASL mechanisms each SASL listener accepts, for its JAAS logins and {@code listener.name.*.sasl.enabled.mechanisms}. */
    Map<String, List<String>> saslListeners() {
        Map<String, List<String>> listeners = new LinkedHashMap<>();
        if (client.sasl()) {
            listeners.put(Listener.EXTERNAL, client.mechanisms());
            listeners.put(Listener.NETWORK, client.mechanisms());
        }
        internal.filter(Spec::sasl).ifPresent(spec -> listeners.put(Listener.INTERNAL, spec.mechanisms()));
        extras.forEach((name, spec) -> {
            if (spec.sasl()) {
                listeners.put(name, spec.mechanisms());
            }
        });
        return listeners;
    }

    /** Every SASL mechanism any listener accepts, for {@code sasl.enabled.mechanisms}. */
    List<String> allMechanisms() {
        Set<String> all = new LinkedHashSet<>();
        saslListeners().values().forEach(all::addAll);
        if (interBrokerMechanism != null) {
            all.add(interBrokerMechanism);
        }
        return new ArrayList<>(all);
    }

    /** Whether any listener, or inter-broker traffic, uses {@code mechanism}. */
    public boolean uses(String mechanism) {
        return allMechanisms().contains(mechanism);
    }

    /** Whether any listener is TLS. */
    public boolean anyTls() {
        return isSsl(client.protocol()) || internal.map(spec -> isSsl(spec.protocol())).orElse(false)
            || extras.values().stream().anyMatch(spec -> isSsl(spec.protocol()));
    }

    /** A one-line summary for logs: each listener's protocol and mechanisms, and the inter-broker listener. */
    public String protocolMapForLog() {
        StringBuilder sb = new StringBuilder("client=").append(client.protocol()).append(client.mechanisms());
        sb.append(" INTERNAL=").append(internal.map(spec -> spec.protocol() + "" + spec.mechanisms()).orElse("closed"));
        extras.forEach((name, spec) -> sb.append(' ').append(name).append('=').append(spec.protocol()).append(spec.mechanisms()));
        sb.append(" inter-broker=").append(interBrokerListener);
        if (interBrokerMechanism != null) {
            sb.append('/').append(interBrokerMechanism);
        }
        return sb.toString();
    }

    static boolean isSasl(SecurityProtocol protocol) {
        return protocol == SecurityProtocol.SASL_PLAINTEXT || protocol == SecurityProtocol.SASL_SSL;
    }

    static boolean isSsl(SecurityProtocol protocol) {
        return protocol == SecurityProtocol.SSL || protocol == SecurityProtocol.SASL_SSL;
    }
}
