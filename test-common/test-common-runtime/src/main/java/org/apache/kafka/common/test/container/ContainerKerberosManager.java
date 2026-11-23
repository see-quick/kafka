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

import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.utils.Utils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.images.builder.Transferable;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A Kerberos KDC for a container cluster whose brokers use SASL/GSSAPI, the container counterpart
 * of ducktape's {@code MiniKdc} service.
 *
 * <h2>How ducktape does it</h2>
 * In {@code tests/kafkatest/services/security/}:
 * <ul>
 *   <li>{@code minikdc.py} starts Kafka's own test KDC, {@code org.apache.kafka.security.minikdc.MiniKdc}
 *       from the {@code server} test fixtures (ApacheDS inside), on a node of its own, with the dev
 *       branch's jars whatever Kafka version is under test. It creates the principals
 *       {@code client} and {@code kafka/<hostname>} for every broker node, all into one keytab.</li>
 *   <li>That keytab and MiniKdc's krb5.conf (TCP only via {@code udp_preference_limit = 1},
 *       {@code aes128-cts-hmac-sha1-96}) are copied to {@code /mnt/security/} on every node.</li>
 *   <li>{@code security_config.py} and {@code templates/jaas.conf} give each broker a static JAAS
 *       file whose {@code KafkaServer} section logs in as {@code kafka/<its hostname>@EXAMPLE.COM}
 *       from that keytab, and every client a {@code KafkaClient} section logging in as
 *       {@code client@EXAMPLE.COM}. Both are passed with
 *       {@code KAFKA_OPTS="-Djava.security.auth.login.config=... -Djava.security.krb5.conf=..."}.</li>
 *   <li>Brokers set {@code sasl.kerberos.service.name=kafka}, and
 *       {@code sasl.mechanism.inter.broker.protocol=GSSAPI} with the inter-broker protocol equal to
 *       the client one, so brokers authenticate to each other as {@code kafka/<hostname>} too.</li>
 * </ul>
 *
 * <h2>What is the same here</h2>
 * The realm ({@code EXAMPLE.COM}), the principals, service name {@code kafka} and client principal
 * {@code client}, a KDC in a container of its own on the cluster's network, and TCP-only Kerberos.
 * A test opts into inter-broker GSSAPI the way ducktape's {@code interbroker_security_protocol}
 * does, by pointing {@code inter.broker.listener.name} at the NETWORK listener
 * ({@link ContainerClusterInstance#NETWORK_LISTENER}) with
 * {@code sasl.mechanism.inter.broker.protocol=GSSAPI}.
 *
 * <h2>What differs, and why</h2>
 * <ul>
 *   <li><b>The KDC is MIT Kerberos ({@code krb5kdc}), not MiniKdc,</b> so that the same tests run
 *       on FIPS hosts. A system FIPS crypto policy permits only the RFC 8009 encryption types
 *       ({@code aes256-cts-hmac-sha384-192}, {@code aes128-cts-hmac-sha256-128}), and a KDC that
 *       cannot issue them is useless there. The alternatives, checked 2026-09:
 *       <ul>
 *         <li>MiniKdc / ApacheDS 2.0.0-M24: issues only {@code aes*-cts-hmac-sha1-96}, and cannot
 *             even start in FIPS mode, since it bootstraps a 512-bit RSA key pair for its own LDAP
 *             TLS ({@code TlsKeyGenerator.KEY_SIZE}), which a FIPS provider rejects.</li>
 *         <li>Apache Kerby 2.1.2 (latest): pure Java and would drop into a classpath like MiniKdc,
 *             but has no RFC 8009 support at all; its crypto handlers stop at
 *             {@code aes*-cts-hmac-sha1-96}, Camellia, DES/3DES and RC4.</li>
 *         <li>MIT on a minimal enterprise JDK image: its package repositories may not carry {@code krb5-server}.</li>
 *       </ul>
 *       So the KDC runs on Alpine ({@link #KDC_BASE_IMAGE}), which is test infrastructure rather
 *       than the system under test and therefore need not match its base image or be FIPS itself. It issues both
 *       the RFC 8009 and the {@code *-sha1-96} types, so one KDC serves both tiers.</li>
 *   <li><b>On a FIPS host, Kafka's JVMs use MIT's GSS-API instead of the JDK's.</b> An
 *       OpenJDK in system FIPS mode drops the {@code SunJGSS}, {@code SunSASL} and {@code JdkSASL}
 *       providers and offers no AES/CTS, so pure-Java Kerberos cannot work there. The image ships
 *       MIT's {@code libgssapi_krb5}, which does its crypto through the system's FIPS-validated
 *       library: {@code -Dsun.security.jgss.native=true} switches to it, {@code JdkSASL} (the SASL
 *       GSSAPI mechanism, no crypto of its own) is added back to the FIPS provider list, and the
 *       JAAS logins only load keys ({@code isInitiator=false}) while MIT obtains tickets from the
 *       keytabs named in {@code KRB5_KTNAME} and {@code KRB5_CLIENT_KTNAME}. Ducktape has no
 *       FIPS equivalent.</li>
 *   <li>A ducktape client reaches every broker by one hostname. Here containers dial
 *       {@code kafka-<id>} on the NETWORK listener while the test JVM dials {@code localhost} on the
 *       EXTERNAL one, and Kerberos asks for a service ticket for the name dialed. So each broker
 *       accepts as {@code kafka/kafka-<id>} on NETWORK and as {@code kafka/localhost} on EXTERNAL,
 *       one JAAS entry per listener ({@code listener.name.<listener>.gssapi.sasl.jaas.config})
 *       instead of a static {@code KafkaServer} section.</li>
 *   <li>krb5.conf also sets {@code dns_canonicalize_hostname = false}, {@code rdns = false} and,
 *       for MIT, {@code qualify_shortname = ""}: container runtimes resolve and qualify
 *       {@code kafka-<id>} to names like {@code kafka-0.dns.podman}, which would otherwise replace
 *       the principal's host part.</li>
 *   <li>Containers find the KDC as {@code kdc} on the cluster network, the test JVM through its
 *       mapped port on 127.0.0.1, so there are two krb5.conf files that differ in that line only.</li>
 * </ul>
 */
public final class ContainerKerberosManager implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ContainerKerberosManager.class);

    public static final String REALM = "EXAMPLE.COM";
    public static final String SERVICE_NAME = "kafka";
    public static final String CLIENT_PRINCIPAL = "client@" + REALM;

    /**
     * The KDC image's base; the image itself is this plus MIT's {@code krb5-server}, built once.
     * Docker's official Alpine through AWS's public mirror of Docker Hub official images (same
     * digest), because CI agents build it afresh on every run and hit Docker Hub's anonymous pull
     * limit (429 Too Many Requests).
     */
    static final String KDC_BASE_IMAGE = "public.ecr.aws/docker/library/alpine:3.22";

    /** Where brokers find their Kerberos files, copied in as each one starts. */
    static final String BROKER_KEYTAB = ContainerSslManager.SECRETS_DIR + "/kafka.keytab";
    static final String BROKER_KRB5_CONF = ContainerSslManager.SECRETS_DIR + "/krb5.conf";
    private static final String BROKER_JAVA_SECURITY = ContainerSslManager.SECRETS_DIR + "/kerberos-fips.security";
    // Container clients get theirs before they start, and the image declares SECRETS_DIR a
    // VOLUME, which would hide files copied there by then.
    private static final String CLIENT_KEYTAB = "/tmp/kafka-client.keytab";
    private static final String CLIENT_KRB5_CONF = "/tmp/krb5.conf";
    private static final String CLIENT_JAVA_SECURITY = "/tmp/kerberos-fips.security";

    private static final String PROC_FIPS_ENABLED = "/proc/sys/crypto/fips_enabled";
    // Appended after the providers the JDK's FIPS mode keeps (seven of them), see nativeGss().
    private static final String FIPS_JAVA_SECURITY = "fips.provider.8=JdkSASL\n";

    private static final String KDC_ALIAS = "kdc";
    private static final int KDC_PORT = 88;
    private static final String KDC_SERVICE_KEYTAB = "/tmp/kafka.keytab";
    private static final String KDC_CLIENT_KEYTAB = "/tmp/client.keytab";
    private static final String KDC_READY = "Kerberos KDC ready";
    private static final String ENCTYPES = "aes256-cts-hmac-sha384-192 aes128-cts-hmac-sha256-128 "
        + "aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96";
    private static final Duration STARTUP_TIMEOUT = Duration.ofMinutes(2);

    private final GenericContainer<?> kdc;
    private final List<String> servicePrincipals = new ArrayList<>();
    private final Map<String, byte[]> initiatorKeytabs = new HashMap<>();
    private byte[] serviceKeytab;
    private byte[] clientKeytab;
    private File hostKeytab;
    private File hostKrb5Conf;

    /**
     * @param network     the cluster's network, which the KDC joins as {@code kdc}
     * @param clusterId   the cluster's instance id, for the companion label
     * @param brokerHosts every host name a client dials a broker by, e.g. {@code kafka-0} and
     *                    {@code localhost}; each gets a {@code kafka/<host>} principal
     */
    @SuppressWarnings("resource")
    ContainerKerberosManager(Network network, String clusterId, String... brokerHosts) {
        for (String host : brokerHosts) {
            servicePrincipals.add(SERVICE_NAME + "/" + host);
        }
        this.kdc = new GenericContainer<>(new ImageFromDockerfile("kafka-systemtest-kdc", false)
                .withDockerfileFromBuilder(builder -> builder
                    .from(KDC_BASE_IMAGE)
                    .run("apk add --no-cache krb5-server krb5")
                    .build()))
            .withNetwork(network)
            .withNetworkAliases(KDC_ALIAS)
            .withLabel(KafkaContainerCluster.COMPANION_LABEL, clusterId)
            .withCreateContainerCmdModifier(ContainerUtils::logToFile)
            .withExposedPorts(KDC_PORT)
            .withCopyToContainer(Transferable.of(kdcKrb5Conf()), "/etc/krb5.conf")
            .withCopyToContainer(Transferable.of(kdcScript(servicePrincipals), 0755), "/kdc.sh")
            .withCommand("/kdc.sh")
            // podman closes idle API connections; the first create after a quiet spell can get no response.
            .withStartupAttempts(3)
            .withLogConsumer(ContainerLogs.toLogger("kdc-container", "kdc"))
            .waitingFor(Wait.forLogMessage("(?s).*" + KDC_READY + ".*", 1).withStartupTimeout(STARTUP_TIMEOUT));
    }

    /**
     * Whether Kafka's JVMs must use MIT's GSS-API rather than the JDK's, i.e. whether they run in
     * FIPS mode. Containers share the host's kernel, so its FIPS flag is theirs.
     */
    static boolean nativeGss() {
        try {
            return "1".equals(Files.readString(Path.of(PROC_FIPS_ENABLED)).trim());
        } catch (IOException | RuntimeException e) {
            return false;
        }
    }

    /** A file the KDC wrote, retried like the runtime's other Docker calls. */
    private byte[] readFromKdc(String path) {
        byte[][] content = new byte[1][];
        ContainerUtils.retryOnDockerFailure(() -> content[0] = kdc.copyFileFromContainer(path, in -> in.readAllBytes()),
            "read " + path + " from the KDC");
        return content[0];
    }

    /**
     * Starts the KDC and reads back the keytabs it wrote, then points this JVM's Kerberos at it for
     * the test's own clients. Must run before the brokers start, since they log in at start-up.
     */
    void start() {
        LOG.info("Starting the Kerberos KDC for realm {} (native GSS in Kafka's JVMs: {})", REALM, nativeGss());
        kdc.start();
        serviceKeytab = readFromKdc(KDC_SERVICE_KEYTAB);
        clientKeytab = readFromKdc(KDC_CLIENT_KEYTAB);
        for (String principal : servicePrincipals) {
            initiatorKeytabs.put(principal, readFromKdc(kdcInitiatorKeytab(principal)));
        }
        try {
            hostKeytab = Files.createTempFile("kafka-client", ".keytab").toFile();
            Files.write(hostKeytab.toPath(), clientKeytab);
            hostKrb5Conf = Files.createTempFile("krb5", ".conf").toFile();
            Files.writeString(hostKrb5Conf.toPath(), krb5Conf("127.0.0.1:" + kdc.getMappedPort(KDC_PORT)));
        } catch (IOException e) {
            throw new RuntimeException("Failed to write the test JVM's Kerberos files", e);
        }
        // Process-wide, like ducktape's -Djava.security.krb5.conf; the client JAAS entry below sets
        // refreshKrb5Config=true so a previous test's KDC is not kept cached.
        System.setProperty("java.security.krb5.conf", hostKrb5Conf.getAbsolutePath());
    }

    /** The files every broker gets: service keytab, krb5.conf, and the FIPS provider override. */
    Map<String, byte[]> brokerFiles() {
        requireStarted();
        Map<String, byte[]> files = new HashMap<>();
        files.put(BROKER_KEYTAB, serviceKeytab);
        files.put(BROKER_KRB5_CONF, krb5Conf(KDC_ALIAS + ":" + KDC_PORT).getBytes(StandardCharsets.UTF_8));
        files.put(BROKER_JAVA_SECURITY, FIPS_JAVA_SECURITY.getBytes(StandardCharsets.UTF_8));
        // Every node gets every node's initiator keytab; each picks its own through brokerNodeEnv.
        initiatorKeytabs.forEach((principal, keytab) -> files.put(brokerInitiatorKeytab(principal), keytab));
        return files;
    }

    /** The files a container client gets, see {@link #containerClientSaslConfig()}. */
    Map<String, byte[]> containerClientFiles() {
        requireStarted();
        return Map.of(
            CLIENT_KEYTAB, clientKeytab,
            CLIENT_KRB5_CONF, krb5Conf(KDC_ALIAS + ":" + KDC_PORT).getBytes(StandardCharsets.UTF_8),
            CLIENT_JAVA_SECURITY, FIPS_JAVA_SECURITY.getBytes(StandardCharsets.UTF_8));
    }

    private void requireStarted() {
        if (serviceKeytab == null) {
            throw new IllegalStateException("The KDC has not been started");
        }
    }

    /** The environment a broker's JVM needs to find the KDC and its keytab. */
    static Map<String, String> brokerEnv() {
        return jvmEnv(BROKER_KRB5_CONF, BROKER_JAVA_SECURITY, BROKER_KEYTAB);
    }

    /** The environment a container client's JVM needs to find the KDC and its keytab. */
    static Map<String, String> containerClientEnv() {
        return jvmEnv(CLIENT_KRB5_CONF, CLIENT_JAVA_SECURITY, CLIENT_KEYTAB);
    }

    private static Map<String, String> jvmEnv(String krb5Conf, String javaSecurity, String keytab) {
        if (!nativeGss()) {
            return Map.of("KAFKA_OPTS", "-Djava.security.krb5.conf=" + krb5Conf);
        }
        Map<String, String> env = new HashMap<>();
        env.put("KAFKA_OPTS", String.join(" ",
            "-Djava.security.krb5.conf=" + krb5Conf,
            "-Dsun.security.jgss.native=true",
            // Let MIT acquire credentials itself instead of requiring them in the JAAS Subject.
            "-Djavax.security.auth.useSubjectCredsOnly=false",
            "-Djava.security.properties=" + javaSecurity));
        env.put("KRB5_CONFIG", krb5Conf);
        // Acceptor keys for a broker, and initiator keys (MIT fetches the ticket) for a client. A
        // broker's own initiator keytab is per node, see brokerNodeEnv.
        env.put("KRB5_KTNAME", keytab);
        env.put("KRB5_CLIENT_KTNAME", keytab);
        return env;
    }

    /**
     * The per-node part of a broker's environment: with native GSS, MIT initiates inter-broker
     * connections as the first principal in {@code KRB5_CLIENT_KTNAME}, so each broker points it
     * at a keytab holding only {@code kafka/<its host>}, as ducktape's brokers log in as
     * {@code kafka/<hostname>}. Empty with the JDK's Kerberos, which uses the JAAS principal.
     */
    static Map<String, String> brokerNodeEnv(String host) {
        return nativeGss()
            ? Map.of("KRB5_CLIENT_KTNAME", brokerInitiatorKeytab(SERVICE_NAME + "/" + host))
            : Map.of();
    }

    private static String brokerInitiatorKeytab(String principal) {
        return ContainerSslManager.SECRETS_DIR + "/" + principal.replace('/', '-') + ".initiator.keytab";
    }

    private static String kdcInitiatorKeytab(String principal) {
        return "/tmp/" + principal.replace('/', '-') + ".initiator.keytab";
    }

    /** A broker's GSSAPI login on one listener, accepting as {@code kafka/<host>}. */
    static String brokerJaasConfig(String host) {
        return jaasConfig(BROKER_KEYTAB, SERVICE_NAME + "/" + host + "@" + REALM, nativeGss());
    }

    /**
     * Client configuration for the test JVM, logging in as {@link #CLIENT_PRINCIPAL} with the JDK's
     * own Kerberos. A FIPS test JVM would need the native setup too; not wired yet.
     */
    Map<String, Object> hostClientSaslConfig() {
        if (hostKeytab == null) {
            throw new IllegalStateException("The KDC has not been started");
        }
        return Map.of(
            SaslConfigs.SASL_KERBEROS_SERVICE_NAME, SERVICE_NAME,
            SaslConfigs.SASL_JAAS_CONFIG, jaasConfig(hostKeytab.getAbsolutePath(), CLIENT_PRINCIPAL, false));
    }

    /** Client configuration for a JVM in a container that got {@link #containerClientFiles()}. */
    static Map<String, String> containerClientSaslConfig() {
        return Map.of(
            SaslConfigs.SASL_KERBEROS_SERVICE_NAME, SERVICE_NAME,
            SaslConfigs.SASL_JAAS_CONFIG, jaasConfig(CLIENT_KEYTAB, CLIENT_PRINCIPAL, nativeGss()));
    }

    /**
     * With native GSS the JDK's Krb5LoginModule must not request a ticket itself, which needs the
     * AES/CTS the FIPS JDK lacks; {@code isInitiator=false} makes it only load the keys and
     * principal Kafka reads from the Subject.
     */
    private static String jaasConfig(String keytabPath, String principal, boolean keysOnly) {
        return "com.sun.security.auth.module.Krb5LoginModule required doNotPrompt=true useKeyTab=true storeKey=true "
            + "refreshKrb5Config=true" + (keysOnly ? " isInitiator=false" : "")
            + " keyTab=\"" + keytabPath + "\" principal=\"" + principal + "\";";
    }

    private static String krb5Conf(String kdcAddress) {
        return String.join("\n",
            "[libdefaults]",
            "    default_realm = " + REALM,
            "    udp_preference_limit = 1",
            "    dns_canonicalize_hostname = false",
            "    rdns = false",
            // MIT only (Java ignores it): since 1.18 a dotless host name such as kafka-0 or
            // localhost gets the first DNS search domain appended (kafka-0.dns.podman), which no
            // keytab entry matches. Only matters with native GSS.
            "    qualify_shortname = \"\"",
            "    permitted_enctypes = " + ENCTYPES,
            "",
            "[realms]",
            "    " + REALM + " = {",
            "        kdc = " + kdcAddress,
            "    }",
            "");
    }

    private static String kdcKrb5Conf() {
        return String.join("\n",
            "[libdefaults]",
            "    default_realm = " + REALM,
            "",
            "[realms]",
            "    " + REALM + " = {",
            "        kdc = localhost:" + KDC_PORT,
            "        database_name = /var/lib/krb5kdc/principal",
            "        key_stash_file = /var/lib/krb5kdc/stash",
            "        supported_enctypes = " + ENCTYPES.replace(" ", ":normal ") + ":normal",
            "    }",
            "",
            "[kdcdefaults]",
            "    kdc_tcp_listen = " + KDC_PORT,
            "",
            "[logging]",
            "    kdc = STDERR",
            "");
    }

    /** Creates the realm, the principals and both keytabs, then runs the KDC in the foreground. */
    private static String kdcScript(List<String> servicePrincipals) {
        StringBuilder script = new StringBuilder("#!/bin/sh\nset -e\n")
            .append("export KRB5_KDC_PROFILE=/etc/krb5.conf\n")
            .append("mkdir -p /var/lib/krb5kdc\n")
            .append("kdb5_util create -s -r ").append(REALM).append(" -P container-test-master >/dev/null\n")
            .append("kadmin.local -q 'addprinc -randkey client' >/dev/null\n")
            .append("kadmin.local -q 'ktadd -k ").append(KDC_CLIENT_KEYTAB).append(" client' >/dev/null\n");
        for (String principal : servicePrincipals) {
            script.append("kadmin.local -q 'addprinc -randkey ").append(principal).append("' >/dev/null\n")
                .append("kadmin.local -q 'ktadd -k ").append(KDC_SERVICE_KEYTAB).append(' ').append(principal).append("' >/dev/null\n")
                // A second copy of the same keys; without -norandkey ktadd would rotate them.
                .append("kadmin.local -q 'ktadd -norandkey -k ").append(kdcInitiatorKeytab(principal)).append(' ')
                .append(principal).append("' >/dev/null\n");
        }
        return script.append("chmod 644 /tmp/*.keytab\n")
            // Announce readiness only once the KDC accepts connections.
            .append("krb5kdc -n &\n")
            .append("kdc=$!\n")
            .append("until nc -z localhost ").append(KDC_PORT).append("; do sleep 0.1; done\n")
            .append("echo '").append(KDC_READY).append("'\n")
            .append("wait $kdc\n")
            .toString();
    }

    @Override
    public void close() {
        try {
            kdc.stop();
        } catch (RuntimeException e) {
            LOG.warn("Failed to stop the KDC", e);
        }
        for (File file : new File[] {hostKeytab, hostKrb5Conf}) {
            if (file != null) {
                try {
                    Utils.delete(file);
                } catch (IOException e) {
                    LOG.warn("Failed to delete {}", file, e);
                }
            }
        }
    }
}
