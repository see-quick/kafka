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

import com.github.dockerjava.api.command.InspectContainerResponse;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A Kafka container node that injects the correct advertised listeners
 * (with Docker-mapped host port) via a startup script before Kafka starts.
 */
class KafkaNode extends GenericContainer<KafkaNode> {
    private final int nodeId;
    private final KafkaNodeRole role;
    private final Map<String, byte[]> filesToMount;
    // The container-side listeners (INTERNAL, NETWORK, extras) by name, each with the host:port it advertises.
    private Map<String, String> advertised = new LinkedHashMap<>();
    // Set for a dynamic (KIP-853) quorum only.
    private String advertisedController;
    private String formatArgs;

    KafkaNode(DockerImageName image, int nodeId, KafkaNodeRole role, Map<String, byte[]> filesToMount) {
        super(image);
        this.nodeId = nodeId;
        this.role = role;
        this.filesToMount = filesToMount;
    }

    /**
     * Adds a file copied in when the container starts, for material that only exists once the
     * node has been created, such as a keytab from a KDC started just before the cluster.
     */
    void addFileToMount(String containerPath, byte[] content) {
        filesToMount.put(containerPath, content);
    }

    /**
     * The {@code host:port} each container-side listener (INTERNAL, NETWORK, extras) advertises:
     * the node's own alias, or its Toxiproxy route when the cluster injects network faults.
     */
    KafkaNode withAdvertisedAddresses(Map<String, String> advertised) {
        this.advertised = new LinkedHashMap<>(advertised);
        return this;
    }

    /**
     * Joins a dynamic controller quorum: the node advertises its CONTROLLER listener at
     * {@code controllerAddress}, and a controller formats its storage with {@code formatArgs}:
     * {@code --standalone}, {@code --no-initial-controllers} or {@code --initial-controllers <list>}.
     */
    KafkaNode withDynamicQuorum(String controllerAddress, String formatArgs) {
        this.advertisedController = controllerAddress;
        this.formatArgs = formatArgs;
        return this;
    }

    /**
     * The image's run script, with its storage format replaced. The image formats with static
     * voters only (KafkaDockerWrapper), and with controller.quorum.bootstrap.servers that format
     * refuses a controller: it needs --standalone, --no-initial-controllers or --initial-controllers,
     * which images without STORAGE_FORMAT_ARGS cannot pass. So the wrapper still turns the KAFKA_* environment into server.properties, its format
     * refusal is tolerated, and kafka-storage.sh formats with the flag before the server starts.
     */
    private String dynamicQuorumLaunch() {
        return ". /etc/kafka/docker/bash-config\n"
            + ". /etc/kafka/docker/configureDefaults\n"
            + ". /etc/kafka/docker/configure\n"
            // A dynamic voter is reached at the address it advertises. The image's configure step
            // rejects KAFKA_ADVERTISED_LISTENERS on a controller-only node, so it is set after it.
            + (role.isBroker() ? "" : "export " + KafkaEnvVars.ADVERTISED_LISTENERS + "='" + Listener.CONTROLLER + "://"
                + advertisedController + "'\n")
            + "setup=$(/opt/kafka/bin/kafka-run-class.sh kafka.docker.KafkaDockerWrapper setup"
            + " --default-configs-dir /etc/kafka/docker --mounted-configs-dir /mnt/shared/config"
            + " --final-configs-dir /opt/kafka/config 2>&1) || echo \"$setup\" | grep -q -e 'static voters' -e 'controller.quorum.voters is not set' -e 'already formatted'"
            + " || { echo \"$setup\"; exit 1; }\n"
            + "/opt/kafka/bin/kafka-storage.sh format --cluster-id \"$CLUSTER_ID\" -c /opt/kafka/config/server.properties"
            + " --ignore-formatted " + formatArgs + "\n"
            + "exec /opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/server.properties\n";
    }

    /**
     * Binds {@code containerPort} to a fixed {@code hostPort} instead of letting the runtime pick an
     * ephemeral one. Docker allocates ephemeral host ports on every {@code start}, so a broker that
     * is stopped and started again (see {@code KafkaContainerCluster#startBroker}) would come back on
     * a different port than the one baked into its advertised listeners and than the one
     * {@link #getMappedPort(int)} still reports. A fixed binding survives the restart on every runtime.
     */
    KafkaNode withFixedPort(int hostPort, int containerPort) {
        addFixedExposedPort(hostPort, containerPort);
        return this;
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o);
    }

    @Override
    public int hashCode() {
        return super.hashCode();
    }

    @Override
    protected void containerIsStarting(InspectContainerResponse containerInfo) {
        super.containerIsStarting(containerInfo);

        // Copied here, rather than via withCopyToContainer() at container-creation time, so
        // these files are guaranteed to land before the STARTER_SCRIPT below unblocks the
        // container's polling entrypoint (see KafkaContainerCluster for why the ordering matters
        // on some container runtimes).
        for (Map.Entry<String, byte[]> file : filesToMount.entrySet()) {
            copyFileToContainer(Transferable.of(file.getValue(), 0644), file.getKey());
        }

        StringBuilder script = new StringBuilder("#!/bin/bash\n");
        if (role.isBroker()) {
            // The fixed binding from withFixedPort, so the value written here stays valid across
            // stop/start cycles of this container.
            int mappedPort = this.getMappedPort(KafkaContainerCluster.KAFKA_PORT);
            script.append("export ")
                .append(KafkaEnvVars.ADVERTISED_LISTENERS)
                .append("='").append(Listener.EXTERNAL).append("://localhost:")
                .append(mappedPort);
            advertised.forEach((listener, address) -> script.append(",").append(listener).append("://").append(address));
            if (advertisedController != null && role.isController()) {
                script.append(",").append(Listener.CONTROLLER).append("://").append(advertisedController);
            }
            script.append("'\n");
        }
        if (advertisedController != null && role.isController()) {
            script.append(dynamicQuorumLaunch());
        } else {
            script.append("exec /etc/kafka/docker/run\n");
        }
        copyFileToContainer(
            Transferable.of(script.toString().getBytes(StandardCharsets.UTF_8), 0777),
            KafkaContainerCluster.STARTER_SCRIPT);
    }
}
