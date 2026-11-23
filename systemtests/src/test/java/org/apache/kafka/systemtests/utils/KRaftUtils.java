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
package org.apache.kafka.systemtests.utils;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.container.ContainerClusterInstance;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.TreeSet;

/**
 * The metadata log as ducktape's snapshot_test inspects it on a node, and ducktape's
 * {@code clean_node} + {@code start_node}: a node killed, its data wiped and started again, so it
 * has to rebuild its state from the quorum's snapshot.
 */
public final class KRaftUtils {
    private static final Logger LOG = LoggerFactory.getLogger(KRaftUtils.class);
    // The metadata log lives in the first log dir of every node, the runtime sets no metadata.log.dir.
    private static final String METADATA_LOG_DIR = "/var/lib/kafka/data/__cluster_metadata-0";
    private static final String FIRST_SEGMENT = METADATA_LOG_DIR + "/00000000000000000000.log";
    private static final String SNAPSHOT_GLOB = METADATA_LOG_DIR + "/*.checkpoint";
    private static final Duration SNAPSHOT_TIMEOUT = Duration.ofSeconds(100);
    private static final Duration TOPIC_TIMEOUT = Duration.ofSeconds(60);

    private KRaftUtils() {
    }

    /**
     * Waits until every controller has taken a metadata snapshot and deleted the first segment of
     * its metadata log, so that any node loading the log from scratch has to go through the
     * snapshot. Needs a cluster whose metadata log rolls, retains and snapshots quickly, see
     * {@code KRaftST}.
     */
    public static void waitForSnapshotsOnControllers(ClusterInstance cluster) throws InterruptedException {
        for (int controllerId : new TreeSet<>(cluster.controllerIds())) {
            LOG.info("Waiting for a metadata snapshot on controller {}", controllerId);
            WaitUtils.waitFor(() -> !fileExists(cluster, controllerId, FIRST_SEGMENT), SNAPSHOT_TIMEOUT,
                "the first metadata log segment of controller " + controllerId + " to be deleted");
            WaitUtils.waitFor(() -> fileExists(cluster, controllerId, SNAPSHOT_GLOB), SNAPSHOT_TIMEOUT,
                "a metadata snapshot on controller " + controllerId);
        }
    }

    /** ducktape's {@code file_exists}: {@code ls <path>} in the node's container, the path may be a glob. */
    public static boolean fileExists(ClusterInstance cluster, int nodeId, String path) {
        try {
            var result = ((ContainerClusterInstance) cluster).containers().get(nodeId).execInContainer("sh", "-c", "ls " + path);
            return result.getExitCode() == 0 && !result.getStdout().isBlank();
        } catch (Exception e) {
            throw new IllegalStateException("Could not list " + path + " on node " + nodeId, e);
        }
    }

    /**
     * ducktape's {@code clean_node} + {@code start_node}: kills {@code nodeId}, empties its data
     * volume and starts it again, formatted afresh. {@code whileDown} runs in between, for
     * metadata changes the node has to catch up with. A combined node loses its broker data too.
     */
    public static void cleanAndRestartNode(ClusterInstance cluster, int nodeId, EndToEndUtils.ClusterAction whileDown) throws Exception {
        var containerCluster = (ContainerClusterInstance) cluster;
        LOG.info("Killing node {}, wiping its data and starting it again", nodeId);
        if (containerCluster.brokerIds().contains(nodeId)) {
            containerCluster.killBroker(nodeId);
        } else {
            containerCluster.killController(nodeId);
        }
        containerCluster.wipeNodeData(nodeId);
        whileDown.run(cluster);
        containerCluster.startBroker(nodeId);
        if (containerCluster.brokerIds().contains(nodeId)) {
            containerCluster.waitForReadyBrokers();
        }
    }

    /** Creates {@code count} topics named {@code prefix<n>} from {@code from}, with 3 partitions and {@code configs}. */
    public static void createTopics(ClusterInstance cluster, String prefix, int from, int count, short replicationFactor,
                                    Map<String, String> configs) throws Exception {
        try (Admin admin = cluster.admin()) {
            for (int i = from; i < from + count; i++) {
                createTopic(admin, new NewTopic(prefix + i, 3, replicationFactor).configs(configs));
            }
        }
    }

    /**
     * Creates {@code topic} while a controller may be restarting, as these tests do. A create the
     * Admin client retried after a slow first attempt that did go through ends in
     * TopicExistsException, which means the topic is there; and the brokers can be fenced for a
     * few heartbeats while the quorum catches up, which InvalidReplicationFactorException reports,
     * so that is retried until they are back.
     */
    private static void createTopic(Admin admin, NewTopic topic) throws InterruptedException {
        String[] lastError = {"none"};
        try {
            WaitUtils.waitFor(() -> {
                try {
                    admin.createTopics(List.of(topic)).all().get();
                    return true;
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof TopicExistsException) {
                        return true;
                    }
                    if (e.getCause() instanceof InvalidReplicationFactorException) {
                        lastError[0] = e.getCause().getMessage();
                        return false;
                    }
                    throw new IllegalStateException("Could not create topic " + topic.name(), e.getCause());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while creating topic " + topic.name(), e);
                }
            }, TOPIC_TIMEOUT, "topic " + topic.name() + " to be created");
        } catch (AssertionError e) {
            throw new AssertionError(e.getMessage() + "; last error: " + lastError[0], e);
        }
    }
}
