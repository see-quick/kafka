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
import org.apache.kafka.clients.admin.QuorumInfo;
import org.apache.kafka.clients.admin.RaftVoterEndpoint;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.container.ContainerClusterInstance;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/**
 * The KRaft controller quorum as the cluster reports it through {@code describeMetadataQuorum},
 * and stopping its members, so tests can fail over the active controller.
 */
public final class ControllerUtils {
    private static final Duration QUORUM_TIMEOUT = Duration.ofSeconds(60);

    private ControllerUtils() {
    }

    /** The id of the active controller, waiting while an election is in progress. */
    public static int activeController(ClusterInstance cluster) throws InterruptedException {
        int[] leader = {-1};
        WaitUtils.waitFor(() -> {
            leader[0] = quorumInfo(cluster).map(QuorumInfo::leaderId).orElse(-1);
            return leader[0] >= 0;
        }, QUORUM_TIMEOUT, "an active controller");
        return leader[0];
    }

    /** Waits until a controller other than {@code previous} is active. */
    public static int waitForNewActiveController(ClusterInstance cluster, int previous) throws InterruptedException {
        int[] leader = {-1};
        WaitUtils.waitFor(() -> {
            leader[0] = quorumInfo(cluster).map(QuorumInfo::leaderId).orElse(-1);
            return leader[0] >= 0 && leader[0] != previous;
        }, QUORUM_TIMEOUT, "a controller other than " + previous + " to become active");
        return leader[0];
    }

    /** Waits until every voter's log has caught up with the quorum's high watermark. */
    public static void waitForVotersCaughtUp(ClusterInstance cluster) throws InterruptedException {
        WaitUtils.waitFor(() -> quorumInfo(cluster)
                .filter(info -> info.voters().stream().allMatch(voter -> voter.logEndOffset() >= info.highWatermark()))
                .isPresent(),
            QUORUM_TIMEOUT, "every controller to catch up with the metadata log");
    }

    /** The ids of the controllers that are voters of the quorum, as the active controller reports them. */
    public static Set<Integer> voterIds(ClusterInstance cluster) {
        return quorumInfo(cluster).map(info -> info.voters().stream().map(QuorumInfo.ReplicaState::replicaId).collect(Collectors.toSet()))
            .orElse(Set.of());
    }

    /** Waits until the quorum's voters are exactly {@code expected}. */
    public static void waitForVoters(ClusterInstance cluster, Set<Integer> expected) throws InterruptedException {
        WaitUtils.waitFor(() -> voterIds(cluster).equals(expected), QUORUM_TIMEOUT, "the controller quorum's voters to be " + expected);
    }

    /**
     * Waits until the quorum reports exactly this leader, these voters and these observers:
     * ducktape's {@code check_describe_quorum_output} on {@code kafka-metadata-quorum.sh describe
     * --status}. Observers are the broker-only nodes and any controller that is not a voter.
     */
    public static void waitForQuorum(ClusterInstance cluster, int leaderId, Set<Integer> voters, Set<Integer> observers)
            throws InterruptedException {
        String[] seen = {"no quorum info"};
        try {
            WaitUtils.waitFor(() -> {
                Optional<QuorumInfo> info = quorumInfo(cluster);
                if (info.isEmpty()) {
                    return false;
                }
                Set<Integer> currentVoters = ids(info.get().voters());
                Set<Integer> currentObservers = ids(info.get().observers());
                seen[0] = "leader " + info.get().leaderId() + ", voters " + currentVoters + ", observers " + currentObservers;
                return info.get().leaderId() == leaderId && currentVoters.equals(voters) && currentObservers.equals(observers);
            }, QUORUM_TIMEOUT, "quorum leader " + leaderId + ", voters " + voters + ", observers " + observers);
        } catch (IllegalStateException e) {
            throw new IllegalStateException(e.getMessage() + "; last seen " + seen[0], e);
        }
    }

    private static Set<Integer> ids(List<QuorumInfo.ReplicaState> replicas) {
        return replicas.stream().map(QuorumInfo.ReplicaState::replicaId).collect(Collectors.toSet());
    }

    /**
     * Adds controller {@code controllerId}, running as an observer of a dynamic quorum
     * ({@code standalone} or {@code initialControllers} on {@code @ClusterSystemTest}), as a voter: {@code kafka-metadata-quorum.sh
     * add-controller} through the Admin API.
     */
    public static void addController(ClusterInstance cluster, int controllerId) throws InterruptedException {
        Uuid directoryId = replicaDirectory(cluster, controllerId, false);
        String[] address = ((ContainerClusterInstance) cluster).controllerAddress(controllerId).split(":");
        RaftVoterEndpoint endpoint = new RaftVoterEndpoint("CONTROLLER", address[0], Integer.parseInt(address[1]));
        // Retried: the request fails while the quorum has not committed an earlier change yet.
        WaitUtils.waitFor(() -> {
            try (Admin admin = cluster.admin()) {
                admin.addRaftVoter(controllerId, directoryId, Set.of(endpoint)).all().get();
                return true;
            } catch (ExecutionException e) {
                return voterIds(cluster).contains(controllerId);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }, QUORUM_TIMEOUT, "controller " + controllerId + " to be added as a voter");
        WaitUtils.waitFor(() -> voterIds(cluster).contains(controllerId), QUORUM_TIMEOUT, "controller " + controllerId + " to be a voter");
    }

    /** Removes controller {@code controllerId} from the quorum's voters: {@code kafka-metadata-quorum.sh remove-controller}. */
    public static void removeController(ClusterInstance cluster, int controllerId) throws InterruptedException {
        Uuid directoryId = replicaDirectory(cluster, controllerId, true);
        WaitUtils.waitFor(() -> {
            try (Admin admin = cluster.admin()) {
                admin.removeRaftVoter(controllerId, directoryId).all().get();
                return true;
            } catch (ExecutionException e) {
                return !voterIds(cluster).contains(controllerId);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }, QUORUM_TIMEOUT, "controller " + controllerId + " to be removed as a voter");
        WaitUtils.waitFor(() -> !voterIds(cluster).contains(controllerId), QUORUM_TIMEOUT, "controller " + controllerId + " to leave the voters");
    }

    /** The metadata log directory id of a voter or observer, which AddRaftVoter and RemoveRaftVoter name. */
    private static Uuid replicaDirectory(ClusterInstance cluster, int replicaId, boolean voter) throws InterruptedException {
        Uuid[] directory = {null};
        WaitUtils.waitFor(() -> {
            directory[0] = quorumInfo(cluster).flatMap(info -> (voter ? info.voters() : info.observers()).stream()
                .filter(replica -> replica.replicaId() == replicaId).findFirst())
                .map(QuorumInfo.ReplicaState::replicaDirectoryId).orElse(null);
            return directory[0] != null;
        }, QUORUM_TIMEOUT, "controller " + replicaId + " to show up as " + (voter ? "a voter" : "an observer"));
        return directory[0];
    }

    /** Stops a controller cleanly (SIGTERM) or hard (SIGKILL). */
    public static void stopController(ClusterInstance cluster, int controllerId, boolean hard) {
        ContainerClusterInstance containerCluster = (ContainerClusterInstance) cluster;
        if (hard) {
            containerCluster.killController(controllerId);
        } else {
            containerCluster.shutdownController(controllerId);
        }
    }

    /** Starts a controller stopped by {@link #stopController}, and in a combined cluster waits for its broker too. */
    public static void startController(ClusterInstance cluster, int controllerId) throws InterruptedException {
        ContainerClusterInstance containerCluster = (ContainerClusterInstance) cluster;
        containerCluster.startController(controllerId);
        if (containerCluster.brokerIds().contains(controllerId)) {
            containerCluster.waitForReadyBrokers();
        }
    }

    private static Optional<QuorumInfo> quorumInfo(ClusterInstance cluster) {
        try (Admin admin = cluster.admin()) {
            return Optional.of(admin.describeMetadataQuorum().quorumInfo().get());
        } catch (ExecutionException e) {
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
    }
}
