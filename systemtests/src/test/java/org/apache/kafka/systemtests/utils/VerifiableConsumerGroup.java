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
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.systemtests.KafkaVersions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.ContainerLaunchException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * ducktape's {@code VerifiableConsumer} service (tests/kafkatest/services/verifiable_consumer.py):
 * a group of {@code kafka-verifiable-consumer.sh} members, each restartable, whose JSON events are
 * replayed into the same per-member state machine ducktape keeps (Started, Joined, Rebalancing,
 * Dead; assignment, position, committed offsets, rebalance counts), with the same checks: records
 * are only consumed by a joined member from an assigned partition at the expected offset, and no
 * commit runs ahead of the position. A violation fails the next wait.
 *
 * <p>A restarted member is a new container; its events continue the member's state, as a
 * restarted ducktape node keeps its event handler. Members are numbered from 1, and with static
 * membership member {@code i} uses {@code group.instance.id = <group>-instance-<i>}, so two groups
 * of the same size and group id conflict on purpose.
 */
public final class VerifiableConsumerGroup implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(VerifiableConsumerGroup.class);

    public static final String CLASSIC = "classic";
    public static final String CONSUMER = "consumer";
    public static final String COOPERATIVE_STICKY = "org.apache.kafka.clients.consumer.CooperativeStickyAssignor";

    /** ducktape's consumption_timeout_sec: the producer's request timeout plus 5s. */
    public static final Duration CONSUMPTION_TIMEOUT = Duration.ofSeconds(35);
    private static final Duration MEMBERS_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(120);
    private static final Duration STOP_GRACE = Duration.ofSeconds(60);
    private static final int LAUNCH_ATTEMPTS = 3;
    private static final int STALE_CONNECTION_PINGS = 20;

    private enum State { STARTED, JOINED, REBALANCING, DEAD }

    private final ClusterInstance cluster;
    private final String name;
    private final String topic;
    private final String groupId;
    private final String image = KafkaVersions.targetImage();
    private final List<Member> members = new ArrayList<>();
    private final Map<TopicPartition, Long> globalPosition = new HashMap<>();
    private final Map<TopicPartition, Long> globalCommitted = new HashMap<>();

    private String groupProtocol = CLASSIC;
    private String assignmentStrategy = "org.apache.kafka.clients.consumer.RangeAssignor";
    private String remoteAssignor = "range";
    private boolean staticMembership;
    private boolean enableAutocommit;
    private final Map<String, Object> clientConfig = new LinkedHashMap<>();

    /** A group of {@code size} members named {@code <name>-<i>}, not started yet. */
    public VerifiableConsumerGroup(ClusterInstance cluster, String name, int size, String topic, String groupId) {
        this.cluster = cluster;
        this.name = name;
        this.topic = topic;
        this.groupId = groupId;
        IntStream.rangeClosed(1, size).forEach(idx -> members.add(new Member(idx)));
    }

    /** {@code classic} or {@code consumer}. */
    public VerifiableConsumerGroup groupProtocol(String protocol) {
        this.groupProtocol = protocol;
        return this;
    }

    /** The client-side assignor for the classic protocol (default RangeAssignor). */
    public VerifiableConsumerGroup assignmentStrategy(String strategy) {
        this.assignmentStrategy = strategy;
        return this;
    }

    /** The server-side assignor for the consumer protocol (default range). */
    public VerifiableConsumerGroup remoteAssignor(String assignor) {
        this.remoteAssignor = assignor;
        return this;
    }

    public VerifiableConsumerGroup staticMembership(boolean enabled) {
        this.staticMembership = enabled;
        return this;
    }

    public VerifiableConsumerGroup enableAutocommit(boolean enabled) {
        this.enableAutocommit = enabled;
        return this;
    }

    /** A consumer property for every member, e.g. {@code metadata.recovery.strategy=none}. */
    public VerifiableConsumerGroup clientConfig(String key, Object value) {
        clientConfig.put(key, value);
        return this;
    }

    public int size() {
        return members.size();
    }

    /** Starts every member and waits until each reported startup_complete. */
    public void start() throws InterruptedException {
        for (Member member : members) {
            launch(member);
        }
        WaitUtils.waitFor(() -> count(member -> member.handler != null && member.handler.startupComplete) == members.size(),
            STARTUP_TIMEOUT, "every member of " + name + " to start up");
    }

    /** Starts member {@code idx} (from 1), again if it ran before, and waits for its startup_complete. */
    public void startMember(int idx) throws InterruptedException {
        Member member = member(idx);
        launch(member);
        WaitUtils.waitFor(() -> count(m -> m == member && m.handler.startupComplete) == 1, STARTUP_TIMEOUT, "member " + idx + " of " + name + " to start up");
    }

    /**
     * Stops member {@code idx}: SIGTERM and a clean close, or SIGKILL, and waits for the process to
     * exit. ducktape's {@code stop_node}.
     */
    public void stopMember(int idx, boolean clean) {
        Member member = member(idx);
        KafkaClientToolContainer container = member.current();
        if (clean) {
            container.terminate(STOP_GRACE);
        } else {
            container.kill();
        }
        refresh();
        if (!clean) {
            member.handler.shutdown();
        }
    }

    /** Stops every running member cleanly. */
    public void stopAll() {
        for (Member member : members) {
            if (member.current() != null && member.current().isRunning()) {
                stopMember(member.idx, true);
            }
        }
    }

    /** ducktape's rolling_bounce_consumers: one member at a time, keeping the first {@code keepAlive} running. */
    public void rollingBounce(int keepAlive, int bounces, boolean clean) throws InterruptedException {
        for (int bounce = 0; bounce < bounces; bounce++) {
            for (int idx = keepAlive + 1; idx <= members.size(); idx++) {
                stopMember(idx, clean);
                WaitUtils.waitFor(() -> deadMembers() == 1, MEMBERS_TIMEOUT, "the stopped member to be dead");
                startMember(idx);
                awaitAllMembers();
                awaitConsumed(1);
            }
        }
    }

    /** ducktape's bounce_all_consumers: all members but the first {@code keepAlive} down, then all up. */
    public void bounceAll(int keepAlive, int bounces, boolean clean) throws InterruptedException {
        for (int bounce = 0; bounce < bounces; bounce++) {
            for (int idx = keepAlive + 1; idx <= members.size(); idx++) {
                stopMember(idx, clean);
            }
            int stopped = members.size() - keepAlive;
            WaitUtils.waitFor(() -> deadMembers() == stopped, Duration.ofSeconds(10), "the stopped members to be dead");
            for (int idx = keepAlive + 1; idx <= members.size(); idx++) {
                startMember(idx);
            }
            awaitAllMembers();
            awaitConsumed(1);
        }
    }

    /**
     * ducktape's rolling_bounce_brokers: restarts each broker cleanly in turn, waiting after each
     * for every member to be joined again and for consumption to go on.
     */
    public void rollingBounceBrokers(int bounces) throws InterruptedException {
        ContainerClusterInstance containerCluster = (ContainerClusterInstance) cluster;
        for (int bounce = 0; bounce < bounces; bounce++) {
            for (int broker : new TreeSet<>(containerCluster.brokerIds())) {
                containerCluster.shutdownBroker(broker);
                containerCluster.startBroker(broker);
                containerCluster.waitForReadyBrokers();
                awaitAllMembers();
                awaitConsumed(1);
            }
        }
    }

    /** ducktape's await_members: exactly {@code count} members joined. */
    public void awaitMembers(int count) throws InterruptedException {
        WaitUtils.waitFor(() -> joinedMembers() == count, MEMBERS_TIMEOUT, count + " joined members of " + name);
    }

    public void awaitAllMembers() throws InterruptedException {
        awaitMembers(members.size());
    }

    /** ducktape's await_consumed_messages: {@code min} more records consumed than now. */
    public void awaitConsumed(long min) throws InterruptedException {
        long target = totalConsumed() + min;
        WaitUtils.waitFor(() -> totalConsumed() >= target, CONSUMPTION_TIMEOUT, target + " records consumed by " + name);
    }

    /**
     * ducktape's await_all_members_stabilized: the group is STABLE and the members together own
     * every partition of the topic exactly once.
     */
    public void awaitStabilized(int numPartitions, Duration timeout) throws InterruptedException {
        WaitUtils.waitFor(() -> groupState().filter(GroupState.STABLE::equals).isPresent(), timeout, "group " + groupId + " to be STABLE");
        WaitUtils.waitFor(() -> validAssignment(numPartitions), timeout, "a valid assignment of " + numPartitions + " partitions");
    }

    /** Each partition of the topic assigned to exactly one member. */
    public boolean validAssignment(int numPartitions) {
        List<TopicPartition> assigned = currentAssignment().values().stream().flatMap(List::stream).collect(Collectors.toList());
        Set<TopicPartition> all = IntStream.range(0, numPartitions).mapToObj(p -> new TopicPartition(topic, p)).collect(Collectors.toSet());
        return assigned.size() == numPartitions && new HashSet<>(assigned).equals(all);
    }

    /** The group's state as the coordinator reports it, empty while it cannot be described. */
    public Optional<GroupState> groupState() {
        try (Admin admin = cluster.admin()) {
            ConsumerGroupDescription description = admin.describeConsumerGroups(List.of(groupId)).describedGroups().get(groupId).get();
            return Optional.of(description.groupState());
        } catch (ExecutionException e) {
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
    }

    /** Each started member's current assignment, by member index. */
    public synchronized Map<Integer, List<TopicPartition>> currentAssignment() {
        refresh();
        Map<Integer, List<TopicPartition>> assignment = new LinkedHashMap<>();
        for (Member member : members) {
            if (member.handler != null) {
                assignment.put(member.idx, List.copyOf(member.handler.assignment));
            }
        }
        return assignment;
    }

    /** The member index owning {@code tp}, if any. */
    public synchronized Optional<Integer> owner(TopicPartition tp) {
        return currentAssignment().entrySet().stream().filter(e -> e.getValue().contains(tp)).map(Map.Entry::getKey).findFirst();
    }

    /** The next offset to consume of {@code tp} across the group, ducktape's current_position. */
    public synchronized Long position(TopicPartition tp) {
        refresh();
        return globalPosition.get(tp);
    }

    /** The group's last successfully committed offset of {@code tp}, ducktape's last_commit. */
    public synchronized Long lastCommit(TopicPartition tp) {
        refresh();
        return globalCommitted.get(tp);
    }

    public synchronized long totalConsumed() {
        refresh();
        return members.stream().filter(m -> m.handler != null).mapToLong(m -> m.handler.totalConsumed).sum();
    }

    /** The most partitions_assigned callbacks any member saw, ducktape's num_rebalances. */
    public synchronized int numRebalances() {
        refresh();
        return members.stream().filter(m -> m.handler != null).mapToInt(m -> m.handler.assignedCount).max().orElse(0);
    }

    /** The most partitions_revoked callbacks among the first {@code keepAlive} members, ducktape's num_revokes_for_alive. */
    public synchronized int numRevokesForAlive(int keepAlive) {
        refresh();
        return members.stream().filter(m -> m.handler != null && m.idx <= keepAlive).mapToInt(m -> m.handler.revokedCount).max().orElse(0);
    }

    public int joinedMembers() {
        return count(member -> member.handler != null && member.handler.state == State.JOINED);
    }

    public int deadMembers() {
        return count(member -> member.handler != null && member.handler.state == State.DEAD);
    }

    public int shutdownCompleteMembers() {
        return count(member -> member.handler != null && member.handler.shutdownComplete);
    }

    @Override
    public void close() {
        for (Member member : members) {
            member.containers.forEach(KafkaClientToolContainer::close);
        }
    }

    private synchronized int count(Predicate<Member> predicate) {
        refresh();
        return (int) members.stream().filter(predicate).count();
    }

    private Member member(int idx) {
        return members.get(idx - 1);
    }

    /**
     * Starts a new container for {@code member}. A start the container runtime fails to answer
     * (podman's API forwarding on macOS drops requests) is retried with a fresh container.
     */
    private synchronized void launch(Member member) {
        if (member.handler == null) {
            member.handler = newHandler(member.idx);
        }
        member.handler.startupComplete = false;
        member.handler.shutdownComplete = false;
        flushStaleConnections();
        for (int attempt = 1; ; attempt++) {
            KafkaClientToolContainer container = newContainer(member);
            try {
                container.start();
                member.containers.add(container);
                member.processed.add(0);
                return;
            } catch (ContainerLaunchException e) {
                container.close();
                if (attempt == LAUNCH_ATTEMPTS) {
                    throw e;
                }
                LOG.warn("Starting member {} of {} failed (attempt {} of {}), retrying", member.idx, name, attempt, LAUNCH_ATTEMPTS, e);
            }
        }
    }

    /**
     * Pings the container runtime until it answers. After a quiet spell (e.g. waiting on the group
     * through the Admin API only) podman has closed the client's pooled connections, and each
     * request on one of them fails with NoHttpResponseException; a ping per stale connection uses
     * them up before the container create needs one.
     */
    static void flushStaleConnections() {
        for (int ping = 1; ping <= STALE_CONNECTION_PINGS; ping++) {
            try {
                DockerClientFactory.lazyClient().pingCmd().exec();
                return;
            } catch (RuntimeException e) {
                LOG.debug("Container runtime ping {} failed", ping, e);
            }
        }
    }

    private KafkaClientToolContainer newContainer(Member member) {
        KafkaClientToolContainer container = KafkaClientToolContainer.verifiableConsumer(cluster, image,
            name + "-" + member.idx + "-" + member.containers.size(), topic, groupId);
        if (staticMembership) {
            container.withArgs("--group-instance-id", groupId + "-instance-" + member.idx);
        }
        if (CONSUMER.equals(groupProtocol)) {
            container.withArgs("--group-protocol", groupProtocol, "--group-remote-assignor", remoteAssignor);
        } else {
            container.withArgs("--assignment-strategy", assignmentStrategy);
        }
        if (enableAutocommit) {
            container.withArgs("--enable-autocommit");
        }
        clientConfig.forEach(container::withClientConfig);
        return container;
    }

    private Handler newHandler(int idx) {
        if (CONSUMER.equals(groupProtocol)) {
            return new ConsumerProtocolHandler(idx);
        }
        return COOPERATIVE_STICKY.equals(assignmentStrategy) ? new IncrementalHandler(idx) : new Handler(idx);
    }

    /**
     * Replays every event printed since the last call, of all members, in timestamp order, as
     * ducktape's per-node reader threads do as lines arrive.
     */
    private synchronized void refresh() {
        List<Event> pending = new ArrayList<>();
        for (Member member : members) {
            for (int gen = 0; gen < member.containers.size(); gen++) {
                KafkaClientToolContainer container = member.containers.get(gen);
                int done = member.processed.get(gen);
                if (done < 0 || container.getContainerId() == null) {
                    continue;
                }
                boolean running = container.isRunning();
                List<Map<String, Object>> events = container.events();
                for (Map<String, Object> event : events.subList(done, events.size())) {
                    pending.add(new Event(member, event));
                }
                // A container that had exited before its output was read has nothing more to say.
                member.processed.set(gen, running ? events.size() : -1);
            }
        }
        pending.sort(Comparator.comparingLong(Event::timestamp));
        pending.forEach(this::apply);
    }

    @SuppressWarnings("unchecked")
    private void apply(Event e) {
        Handler handler = e.member.handler;
        Map<String, Object> event = e.event;
        switch (String.valueOf(event.get("name"))) {
            case "startup_complete":
                handler.state = State.STARTED;
                handler.startupComplete = true;
                break;
            case "shutdown_complete":
                handler.shutdown();
                handler.shutdownComplete = true;
                break;
            case "partitions_revoked":
                handler.revoked(partitions((List<Map<String, Object>>) event.get("partitions")));
                break;
            case "partitions_assigned":
                handler.assigned(partitions((List<Map<String, Object>>) event.get("partitions")));
                break;
            case "records_consumed":
                handler.consumed(event);
                updateGlobalPosition(e.member.idx, event);
                break;
            case "offsets_committed":
                handler.committed(event);
                updateGlobalCommitted(event);
                break;
            default:
                break;
        }
    }

    @SuppressWarnings("unchecked")
    private void updateGlobalPosition(int idx, Map<String, Object> event) {
        for (Map<String, Object> batch : (List<Map<String, Object>>) event.get("partitions")) {
            TopicPartition tp = partition(batch);
            long minOffset = ((Number) batch.get("minOffset")).longValue();
            Long committed = globalCommitted.get(tp);
            if (committed != null && committed > minOffset) {
                throw new AssertionError("Consumed position " + minOffset + " is behind the current committed offset "
                    + committed + " for partition " + tp);
            }
            Long expected = globalPosition.get(tp);
            if (expected != null && expected != minOffset) {
                LOG.warn("Member {}: expected next consumed offset of {} for partition {}, but instead saw {}", idx, expected, tp, minOffset);
            }
            globalPosition.put(tp, ((Number) batch.get("maxOffset")).longValue() + 1);
        }
    }

    @SuppressWarnings("unchecked")
    private void updateGlobalCommitted(Map<String, Object> event) {
        if (!Boolean.TRUE.equals(event.get("success"))) {
            return;
        }
        for (Map<String, Object> commit : (List<Map<String, Object>>) event.get("offsets")) {
            TopicPartition tp = partition(commit);
            long offset = ((Number) commit.get("offset")).longValue();
            long position = globalPosition.getOrDefault(tp, -1L);
            if (position < offset) {
                throw new AssertionError("Committed offset " + offset + " for partition " + tp + " is ahead of the current position " + position);
            }
            globalCommitted.put(tp, offset);
        }
    }

    private static List<TopicPartition> partitions(List<Map<String, Object>> partitions) {
        return partitions.stream().map(VerifiableConsumerGroup::partition).collect(Collectors.toList());
    }

    private static TopicPartition partition(Map<String, Object> json) {
        return new TopicPartition(String.valueOf(json.get("topic")), ((Number) json.get("partition")).intValue());
    }

    private static final class Member {
        private final int idx;
        private final List<KafkaClientToolContainer> containers = new ArrayList<>();
        /** Events of each container already applied, or -1 once its output is exhausted. */
        private final List<Integer> processed = new ArrayList<>();
        private Handler handler;

        private Member(int idx) {
            this.idx = idx;
        }

        private KafkaClientToolContainer current() {
            return containers.isEmpty() ? null : containers.get(containers.size() - 1);
        }
    }

    private record Event(Member member, Map<String, Object> event) {
        long timestamp() {
            Object ts = event.get("timestamp");
            return ts instanceof Number ? ((Number) ts).longValue() : 0L;
        }
    }

    /** ducktape's ConsumerEventHandler: eager assignment, every rebalance revokes everything. */
    private static class Handler {
        final int idx;
        State state = State.DEAD;
        int revokedCount;
        int assignedCount;
        List<TopicPartition> assignment = new ArrayList<>();
        Map<TopicPartition, Long> position = new HashMap<>();
        long totalConsumed;
        boolean startupComplete;
        boolean shutdownComplete;

        Handler(int idx) {
            this.idx = idx;
        }

        void shutdown() {
            state = State.DEAD;
            assignment = new ArrayList<>();
            position = new HashMap<>();
        }

        void revoked(List<TopicPartition> partitions) {
            revokedCount++;
            state = State.REBALANCING;
            position = new HashMap<>();
        }

        void assigned(List<TopicPartition> partitions) {
            assignedCount++;
            state = State.JOINED;
            assignment = new ArrayList<>(partitions);
        }

        @SuppressWarnings("unchecked")
        void consumed(Map<String, Object> event) {
            if (state != State.JOINED) {
                throw new AssertionError("Member " + idx + " consumed records while not joined (state " + state + ")");
            }
            for (Map<String, Object> batch : (List<Map<String, Object>>) event.get("partitions")) {
                TopicPartition tp = partition(batch);
                long minOffset = ((Number) batch.get("minOffset")).longValue();
                long maxOffset = ((Number) batch.get("maxOffset")).longValue();
                if (!assignment.contains(tp)) {
                    throw new AssertionError("Member " + idx + " consumed records for partition " + tp
                        + " which is not assigned (current assignment: " + assignment + ")");
                }
                Long current = position.get(tp);
                if (current != null && current != minOffset) {
                    throw new AssertionError("Member " + idx + " consumed from an unexpected offset (" + current + ", " + minOffset
                        + ") for partition " + tp);
                }
                position.put(tp, maxOffset + 1);
            }
            totalConsumed += ((Number) event.get("count")).longValue();
        }

        @SuppressWarnings("unchecked")
        void committed(Map<String, Object> event) {
            if (!Boolean.TRUE.equals(event.get("success"))) {
                return;
            }
            for (Map<String, Object> commit : (List<Map<String, Object>>) event.get("offsets")) {
                Object error = commit.get("error");
                if (error != null && !String.valueOf(error).isEmpty()) {
                    continue;
                }
                TopicPartition tp = partition(commit);
                long offset = ((Number) commit.get("offset")).longValue();
                if (!assignment.contains(tp)) {
                    throw new AssertionError("Member " + idx + " committed offsets for partition " + tp
                        + " which is not assigned (current assignment: " + assignment + ")");
                }
                Long current = position.get(tp);
                if (current == null) {
                    throw new AssertionError("Member " + idx + " has no previous position for " + tp + ": " + event);
                }
                if (current < offset) {
                    throw new AssertionError("Member " + idx + " committed offset " + offset
                        + " greater than its current position " + current + " for partition " + tp);
                }
            }
        }
    }

    /** ducktape's IncrementalAssignmentConsumerEventHandler: cooperative rebalancing. */
    private static class IncrementalHandler extends Handler {
        IncrementalHandler(int idx) {
            super(idx);
        }

        @Override
        void revoked(List<TopicPartition> partitions) {
            revokedCount++;
            state = State.REBALANCING;
            position = new HashMap<>();
            for (TopicPartition tp : partitions) {
                if (!assignment.remove(tp)) {
                    throw new AssertionError("Partition " + tp + " cannot be revoked from member " + idx + " as it was not assigned to it");
                }
            }
        }

        @Override
        void assigned(List<TopicPartition> partitions) {
            assignedCount++;
            state = State.JOINED;
            assignment.addAll(partitions);
        }
    }

    /**
     * ducktape's ConsumerProtocolConsumerEventHandler: with the consumer protocol a member keeps
     * consuming while it reconciles, so a revocation does not leave the joined state, and a
     * partition may already be gone when a closing member revokes it.
     */
    private static final class ConsumerProtocolHandler extends IncrementalHandler {
        ConsumerProtocolHandler(int idx) {
            super(idx);
        }

        @Override
        void revoked(List<TopicPartition> partitions) {
            revokedCount++;
            position = new HashMap<>();
            assignment.removeAll(partitions);
        }
    }
}
