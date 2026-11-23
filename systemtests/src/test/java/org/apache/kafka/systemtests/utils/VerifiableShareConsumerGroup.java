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
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.systemtests.KafkaVersions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.ContainerLaunchException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.function.Predicate;
import java.util.stream.IntStream;

/**
 * ducktape's {@code VerifiableShareConsumer} service
 * (tests/kafkatest/services/verifiable_share_consumer.py): a share group of
 * {@code kafka-verifiable-share-consumer.sh} members, each restartable, whose JSON events are
 * tallied as they are printed into the same counts ducktape keeps: records consumed and
 * acknowledged per member and in total, and the distinct records consumed and acknowledged, by
 * topic, partition and offset. A share group hands a record to another member when its
 * acquisition lock runs out, so totals count redeliveries and the distinct counts do not.
 *
 * <p>Members are numbered from 1. A restarted member is a new container whose counts continue the
 * member's, as a restarted ducktape node keeps its event handler. A member is alive from its
 * {@code startup_complete} until its {@code shutdown_complete}, or until it is killed.
 */
public final class VerifiableShareConsumerGroup implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(VerifiableShareConsumerGroup.class);

    /** ducktape's default_timeout_sec for every wait in share_consumer_test.py. */
    public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(600);
    private static final Duration STOP_GRACE = Duration.ofSeconds(60);
    private static final Duration OFFSET_RESET_TIMEOUT = Duration.ofSeconds(20);
    private static final int LAUNCH_ATTEMPTS = 3;

    private final ClusterInstance cluster;
    private final String name;
    private final String topic;
    private final String groupId;
    private final String image = KafkaVersions.targetImage();
    private final List<Member> members = new ArrayList<>();
    private final Map<TopicPartition, BitSet> consumedOffsets = new HashMap<>();
    private final Map<TopicPartition, BitSet> acknowledgedOffsets = new HashMap<>();
    private String acknowledgementMode = "auto";
    private List<String> ackPattern = List.of();
    private long totalAccepted;
    private long totalReleased;
    private long totalRejected;
    private long totalConsumed;
    private long totalAcknowledged;
    private long totalAcknowledgeFailed;
    private long uniqueConsumed;
    private long uniqueAcknowledged;

    /** A share group of {@code size} members named {@code <name>-<i>}, not started yet. */
    public VerifiableShareConsumerGroup(ClusterInstance cluster, String name, int size, String topic, String groupId) {
        this.cluster = cluster;
        this.name = name;
        this.topic = topic;
        this.groupId = groupId;
        IntStream.rangeClosed(1, size).forEach(idx -> members.add(new Member(idx)));
    }

    /** {@code auto} (implicit), {@code sync} or {@code async} acknowledgement. */
    public VerifiableShareConsumerGroup acknowledgementMode(String mode) {
        this.acknowledgementMode = mode;
        return this;
    }

    /**
     * Acknowledgement types cycled per record by its offset ({@code offset % pattern length}), e.g.
     * {@code reject, release, accept}; needs {@code sync} or {@code async} acknowledgement. The
     * {@code --ack-pattern} option and the per-type counts exist only in tools from 4.4 on.
     */
    public VerifiableShareConsumerGroup ackPattern(String... types) {
        this.ackPattern = List.of(types);
        return this;
    }

    public int size() {
        return members.size();
    }

    /**
     * Sets the group's {@code share.auto.offset.reset} to {@code earliest}, retrying until the
     * broker takes it, as ducktape's set_share_group_offset_reset_strategy does before a test
     * starts its share consumers.
     */
    public static void setOffsetResetEarliest(ClusterInstance cluster, String groupId) throws InterruptedException {
        ConfigResource group = new ConfigResource(ConfigResource.Type.GROUP, groupId);
        AlterConfigOp set = new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"), AlterConfigOp.OpType.SET);
        WaitUtils.waitFor(() -> {
            try (Admin admin = cluster.admin()) {
                admin.incrementalAlterConfigs(Map.of(group, List.of(set))).all().get();
                return true;
            } catch (ExecutionException e) {
                LOG.debug("Setting share.auto.offset.reset of group {} failed, retrying", groupId, e);
                return false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }, OFFSET_RESET_TIMEOUT, "share.auto.offset.reset of group " + groupId + " to be set to earliest");
    }

    /** Starts every member. */
    public void start() {
        members.forEach(this::launch);
    }

    /** Starts member {@code idx} (from 1), again if it ran before. */
    public void startMember(int idx) {
        launch(member(idx));
    }

    /** Stops member {@code idx}: SIGTERM and a clean close, or SIGKILL, and waits for the process to exit. */
    public void stopMember(int idx, boolean clean) {
        killMember(idx, clean);
        KafkaClientToolContainer container = member(idx).current();
        if (clean && container != null) {
            container.terminate(STOP_GRACE);
        }
    }

    /**
     * Signals member {@code idx} with SIGTERM or SIGKILL, ducktape's {@code kill_node}. A killed
     * member counts as dead at once, a terminated one once it reports {@code shutdown_complete}.
     */
    public void killMember(int idx, boolean clean) {
        // The events stream in, so a test can go a long time without a runtime call, after which
        // podman has closed the pooled connections; see VerifiableConsumerGroup.flushStaleConnections.
        VerifiableConsumerGroup.flushStaleConnections();
        Member member = member(idx);
        KafkaClientToolContainer container = member.current();
        if (container == null) {
            return;
        }
        if (clean) {
            container.getDockerClient().killContainerCmd(container.getContainerId()).withSignal("TERM").exec();
        } else {
            container.kill();
            synchronized (this) {
                member.alive = false;
            }
        }
    }

    /** Stops every member cleanly. */
    public void stopAll() {
        VerifiableConsumerGroup.flushStaleConnections();
        for (Member member : members) {
            if (member.current() != null && member.current().isRunning()) {
                stopMember(member.idx, true);
            }
        }
    }

    /** ducktape's rolling_bounce_share_consumers: one member at a time, each consuming again before the next. */
    public void rollingBounce(int bounces, boolean clean, Duration timeout) throws InterruptedException {
        for (int bounce = 0; bounce < bounces; bounce++) {
            for (Member member : members) {
                stopMember(member.idx, clean);
                WaitUtils.waitFor(() -> deadMembers() == 1, timeout, "the stopped share consumer to be dead");
                startMember(member.idx);
                awaitMembers(members.size(), timeout);
                awaitConsumedBy(member.idx, 1, timeout);
            }
        }
    }

    /** ducktape's bounce_all_share_consumers: all members down, then up one by one, each consuming again. */
    public void bounceAll(int bounces, boolean clean, Duration timeout) throws InterruptedException {
        for (int bounce = 0; bounce < bounces; bounce++) {
            for (Member member : members) {
                stopMember(member.idx, clean);
            }
            WaitUtils.waitFor(() -> deadMembers() == members.size(), timeout, "every share consumer to be dead");
            int alive = 0;
            for (Member member : members) {
                startMember(member.idx);
                alive++;
                awaitMembers(alive, timeout);
                awaitConsumedBy(member.idx, 1, timeout);
            }
        }
    }

    /** ducktape's fail_share_consumers: kills the first {@code count} members, cleanly or not, without restarting them. */
    public void failMembers(int count, boolean clean, Duration timeout) throws InterruptedException {
        for (int idx = 1; idx <= count; idx++) {
            killMember(idx, clean);
            int dead = idx;
            WaitUtils.waitFor(() -> deadMembers() == dead, timeout, dead + " killed share consumers");
        }
    }

    /** ducktape's await_members: exactly {@code count} members alive. */
    public void awaitMembers(int count, Duration timeout) throws InterruptedException {
        try {
            WaitUtils.waitFor(() -> aliveMembers() == count, timeout, count + " started members of " + name);
        } catch (AssertionError e) {
            throw new AssertionError(e.getMessage() + "; members: " + describeMembers(), e);
        }
    }

    private synchronized String describeMembers() {
        StringBuilder states = new StringBuilder();
        for (Member member : members) {
            states.append(member.idx).append("{generation=").append(member.generation)
                .append(", containers=").append(member.containers.size())
                .append(", started=").append(member.started)
                .append(", alive=").append(member.alive)
                .append(", lifecycle=").append(member.lifecycle).append("} ");
        }
        return states.toString().trim();
    }

    /** ducktape's await_consumed_messages: {@code min} more records consumed by the group than now. */
    public void awaitConsumed(long min, Duration timeout) throws InterruptedException {
        long target = totalConsumed() + min;
        WaitUtils.waitFor(() -> totalConsumed() >= target, timeout, target + " records consumed by " + name);
    }

    /** ducktape's await_consumed_messages_by_a_consumer. */
    public void awaitConsumedBy(int idx, long min, Duration timeout) throws InterruptedException {
        long target = consumedBy(idx) + min;
        WaitUtils.waitFor(() -> consumedBy(idx) >= target, timeout, target + " records consumed by member " + idx + " of " + name);
    }

    /** ducktape's await_unique_consumed_messages: at least {@code min} distinct records consumed. */
    public void awaitUniqueConsumed(long min, Duration timeout) throws InterruptedException {
        WaitUtils.waitFor(() -> uniqueConsumed() >= min, timeout, min + " distinct records consumed by " + name);
    }

    /** ducktape's await_acknowledged_messages: at least {@code min} acknowledgements, successful or not. */
    public void awaitAcknowledged(long min, Duration timeout) throws InterruptedException {
        WaitUtils.waitFor(() -> totalAcknowledged() >= min, timeout, min + " records acknowledged by " + name);
    }

    public synchronized long totalConsumed() {
        return totalConsumed;
    }

    public synchronized long uniqueConsumed() {
        return uniqueConsumed;
    }

    public synchronized long uniqueAcknowledged() {
        return uniqueAcknowledged;
    }

    /** Acknowledgements, successful or failed. */
    public synchronized long totalAcknowledged() {
        return totalAcknowledged + totalAcknowledgeFailed;
    }

    public synchronized long totalAcknowledgedSuccessfully() {
        return totalAcknowledged;
    }

    /** Records acknowledged with ACCEPT, from tools printing per-type counts (4.4 on). */
    public synchronized long totalAccepted() {
        return totalAccepted;
    }

    public synchronized long totalReleased() {
        return totalReleased;
    }

    public synchronized long totalRejected() {
        return totalRejected;
    }

    public synchronized long consumedBy(int idx) {
        return member(idx).consumed;
    }

    public synchronized long acknowledgedSuccessfullyBy(int idx) {
        return member(idx).acknowledged;
    }

    public int aliveMembers() {
        return count(member -> member.alive);
    }

    public int deadMembers() {
        return count(member -> member.started && !member.alive);
    }

    @Override
    public void close() {
        for (Member member : members) {
            member.containers.forEach(KafkaClientToolContainer::close);
        }
    }

    private synchronized int count(Predicate<Member> predicate) {
        return (int) members.stream().filter(predicate).count();
    }

    private Member member(int idx) {
        return members.get(idx - 1);
    }

    /** A fresh container for {@code member}, retried like {@link VerifiableConsumerGroup} does. */
    private void launch(Member member) {
        VerifiableConsumerGroup.flushStaleConnections();
        for (int attempt = 1; ; attempt++) {
            int generation;
            synchronized (this) {
                generation = ++member.generation;
            }
            KafkaClientToolContainer container = KafkaClientToolContainer.verifiableShareConsumer(cluster, image,
                    name + "-" + member.idx + "-" + member.containers.size(), topic, groupId)
                .withArgs("--acknowledgement-mode", acknowledgementMode)
                .withArgs(ackPattern.isEmpty() ? new String[0] : new String[] {"--ack-pattern", String.join(",", ackPattern)})
                .withEventListener(event -> apply(member, generation, event));
            try {
                container.start();
                member.containers.add(container);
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

    @SuppressWarnings("unchecked")
    private synchronized void apply(Member member, int generation, Map<String, Object> event) {
        // A replaced container's output can trail behind its replacement's, since each is read
        // on its own stream: its shutdown_complete must not mark the new container dead.
        boolean current = generation == member.generation;
        String eventName = String.valueOf(event.get("name"));
        if ("startup_complete".equals(eventName) || "shutdown_complete".equals(eventName)) {
            member.lifecycle.add(generation + ":" + eventName.replace("_complete", "") + (current ? "" : "(stale)"));
        }
        switch (eventName) {
            case "startup_complete":
                if (current) {
                    member.started = true;
                    member.alive = true;
                }
                break;
            case "shutdown_complete":
                if (current) {
                    member.alive = false;
                }
                break;
            case "records_consumed": {
                long count = ((Number) event.get("count")).longValue();
                member.consumed += count;
                totalConsumed += count;
                uniqueConsumed += markOffsets(consumedOffsets, (List<Map<String, Object>>) event.get("partitions"));
                break;
            }
            case "offsets_acknowledged": {
                long count = ((Number) event.get("count")).longValue();
                if (Boolean.TRUE.equals(event.get("success"))) {
                    member.acknowledged += count;
                    totalAcknowledged += count;
                    Map<String, Object> types = (Map<String, Object>) event.get("ackTypeCounts");
                    if (types != null) {
                        totalAccepted += count(types, "ACCEPT");
                        totalReleased += count(types, "RELEASE");
                        totalRejected += count(types, "REJECT");
                    }
                } else {
                    totalAcknowledgeFailed += count;
                }
                uniqueAcknowledged += markOffsets(acknowledgedOffsets, (List<Map<String, Object>>) event.get("partitions"));
                break;
            }
            default:
                break;
        }
    }

    private static long count(Map<String, Object> types, String type) {
        Object count = types.get(type);
        return count == null ? 0 : ((Number) count).longValue();
    }

    /** Records each partition's offsets as seen, returning how many were not seen before. */
    @SuppressWarnings("unchecked")
    private static long markOffsets(Map<TopicPartition, BitSet> seen, List<Map<String, Object>> partitions) {
        long added = 0;
        for (Map<String, Object> partition : partitions) {
            TopicPartition tp = new TopicPartition(String.valueOf(partition.get("topic")), ((Number) partition.get("partition")).intValue());
            BitSet offsets = seen.computeIfAbsent(tp, k -> new BitSet());
            for (Object offset : (List<Object>) partition.get("offsets")) {
                int index = Math.toIntExact(((Number) offset).longValue());
                if (!offsets.get(index)) {
                    offsets.set(index);
                    added++;
                }
            }
        }
        return added;
    }

    private static final class Member {
        private final int idx;
        private final List<KafkaClientToolContainer> containers = new ArrayList<>();
        private boolean started;
        private boolean alive;
        // Bumped for every container started for the member; only the latest one's lifecycle counts.
        private int generation;
        // Lifecycle events as applied, for the failure message of awaitMembers.
        private final List<String> lifecycle = new ArrayList<>();
        private long consumed;
        private long acknowledged;

        private Member(int idx) {
            this.idx = idx;
        }

        private KafkaClientToolContainer current() {
            return containers.isEmpty() ? null : containers.get(containers.size() - 1);
        }
    }
}
