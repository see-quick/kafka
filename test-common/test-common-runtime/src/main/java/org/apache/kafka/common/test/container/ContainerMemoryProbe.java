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

import com.github.dockerjava.api.async.ResultCallback;
import com.github.dockerjava.api.command.InspectContainerResponse;
import com.github.dockerjava.api.command.ExecCreateCmdResponse;
import com.github.dockerjava.api.model.Container;
import com.github.dockerjava.api.model.Frame;
import com.github.dockerjava.api.model.MemoryStatsConfig;
import com.github.dockerjava.api.model.Statistics;
import com.github.dockerjava.api.model.StatsConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Opt-in memory probe for one container cluster, enabled with {@code -PkafkaSystemTestsMemoryProbe=true}.
 * While the cluster runs it samples the memory of every container of the cluster, its nodes and
 * its companions (clients, Connect, Streams, the KDC), and the test JVM's heap. When the cluster
 * stops it reports the peaks as one log line and one CSV row under
 * {@code build/reports/systemtest-memory/}, one file per test JVM.
 *
 * <p>Meant for sizing {@code -PkafkaSystemTestsForks}: a fork needs about the largest cluster peak
 * plus its own heap, so the runtime's memory divided by that, minus some headroom, is how many
 * forks fit. Memory is counted as {@code docker stats} does: usage minus the inactive page cache.
 *
 * <p>It also samples the machine the containers run on, for the load of every fork together:
 * the lowest available memory, the highest swap use and the highest 1-minute load average. They
 * are read from {@code /proc} inside one of the cluster's nodes, since {@code /proc/meminfo} and
 * {@code /proc/loadavg} are not namespaced: a container sees its machine's, which is the CI agent
 * on Linux and the container runtime's VM on macOS, not the host the test JVM runs on.
 */
final class ContainerMemoryProbe {
    static final String ENABLED_PROPERTY = "kafka.systemtests.memory.probe";
    private static final Logger LOG = LoggerFactory.getLogger(ContainerMemoryProbe.class);
    private static final long INTERVAL_MS = 2_000;
    private static final long STATS_TIMEOUT_MS = 10_000;
    private static final long MIB = 1024 * 1024;
    private static final Path REPORT_DIR = Path.of("build", "reports", "systemtest-memory");
    private static final String PLACEHOLDER = "";
    private static final String CSV_HEADER = "time,test,cluster_peak_mib,jvm_heap_peak_mib,runtime_memory_mib,container_peaks_mib,"
        + "machine_memory_mib,machine_available_min_mib,machine_swap_mib,machine_swap_used_peak_mib,machine_load1_peak,machine_cpus";
    private static final String MACHINE_COMMAND = "cat /proc/meminfo /proc/loadavg; nproc";

    private final String instanceId;
    // Container id -> kafka-<id> for the cluster's nodes; companions are named after their command.
    private final Supplier<Map<String, String>> nodeNames;
    private final Map<String, Long> containerPeaks = new TreeMap<>();
    private final Map<String, String> companionNames = new ConcurrentHashMap<>();
    private long clusterPeak;
    private long heapPeak;
    private long runtimeMemory = -1;
    // The machine the containers run on, from /proc in a node; -1 until a sample succeeded.
    private long machineMemory = -1;
    private long machineAvailableMin = -1;
    private long machineSwap = -1;
    private long machineSwapUsedPeak = -1;
    private double machineLoadPeak = -1;
    private int machineCpus = -1;
    private ScheduledExecutorService sampler;
    private ExecutorService statsPool;

    ContainerMemoryProbe(String instanceId, Supplier<Map<String, String>> nodeNames) {
        this.instanceId = instanceId;
        this.nodeNames = nodeNames;
    }

    static boolean enabled() {
        return Boolean.getBoolean(ENABLED_PROPERTY);
    }

    void start() {
        try {
            Long memTotal = DockerClientFactory.lazyClient().infoCmd().exec().getMemTotal();
            runtimeMemory = memTotal == null ? -1 : memTotal;
        } catch (RuntimeException e) {
            LOG.debug("Could not read the container runtime's memory", e);
        }
        statsPool = Executors.newFixedThreadPool(4, daemon("memory-probe-stats-" + instanceId));
        sampler = Executors.newSingleThreadScheduledExecutor(daemon("memory-probe-" + instanceId));
        sampler.scheduleWithFixedDelay(this::sample, 0, INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    /** Stops sampling and reports the peaks of {@code testName}. */
    void stop(String testName) {
        if (sampler == null) {
            return;
        }
        sampler.shutdownNow();
        statsPool.shutdownNow();
        try {
            sampler.awaitTermination(STATS_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        report(testName == null ? "cluster " + instanceId : testName);
    }

    private void sample() {
        try {
            Map<String, String> names = nodeNames.get();
            List<Future<Map.Entry<String, Long>>> pending = new ArrayList<>();
            List<Container> running = runningContainers();
            names.keySet().stream()
                .filter(id -> running.stream().anyMatch(container -> container.getId().equals(id)))
                .findFirst()
                .ifPresent(this::sampleMachine);
            for (Container container : running) {
                String name = names.containsKey(container.getId()) ? names.get(container.getId()) : companionName(container);
                if (name == null) {
                    continue;
                }
                pending.add(statsPool.submit(() -> Map.entry(name, memoryOf(container.getId()))));
            }
            long total = 0;
            synchronized (this) {
                for (Future<Map.Entry<String, Long>> future : pending) {
                    Map.Entry<String, Long> usage = future.get(STATS_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                    if (usage.getValue() >= 0) {
                        containerPeaks.merge(usage.getKey(), usage.getValue(), Math::max);
                        total += usage.getValue();
                    }
                }
                clusterPeak = Math.max(clusterPeak, total);
                Runtime jvm = Runtime.getRuntime();
                heapPeak = Math.max(heapPeak, jvm.totalMemory() - jvm.freeMemory());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            // A sample lost to a container that just stopped, or to a runtime hiccup, only makes
            // the peaks a little less precise.
            LOG.debug("Memory sample of cluster {} failed", instanceId, e);
        }
    }

    /** Reads the machine's memory, swap and load from /proc inside node {@code containerId}. */
    private void sampleMachine(String containerId) {
        try {
            String output = exec(containerId, "sh", "-c", MACHINE_COMMAND);
            Map<String, Long> meminfo = new TreeMap<>();
            double load = -1;
            int cpus = -1;
            for (String line : output.split("\n")) {
                String[] parts = line.trim().split("\\s+");
                if (parts.length >= 2 && parts[0].endsWith(":")) {
                    // meminfo values are in kB.
                    meminfo.put(parts[0].substring(0, parts[0].length() - 1), Long.parseLong(parts[1]) * 1024);
                } else if (parts.length >= 5 && parts[3].contains("/")) {
                    load = Double.parseDouble(parts[0]);
                } else if (parts.length == 1 && parts[0].matches("\\d+")) {
                    cpus = Integer.parseInt(parts[0]);
                }
            }
            Long total = meminfo.get("MemTotal");
            Long available = meminfo.get("MemAvailable");
            Long swapTotal = meminfo.get("SwapTotal");
            Long swapFree = meminfo.get("SwapFree");
            synchronized (this) {
                if (total != null && available != null) {
                    machineMemory = total;
                    machineAvailableMin = machineAvailableMin < 0 ? available : Math.min(machineAvailableMin, available);
                }
                if (swapTotal != null && swapFree != null) {
                    machineSwap = swapTotal;
                    machineSwapUsedPeak = Math.max(machineSwapUsedPeak, swapTotal - swapFree);
                }
                machineLoadPeak = Math.max(machineLoadPeak, load);
                if (cpus > 0) {
                    machineCpus = cpus;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            LOG.debug("Machine sample of cluster {} failed", instanceId, e);
        }
    }

    private static String exec(String containerId, String... command) throws InterruptedException {
        ExecCreateCmdResponse exec = DockerClientFactory.lazyClient().execCreateCmd(containerId)
            .withCmd(command).withAttachStdout(true).withAttachStderr(false).exec();
        StringBuilder output = new StringBuilder();
        DockerClientFactory.lazyClient().execStartCmd(exec.getId()).exec(new ResultCallback.Adapter<Frame>() {
            @Override
            public void onNext(Frame frame) {
                output.append(new String(frame.getPayload(), StandardCharsets.UTF_8));
            }
        }).awaitCompletion(STATS_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        return output.toString();
    }

    private List<Container> runningContainers() {
        List<Container> containers = new ArrayList<>();
        for (String label : List.of(KafkaContainerCluster.CLUSTER_LABEL, KafkaContainerCluster.COMPANION_LABEL)) {
            containers.addAll(DockerClientFactory.lazyClient().listContainersCmd()
                .withLabelFilter(Map.of(label, instanceId))
                .exec());
        }
        return containers;
    }

    /**
     * A companion's network alias ({@code consumer-1-0}, {@code verifiable-producer}, ...), looked
     * up once per container, or {@code null} for a killed-node placeholder, which holds an
     * address rather than a workload.
     */
    private String companionName(Container container) {
        String name = companionNames.computeIfAbsent(container.getId(), id -> {
            InspectContainerResponse inspect = DockerClientFactory.lazyClient().inspectContainerCmd(id).exec();
            String[] entrypoint = inspect.getConfig().getEntrypoint();
            if (entrypoint != null && entrypoint.length > 0 && "sleep".equals(entrypoint[0])) {
                return PLACEHOLDER;
            }
            return inspect.getNetworkSettings().getNetworks().values().stream()
                .flatMap(network -> network.getAliases() == null ? Stream.<String>empty() : network.getAliases().stream())
                // Skips the container id and the random tc-... alias testcontainers adds of its own.
                .filter(alias -> !id.startsWith(alias) && !alias.startsWith("tc-"))
                .findFirst()
                .orElse(id.substring(0, 12));
        });
        return PLACEHOLDER.equals(name) ? null : name;
    }

    /** Memory in use as {@code docker stats} reports it, or -1 if the container gave no stats. */
    private static long memoryOf(String containerId) throws InterruptedException {
        StatsCallback callback = new StatsCallback();
        DockerClientFactory.lazyClient().statsCmd(containerId).withNoStream(true).exec(callback);
        callback.awaitCompletion(STATS_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        Statistics stats = callback.stats;
        MemoryStatsConfig memory = stats == null ? null : stats.getMemoryStats();
        if (memory == null || memory.getUsage() == null) {
            return -1;
        }
        StatsConfig details = memory.getStats();
        long inactiveFile = details == null || details.getInactiveFile() == null ? 0 : details.getInactiveFile();
        return Math.max(0, memory.getUsage() - inactiveFile);
    }

    private synchronized void report(String testName) {
        String containers = containerPeaks.entrySet().stream()
            .map(e -> e.getKey() + "=" + e.getValue() / MIB)
            .collect(Collectors.joining(" "));
        String runtime = runtimeMemory < 0 ? "unknown" : (runtimeMemory / MIB) + " MiB";
        LOG.info("Memory peak of {}: cluster {} MiB ({}), test JVM heap {} MiB, container runtime memory {}; machine: {}",
            testName, clusterPeak / MIB, containers, heapPeak / MIB, runtime, machineSummary());
        try {
            Files.createDirectories(REPORT_DIR);
            Path csv = REPORT_DIR.resolve("memory-" + ProcessHandle.current().pid() + ".csv");
            StringBuilder row = new StringBuilder();
            if (!Files.exists(csv)) {
                row.append(CSV_HEADER).append('\n');
            }
            row.append(Instant.now()).append(',')
                .append('"').append(testName.replace("\"", "'")).append('"').append(',')
                .append(clusterPeak / MIB).append(',')
                .append(heapPeak / MIB).append(',')
                .append(runtimeMemory < 0 ? "" : String.valueOf(runtimeMemory / MIB)).append(',')
                .append('"').append(containers).append('"').append(',')
                .append(mib(machineMemory)).append(',')
                .append(mib(machineAvailableMin)).append(',')
                .append(mib(machineSwap)).append(',')
                .append(mib(machineSwapUsedPeak)).append(',')
                .append(machineLoadPeak < 0 ? "" : String.format("%.2f", machineLoadPeak)).append(',')
                .append(machineCpus < 0 ? "" : String.valueOf(machineCpus)).append('\n');
            Files.writeString(csv, row.toString(), StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            LOG.warn("Could not write the memory report", e);
        }
    }

    /**
     * The machine at its busiest during the test, e.g. "memory 9.8/15.0 GiB used at peak (35% free),
     * swap 0.2/4.0 GiB, load 6.40 on 8 CPUs".
     */
    private String machineSummary() {
        if (machineMemory < 0) {
            return "unknown";
        }
        long used = machineMemory - machineAvailableMin;
        StringBuilder summary = new StringBuilder(String.format("memory %s/%s GiB used at peak (%d%% free)",
            gib(used), gib(machineMemory), Math.round(100.0 * machineAvailableMin / machineMemory)));
        if (machineSwap >= 0) {
            summary.append(String.format(", swap %s/%s GiB", gib(Math.max(0, machineSwapUsedPeak)), gib(machineSwap)));
        }
        if (machineLoadPeak >= 0) {
            summary.append(String.format(", load %.2f", machineLoadPeak));
            if (machineCpus > 0) {
                summary.append(" on ").append(machineCpus).append(" CPUs");
            }
        }
        return summary.toString();
    }

    private static String gib(long bytes) {
        return String.format("%.1f", bytes / (1024.0 * MIB));
    }

    private static String mib(long bytes) {
        return bytes < 0 ? "" : String.valueOf(bytes / MIB);
    }

    private static ThreadFactory daemon(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            return thread;
        };
    }

    private static final class StatsCallback extends ResultCallback.Adapter<Statistics> {
        private volatile Statistics stats;

        @Override
        public void onNext(Statistics statistics) {
            stats = statistics;
            try {
                close();
            } catch (IOException e) {
                // Nothing more to read either way.
            }
        }
    }
}
