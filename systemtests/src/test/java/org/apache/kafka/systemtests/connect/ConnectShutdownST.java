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
package org.apache.kafka.systemtests.connect;

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.KafkaConnectContainer;
import org.apache.kafka.systemtests.utils.ConnectRestClient;

import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

/**
 * Connect workers restarted cleanly many times must shut down every time. At JVM shutdown the
 * REST server is stopped both by Connect's shutdown hook and, while {@code RestServer} sets
 * {@code setStopAtShutdown(true)}, by Jetty's own; when the two interleave, Connect's hook blocks
 * in {@code Server.join()} forever and the herder never stops. Each restart is one chance for
 * that race, and a hung stop fails the test with the worker's thread dump.
 *
 * <p>The race needs the server to still be stopping when Jetty's hook destroys it, which an idle
 * worker on an idle machine never is (0 hangs in 400 such restarts, against about 1 in 180 clean
 * bounces in CI, where 3 or 4 forks share the agent). So several workers restart at once, each
 * on half a CPU, with REST requests coming in throughout as in the other Connect tests.
 */
class ConnectShutdownST {
    private static final int WORKERS = 4;
    private static final int RESTARTS = 50;
    private static final long HALF_A_CPU = 500_000_000L;
    private static final Duration REQUEST_INTERVAL = Duration.ofMillis(50);

    @ClusterSystemTest(types = Type.KRAFT, brokers = 1)
    @Timeout(7200)
    void testParallelCleanRestartsUnderLoad(ClusterInstance cluster) throws Exception {
        List<KafkaConnectContainer> workers = new ArrayList<>();
        AtomicBoolean done = new AtomicBoolean();
        ExecutorService threads = Executors.newFixedThreadPool(2 * WORKERS);
        try {
            for (int i = 1; i <= WORKERS; i++) {
                KafkaConnectContainer worker = KafkaConnectContainer.distributed(cluster, "worker-" + i);
                worker.withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withNanoCPUs(HALF_A_CPU));
                workers.add(worker);
                worker.start();
            }
            for (KafkaConnectContainer worker : workers) {
                ConnectRestClient rest = ConnectRestClient.of(worker);
                threads.submit(() -> {
                    while (!done.get()) {
                        try {
                            rest.listConnectors();
                        } catch (RuntimeException e) {
                            // Refused or cut off while the worker restarts; the next request follows.
                        }
                        // Paced load rather than a tight loop: every request is a line in the
                        // worker's request log, and a tight loop wrote a million per worker.
                        LockSupport.parkNanos(REQUEST_INTERVAL.toNanos());
                    }
                });
            }
            List<Future<?>> restarts = new ArrayList<>();
            for (KafkaConnectContainer worker : workers) {
                restarts.add(threads.submit(() -> {
                    for (int restart = 1; restart <= RESTARTS; restart++) {
                        worker.restart();
                    }
                }));
            }
            for (Future<?> restart : restarts) {
                // Rethrows the first worker's failure, e.g. a hung stop with its thread dump.
                restart.get();
            }
        } finally {
            done.set(true);
            threads.shutdownNow();
            workers.forEach(KafkaConnectContainer::close);
        }
    }
}
