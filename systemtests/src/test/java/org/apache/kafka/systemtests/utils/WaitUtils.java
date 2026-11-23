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

import java.time.Duration;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * Polling for a condition with a timeout, the container STs' counterpart of ducktape's
 * {@code wait_until}. Tests wait for the condition they need, never for a fixed time.
 */
public final class WaitUtils {
    private static final Duration POLL_INTERVAL = Duration.ofMillis(500);

    private WaitUtils() {
    }

    /**
     * Fails the test if {@code value} changes within {@code window}, checking it throughout. For
     * asserting that something does not happen, e.g. a paused connector producing no records, where
     * ducktape sleeps for the window and compares once.
     */
    public static void assertUnchangedFor(LongSupplier value, Duration window, String description) throws InterruptedException {
        long expected = value.getAsLong();
        long deadline = System.currentTimeMillis() + window.toMillis();
        while (System.currentTimeMillis() < deadline) {
            Thread.sleep(POLL_INTERVAL.toMillis());
            long actual = value.getAsLong();
            if (actual != expected) {
                throw new AssertionError(description + ": changed from " + expected + " to " + actual + " within " + window);
            }
        }
    }

    /** Waits until {@code condition} holds, failing the test after {@code timeout}. */
    public static void waitFor(BooleanSupplier condition, Duration timeout, String description) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("Timed out after " + timeout + " waiting for " + description);
            }
            Thread.sleep(POLL_INTERVAL.toMillis());
        }
    }
}
