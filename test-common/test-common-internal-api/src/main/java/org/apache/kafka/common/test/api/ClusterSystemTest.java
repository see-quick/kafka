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

package org.apache.kafka.common.test.api;

import org.apache.kafka.common.security.auth.SecurityProtocol;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.Timeout;

import java.lang.annotation.Documented;
import java.lang.annotation.Retention;
import java.lang.annotation.Target;

import static java.lang.annotation.ElementType.METHOD;
import static java.lang.annotation.RetentionPolicy.RUNTIME;
import static org.apache.kafka.common.test.api.TestKitDefaults.DEFAULT_BROKER_LISTENER_NAME;
import static org.apache.kafka.common.test.api.TestKitDefaults.DEFAULT_CONTROLLER_LISTENER_NAME;

@Documented
@Target({METHOD})
@Retention(RUNTIME)
@TestTemplate
@Timeout(60)
@Tag("system")
public @interface ClusterSystemTest {
    Type[] types() default {};
    int brokers() default 0;
    int controllers() default 0;
    int disksPerBroker() default 0;
    AutoStart autoStart() default AutoStart.DEFAULT;
    SecurityProtocol brokerSecurityProtocol() default SecurityProtocol.PLAINTEXT;
    String brokerListener() default DEFAULT_BROKER_LISTENER_NAME;
    SecurityProtocol controllerSecurityProtocol() default SecurityProtocol.PLAINTEXT;
    String controllerListener() default DEFAULT_CONTROLLER_LISTENER_NAME;
    // No metadataVersion(): the image formats storage with its own release's default, and this
    // checkout has no say in it. The version a container cluster finalized is logged at start-up;
    // tests that need a feature gate on it at runtime instead.
    ClusterConfigProperty[] serverProperties() default {};
    String[] tags() default {};
    ClusterFeature[] features() default {};
    /**
     * A dynamic KRaft quorum (KIP-853) that starts with controller 0 as its only voter
     * ({@code kafka-storage format --standalone}); the other controllers join as observers
     * ({@code --no-initial-controllers}) until a test adds them.
     */
    boolean standalone() default false;
    /**
     * A dynamic KRaft quorum (KIP-853) that starts with every controller as a voter: each node
     * is formatted with {@code kafka-storage format --initial-controllers} and the full list.
     * Excludes {@link #standalone()}.
     */
    boolean initialControllers() default false;
    /**
     * Tiered storage on every broker with Kafka's test plugin {@code LocalTieredStorage}, which
     * offloads log segments to a directory on the broker's own data volume, as ducktape's tiered
     * storage tests set it up. Topics opt in with {@code remote.storage.enable=true}.
     */
    boolean tieredStorage() default false;
    /**
     * Routes the nodes' listeners through a Toxiproxy container so the test can inject network
     * faults (latency, bandwidth, cut connections) through the container runtime. Off by default:
     * it costs an extra container and changes the addresses the nodes advertise.
     */
    boolean networkFaults() default false;
    /**
     * Test parameters crossed with each cluster configuration, one invocation per combination;
     * see {@link ClusterParameter}.
     */
    ClusterParameter[] parameters() default {};
    String[] containerImages() default {};
    String containerImageSource() default "";

    /**
     * Whether this test should honor the {@code kafka.systemtests.image} system property.
     * Cross-version tests (which intentionally exercise multiple, specific image versions) should
     * set this to {@code false} so a global override cannot collapse them onto a single image.
     */
    boolean respectImageOverride() default true;
}
