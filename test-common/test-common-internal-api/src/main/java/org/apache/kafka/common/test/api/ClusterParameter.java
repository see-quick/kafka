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

import java.lang.annotation.Documented;
import java.lang.annotation.Retention;
import java.lang.annotation.Target;

import static java.lang.annotation.RetentionPolicy.RUNTIME;

/**
 * A test parameter of a {@link ClusterSystemTest}, ducktape's {@code @matrix} for things that are
 * not cluster configuration, e.g. a failure mode. The extension runs the test once per
 * combination of all parameters' values for every cluster configuration, and the test reads the
 * value of each through a method parameter annotated with {@link Param}.
 *
 * <pre>{@code
 * @ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, parameters = {
 *     @ClusterParameter(name = "failureMode", values = {"clean_bounce", "hard_bounce"}),
 *     @ClusterParameter(name = "checkOrder", values = {"true", "false"})
 * })
 * void testX(ClusterInstance cluster, @Param("failureMode") FailureMode failureMode, @Param("checkOrder") boolean checkOrder)
 * }</pre>
 *
 * <p>Values can also come from a method, {@code @ClusterParameter(name = "fromVersion", valuesSource = "olderReleases")}.
 */
@Documented
@Target({})
@Retention(RUNTIME)
public @interface ClusterParameter {
    /** The name a {@link Param} refers to. */
    String name();

    /** The values the test runs with. */
    String[] values() default {};

    /**
     * Name of a method of the test class returning {@code String[]} or {@code List<String>},
     * whose values are added to {@link #values()}: for values only known when the tests are
     * discovered, e.g. the older releases the suite has images of. Like
     * {@code ClusterSystemTest#containerImageSource()} for images.
     */
    String valuesSource() default "";
}
