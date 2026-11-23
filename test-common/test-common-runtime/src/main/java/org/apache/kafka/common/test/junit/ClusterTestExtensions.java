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
package org.apache.kafka.common.test.junit;

import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.test.api.AutoStart;
import org.apache.kafka.common.test.api.ClusterConfig;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterFeature;
import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.ClusterSystemTemplate;
import org.apache.kafka.common.test.api.ClusterSystemTest;
import org.apache.kafka.common.test.api.ClusterSystemTests;
import org.apache.kafka.common.test.api.ClusterTemplate;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.ClusterTests;
import org.apache.kafka.common.test.api.DetectThreadLeak;
import org.apache.kafka.common.test.api.ExecutionMode;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.test.container.ContainerClusterInstance;
import org.apache.kafka.common.test.container.KafkaContainerCluster;
import org.apache.kafka.server.common.Feature;
import org.apache.kafka.server.util.timer.SystemTimer;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ExtensionContext.Namespace;
import org.junit.jupiter.api.extension.ExtensionContext.Store;
import org.junit.jupiter.api.extension.TestTemplateInvocationContext;
import org.junit.jupiter.api.extension.TestTemplateInvocationContextProvider;
import org.junit.platform.commons.util.ReflectionUtils;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * This class is a custom JUnit extension that will generate some number of test invocations depending on the processing
 * of a few custom annotations. These annotations are placed on so-called test template methods. Template methods look
 * like normal JUnit test methods, but instead of being invoked directly, they are used as templates for generating
 * multiple test invocations.
 *
 * Test class that use this extension should use one of the following annotations on each template method:
 *
 * <ul>
 *     <li>{@link ClusterTest}, define a single cluster configuration</li>
 *     <li>{@link ClusterTests}, provide multiple instances of @ClusterTest</li>
 *     <li>{@link ClusterTemplate}, define a static method that generates cluster configurations</li>
 *     <li>{@link ClusterSystemTest}, define a single container-based system test configuration</li>
 *     <li>{@link ClusterSystemTests}, provide multiple instances of @ClusterSystemTest</li>
 *     <li>{@link ClusterSystemTemplate}, @ClusterTemplate for system tests</li>
 * </ul>
 *
 * Any combination of these annotations may be used on a given test template method. If no test invocations are
 * generated after processing the annotations, an error is thrown.
 *
 * Depending on which annotations are used, and what values are given, different {@link ClusterConfig} will be
 * generated. Each ClusterConfig is used to create an underlying Kafka cluster that is used for the actual test
 * invocation.
 *
 * For example:
 *
 * <pre>
 * class SomeIntegrationTest {
 *   &#64;ClusterTest(brokers = 1, controllers = 1, types = {Type.KRAFT, Type.CO_KRAFT})
 *   void someTest(ClusterInstance cluster) {
 *     assertTrue(condition)
 *   }
 * }
 * </pre>
 *
 * will generate two invocations of "someTest" (since two cluster types were specified). For each invocation, the test class
 * SomeIntegrationTest will be instantiated, lifecycle methods (before/after) will be run, and "someTest" will be invoked.
 *
 * A special system property "kafka.cluster.test.repeat" can be used to cause repeated invocation of the tests.
 *
 * For example:
 *
 * <pre>
 * ./gradlew -Pkafka.cluster.test.repeat=3 :core:test
 * </pre>
 *
 * will cause all ClusterTest-s in the :core module to be invoked three times.
 */
public class ClusterTestExtensions implements TestTemplateInvocationContextProvider, BeforeEachCallback, AfterEachCallback {
    public static final String CLUSTER_TEST_REPEAT_SYSTEM_PROP = "kafka.cluster.test.repeat";

    private static final String METRICS_METER_TICK_THREAD_PREFIX = "metrics-meter-tick-thread";
    private static final String SCALA_THREAD_PREFIX = "scala-";
    private static final String FORK_JOIN_POOL_THREAD_PREFIX = "ForkJoinPool";
    private static final String JUNIT_THREAD_PREFIX = "junit-";
    private static final String ATTACH_LISTENER_THREAD_PREFIX = "Attach Listener";
    private static final String PROCESS_REAPER_THREAD_PREFIX = "process reaper";
    private static final String RMI_THREAD_PREFIX = "RMI";
    private static final String JDK_INTERNAL_CLEANERIMPL_THREAD_PREFIX = "Cleaner-";
    // Apache MINA I/O threads spawned by MiniKdc (via ApacheDS). They live for the KDC's lifetime,
    // which a SASL/GSSAPI test manages across all its @ClusterTest methods (started in @BeforeAll,
    // stopped in @AfterAll), so they must not be treated as per-test leaks.
    private static final String MINA_NIO_PROCESSOR_THREAD_PREFIX = "NioProcessor";

    private static final String TESTCONTAINERS_THREAD_PREFIX = "testcontainers-";
    private static final String DOCKER_JAVA_STREAM_THREAD_PREFIX = "docker-java-stream-";
    // Started lazily by JNA on docker-java's first unix-socket call and kept for the JVM's
    // lifetime, so it shows up as new only in the first container test of a run.
    private static final String JNA_CLEANER_THREAD_PREFIX = "JNA Cleaner";
    // Started once per JVM by the testcontainers Toxiproxy module and the JDK HTTP client it uses.
    private static final String DUCTTAPE_THREAD_PREFIX = "ducttape-";
    private static final String HTTP_KEEP_ALIVE_THREAD_PREFIX = "Keep-Alive-Timer";
    // The opt-in memory probe of a container cluster stops its threads as the cluster stops.
    private static final String MEMORY_PROBE_THREAD_PREFIX = "memory-probe-";
    // java.net.http.HttpClient (the Connect REST client of the system tests) keeps its selector and
    // worker threads until it is garbage collected; close() only exists from Java 21.
    private static final String JDK_HTTP_CLIENT_THREAD_PREFIX = "HttpClient-";
    private static final String DETECT_THREAD_LEAK_KEY = "detectThreadLeak";
    private static final Set<String> SKIPPED_THREAD_PREFIX = Set.of(METRICS_METER_TICK_THREAD_PREFIX, SCALA_THREAD_PREFIX,
            FORK_JOIN_POOL_THREAD_PREFIX, JUNIT_THREAD_PREFIX, ATTACH_LISTENER_THREAD_PREFIX, PROCESS_REAPER_THREAD_PREFIX,
            RMI_THREAD_PREFIX, SystemTimer.SYSTEM_TIMER_THREAD_PREFIX, TESTCONTAINERS_THREAD_PREFIX,
            DOCKER_JAVA_STREAM_THREAD_PREFIX, JDK_INTERNAL_CLEANERIMPL_THREAD_PREFIX,
            MINA_NIO_PROCESSOR_THREAD_PREFIX, JNA_CLEANER_THREAD_PREFIX, DUCTTAPE_THREAD_PREFIX, HTTP_KEEP_ALIVE_THREAD_PREFIX,
            MEMORY_PROBE_THREAD_PREFIX, ContainerClusterInstance.RUNTIME_KEEP_ALIVE_THREAD_PREFIX, JDK_HTTP_CLIENT_THREAD_PREFIX);

    @Override
    public boolean supportsTestTemplate(ExtensionContext context) {
        return true;
    }

    /**
     * Indicates whether this provider may return zero test template invocation contexts.
     * Prior to JUnit 5.12, returning zero contexts was silently allowed. Starting from JUnit 5.12,
     * a PreconditionViolationException is thrown unless this method explicitly returns {@code true}.
     *
     * @param context the extension context for the test template method
     * @return {@code true} to allow this provider to return zero invocation contexts
     * @see <a href="https://github.com/junit-team/junit5/commit/89a46dfa10c6447ef010fbff7903bfcb3c18975a">JUnit 5.12 Breaking Change</a>
     */
    public boolean mayReturnZeroTestTemplateInvocationContexts(ExtensionContext context) {
        return true;
    }

    private boolean isClusterTest(ExtensionContext context) {
        Method method = context.getRequiredTestMethod();
        return method.getDeclaredAnnotation(ClusterTemplate.class) != null ||
            method.getDeclaredAnnotation(ClusterSystemTemplate.class) != null ||
            method.getDeclaredAnnotation(ClusterTest.class) != null ||
            method.getDeclaredAnnotation(ClusterTests.class) != null ||
            method.getDeclaredAnnotation(ClusterSystemTest.class) != null ||
            method.getDeclaredAnnotation(ClusterSystemTests.class) != null;
    }

    @Override
    public Stream<TestTemplateInvocationContext> provideTestTemplateInvocationContexts(ExtensionContext context) {
        ClusterTestDefaults defaults = getClusterTestDefaults(context.getRequiredTestClass());
        List<TestTemplateInvocationContext> generatedContexts = new ArrayList<>();

        // Process the @ClusterTemplate annotation
        ClusterTemplate clusterTemplateAnnot = context.getRequiredTestMethod().getDeclaredAnnotation(ClusterTemplate.class);
        if (clusterTemplateAnnot != null) {
            generatedContexts.addAll(processClusterTemplate(context, clusterTemplateAnnot.value()));
        }

        // Process the @ClusterSystemTemplate annotation, identical to @ClusterTemplate apart from
        // the tag and timeout it carries
        ClusterSystemTemplate clusterSystemTemplateAnnot =
            context.getRequiredTestMethod().getDeclaredAnnotation(ClusterSystemTemplate.class);
        if (clusterSystemTemplateAnnot != null) {
            generatedContexts.addAll(processClusterTemplate(context, clusterSystemTemplateAnnot.value()));
        }

        // Process single @ClusterTest annotation
        ClusterTest clusterTestAnnot = context.getRequiredTestMethod().getDeclaredAnnotation(ClusterTest.class);
        if (clusterTestAnnot != null) {
            generatedContexts.addAll(processClusterTestConfigs(context,
                new ClusterTestConfig[]{ClusterTestConfig.from(clusterTestAnnot)},
                new String[][]{new String[0]}, defaults));
        }

        // Process multiple @ClusterTest annotations within @ClusterTests
        ClusterTests clusterTestsAnnot = context.getRequiredTestMethod().getDeclaredAnnotation(ClusterTests.class);
        if (clusterTestsAnnot != null) {
            ClusterTest[] annots = clusterTestsAnnot.value();
            ClusterTestConfig[] configs = Arrays.stream(annots)
                .map(ClusterTestConfig::from)
                .toArray(ClusterTestConfig[]::new);
            String[][] images = new String[annots.length][0];
            generatedContexts.addAll(processClusterTestConfigs(context, configs, images, defaults));
        }

        // Process single @ClusterSystemTest annotation
        ClusterSystemTest clusterSystemTestAnnot = context.getRequiredTestMethod().getDeclaredAnnotation(ClusterSystemTest.class);
        if (clusterSystemTestAnnot != null) {
            String[] images = resolveContainerImages(context, clusterSystemTestAnnot.containerImages(),
                clusterSystemTestAnnot.containerImageSource(), clusterSystemTestAnnot.respectImageOverride());
            generatedContexts.addAll(processClusterTestConfigs(context,
                new ClusterTestConfig[]{ClusterTestConfig.from(clusterSystemTestAnnot)},
                new String[][]{images}, defaults));
        }

        // Process multiple @ClusterSystemTest annotations within @ClusterSystemTests
        ClusterSystemTests clusterSystemTestsAnnot = context.getRequiredTestMethod().getDeclaredAnnotation(ClusterSystemTests.class);
        if (clusterSystemTestsAnnot != null) {
            ClusterSystemTest[] annots = clusterSystemTestsAnnot.value();
            ClusterTestConfig[] configs = Arrays.stream(annots)
                .map(ClusterTestConfig::from)
                .map(config -> config.withParameters(clusterSystemTestsAnnot.parameters()))
                .toArray(ClusterTestConfig[]::new);
            String[][] images = Arrays.stream(annots)
                .map(a -> resolveContainerImages(context, a.containerImages(), a.containerImageSource(), a.respectImageOverride()))
                .toArray(String[][]::new);
            generatedContexts.addAll(processClusterTestConfigs(context, configs, images, defaults));
        }

        return generatedContexts.stream();
    }

    @Override
    public void beforeEach(ExtensionContext context) {
        if (isClusterTest(context)) {
            DetectThreadLeak detectThreadLeak = DetectThreadLeak.of(thread ->
                SKIPPED_THREAD_PREFIX.stream().noneMatch(prefix -> thread.getName().startsWith(prefix)));
            getStore(context).put(DETECT_THREAD_LEAK_KEY, detectThreadLeak);
        }
    }

    @Override
    public void afterEach(ExtensionContext context) {
        if (isClusterTest(context)) {
            DetectThreadLeak detectThreadLeak = getStore(context).remove(DETECT_THREAD_LEAK_KEY, DetectThreadLeak.class);
            if (detectThreadLeak == null) {
                return;
            }

            List<Thread> threads = detectThreadLeak.newThreads();
            assertTrue(threads.isEmpty(), "Thread leak detected: " + threads.stream()
                .map(t -> Optional.ofNullable(t.getThreadGroup())
                    .map(ThreadGroup::getName).orElse("<terminated>") + "/" + t.getName())
                .collect(Collectors.joining(", ")));
        }
    }

    private Store getStore(ExtensionContext context) {
        return context.getStore(Namespace.create(context.getUniqueId()));
    }

    private int getTestRepeatCount() {
        int count;
        try {
            String repeatCount = System.getProperty(CLUSTER_TEST_REPEAT_SYSTEM_PROP, "1");
            count = Integer.parseInt(repeatCount);
        } catch (NumberFormatException e) {
            count = 1;
        }
        return count;
    }

    private TestTemplateInvocationContext invocationContextFor(
        Type type,
        ExecutionMode executionMode,
        String baseDisplayName,
        ClusterConfig config
    ) {
        boolean isCombined = (type == Type.CO_KRAFT);
        return switch (executionMode) {
            case IN_MEMORY -> new RaftClusterInvocationContext(baseDisplayName, config, isCombined);
            case CONTAINER -> new ContainerClusterInvocationContext(baseDisplayName, config, isCombined);
        };
    }

    List<TestTemplateInvocationContext> processClusterTemplate(ExtensionContext context, String generatorMethodName) {
        if (generatorMethodName.trim().isEmpty()) {
            throw new IllegalStateException("ClusterTemplate value can't be empty string.");
        }

        String baseDisplayName = context.getRequiredTestMethod().getName();
        int repeatCount = getTestRepeatCount();
        List<TestTemplateInvocationContext> contexts = IntStream.range(0, repeatCount)
            .mapToObj(__ -> generateClusterConfiguration(context, generatorMethodName).stream())
            .flatMap(Function.identity())
            .flatMap(config -> config.clusterTypes().stream()
                .flatMap(type -> config.executionModes().stream()
                    .map(exec -> invocationContextFor(type, exec, baseDisplayName, config))))
            .collect(Collectors.toList());

        if (contexts.isEmpty()) {
            throw new IllegalStateException("ClusterConfig generator method should provide at least one config");
        }

        return contexts;
    }

    @SuppressWarnings("unchecked")
    private List<ClusterConfig> generateClusterConfiguration(
        ExtensionContext context,
        String generateClustersMethods
    ) {
        Object testInstance = context.getTestInstance().orElse(null);
        Method method = ReflectionUtils.getRequiredMethod(context.getRequiredTestClass(), generateClustersMethods);
        List<ClusterConfig> configs = (List<ClusterConfig>) ReflectionUtils.invokeMethod(method, testInstance);
        return configs.stream().map(ClusterTestExtensions::applyImageOverride).collect(Collectors.toList());
    }

    /**
     * Returns the globally configured container image, or {@code null} when none is set.
     *
     * @see KafkaContainerCluster#IMAGE_PROPERTY
     */
    private static String imageOverride() {
        String override = System.getProperty(KafkaContainerCluster.IMAGE_PROPERTY);
        return override == null || override.isEmpty() ? null : override;
    }

    /**
     * Points a generator-produced config at the globally configured image. Generators build their
     * {@link ClusterConfig} at run time rather than declaring images in an annotation, so there is
     * no {@link ClusterSystemTest#respectImageOverride()} equivalent to consult here: the override
     * wins, the same way it does over {@code containerImages()} on the annotation. Only container
     * executions are touched, since an in-memory cluster has no image.
     */
    private static ClusterConfig applyImageOverride(ClusterConfig config) {
        String override = imageOverride();
        if (override == null || !config.executionModes().contains(ExecutionMode.CONTAINER)) {
            return config;
        }
        return ClusterConfig.builder(config).setContainerImage(override).build();
    }

    private List<TestTemplateInvocationContext> processClusterTestConfigs(
        ExtensionContext context,
        ClusterTestConfig[] clusterTestConfigs,
        String[][] containerImagesPerConfig,
        ClusterTestDefaults defaults
    ) {
        int repeatCount = getTestRepeatCount();
        List<TestTemplateInvocationContext> ret = new ArrayList<>();
        for (int r = 0; r < repeatCount; r++) {
            for (int i = 0; i < clusterTestConfigs.length; i++) {
                ret.addAll(processClusterTestConfigInternal(context, clusterTestConfigs[i], containerImagesPerConfig[i], defaults));
            }
        }

        if (ret.isEmpty()) {
            throw new IllegalStateException("processClusterTests method should provide at least one config");
        }

        return ret;
    }

    private List<TestTemplateInvocationContext> processClusterTestConfigInternal(
        ExtensionContext context,
        ClusterTestConfig clusterTest,
        String[] containerImages,
        ClusterTestDefaults defaults
    ) {
        Type[] types = clusterTest.types().length == 0 ? defaults.types() : clusterTest.types();
        ExecutionMode executionMode = clusterTest.executionMode();

        Map<String, String> serverProperties = Stream.concat(Arrays.stream(defaults.serverProperties()), Arrays.stream(clusterTest.serverProperties()))
            .filter(e -> e.id() == -1)
            .collect(Collectors.toMap(ClusterConfigProperty::key, ClusterConfigProperty::value, (a, b) -> b));

        Map<Integer, Map<String, String>> perServerProperties = Stream.concat(Arrays.stream(defaults.serverProperties()), Arrays.stream(clusterTest.serverProperties()))
            .filter(e -> e.id() != -1)
            .collect(Collectors.groupingBy(ClusterConfigProperty::id, Collectors.mapping(Function.identity(),
                Collectors.toMap(ClusterConfigProperty::key, ClusterConfigProperty::value, (a, b) -> b))));

        Map<Feature, Short> features = Arrays.stream(clusterTest.features())
            .collect(Collectors.toMap(ClusterFeature::feature, ClusterFeature::version));

        ClusterConfig.Builder baseBuilder = ClusterConfig.builder()
            .setTypes(Set.of(types))
            .setExecutionModes(Set.of(executionMode))
            .setBrokers(clusterTest.brokers() == 0 ? defaults.brokers() : clusterTest.brokers())
            .setControllers(clusterTest.controllers() == 0 ? defaults.controllers() : clusterTest.controllers())
            .setDisksPerBroker(clusterTest.disksPerBroker() == 0 ? defaults.disksPerBroker() : clusterTest.disksPerBroker())
            .setAutoStart(clusterTest.autoStart() == AutoStart.DEFAULT ? defaults.autoStart() : clusterTest.autoStart() == AutoStart.YES)
            .setBrokerListenerName(ListenerName.normalised(clusterTest.brokerListener()))
            .setBrokerSecurityProtocol(clusterTest.brokerSecurityProtocol())
            .setControllerListenerName(ListenerName.normalised(clusterTest.controllerListener()))
            .setControllerSecurityProtocol(clusterTest.controllerSecurityProtocol())
            .setServerProperties(serverProperties)
            .setPerServerProperties(perServerProperties)
            .setMetadataVersion(clusterTest.metadataVersion())
            .setTags(List.of(clusterTest.tags()))
            .setFeatures(features)
            .setStandalone(clusterTest.standalone())
            .setInitialControllers(clusterTest.initialControllers())
            .setNetworkFaults(clusterTest.networkFaults())
            .setTieredStorage(clusterTest.tieredStorage());

        Stream<ClusterConfig> configs;
        if (containerImages.length == 0) {
            configs = Stream.of(baseBuilder.build());
        } else {
            configs = Arrays.stream(containerImages)
                .map(image -> baseBuilder.copy().setContainerImage(image).build());
        }

        List<Map<String, String>> parameterCombinations = parameterCombinations(clusterTest.parameters(),
            source -> stringsFromSource(context, source, "valuesSource"));
        configs = configs.flatMap(config -> parameterCombinations.stream()
            .map(parameters -> parameters.isEmpty() ? config : ClusterConfig.builder(config).setParameters(parameters).build()));

        String baseDisplayName = context.getRequiredTestMethod().getName();
        return configs
            .flatMap(config -> config.clusterTypes().stream()
                .flatMap(type -> config.executionModes().stream()
                    .map(exec -> invocationContextFor(type, exec, baseDisplayName, config))))
            .collect(Collectors.toList());
    }

    /**
     * Every combination of the {@link ClusterParameter} values, in declaration order; a single
     * empty combination when there are none.
     */
    static List<Map<String, String>> parameterCombinations(ClusterParameter[] parameters) {
        return parameterCombinations(parameters, source -> {
            throw new IllegalStateException("No test class to resolve valuesSource '" + source + "' on");
        });
    }

    /**
     * {@link #parameterCombinations(ClusterParameter[])} with each parameter's
     * {@link ClusterParameter#valuesSource()} resolved by {@code sources}.
     */
    static List<Map<String, String>> parameterCombinations(ClusterParameter[] parameters, Function<String, String[]> sources) {
        List<Map<String, String>> combinations = new ArrayList<>();
        combinations.add(new LinkedHashMap<>());
        Set<String> names = new HashSet<>();
        for (ClusterParameter parameter : parameters) {
            if (parameter.name().isBlank() || !names.add(parameter.name())) {
                throw new IllegalStateException("@ClusterParameter names must be non-empty and unique, got '" + parameter.name() + "'");
            }
            String[] values = parameter.valuesSource().isEmpty() ? parameter.values()
                : Stream.concat(Arrays.stream(parameter.values()), Arrays.stream(sources.apply(parameter.valuesSource())))
                    .toArray(String[]::new);
            if (values.length == 0) {
                throw new IllegalStateException("@ClusterParameter " + parameter.name() + " has no values"
                    + (parameter.valuesSource().isEmpty() ? "" : " (" + parameter.valuesSource() + " returned none)"));
            }
            List<Map<String, String>> extended = new ArrayList<>();
            for (Map<String, String> combination : combinations) {
                for (String value : values) {
                    Map<String, String> next = new LinkedHashMap<>(combination);
                    next.put(parameter.name(), value);
                    extended.add(next);
                }
            }
            combinations = extended;
        }
        return combinations;
    }

    private String[] resolveContainerImages(ExtensionContext context, String[] literalImages, String source, boolean respectImageOverride) {
        if (respectImageOverride) {
            String override = imageOverride();
            if (override != null) {
                return new String[] {override};
            }
        }

        if (source.isEmpty()) {
            return literalImages;
        }

        String[] fromSource = stringsFromSource(context, source, "containerImageSource");
        if (literalImages.length == 0) {
            return fromSource;
        }
        return Stream.concat(Arrays.stream(literalImages), Arrays.stream(fromSource))
            .toArray(String[]::new);
    }

    /** Calls the test class's method {@code source}, which must return {@code String[]} or {@code List<String>}. */
    @SuppressWarnings("unchecked")
    private static String[] stringsFromSource(ExtensionContext context, String source, String attribute) {
        Object testInstance = context.getTestInstance().orElse(null);
        Method method = ReflectionUtils.getRequiredMethod(context.getRequiredTestClass(), source);
        Object result = ReflectionUtils.invokeMethod(method, testInstance);
        if (result instanceof String[] arr) {
            return arr;
        } else if (result instanceof List<?> list) {
            return ((List<String>) list).toArray(new String[0]);
        }
        throw new IllegalStateException(attribute + " method '" + source + "' must return String[] or List<String>");
    }

    private ClusterTestDefaults getClusterTestDefaults(Class<?> testClass) {
        return Optional.ofNullable(testClass.getDeclaredAnnotation(ClusterTestDefaults.class))
            .orElseGet(() -> EmptyClass.class.getDeclaredAnnotation(ClusterTestDefaults.class));
    }

    @ClusterTestDefaults
    private static final class EmptyClass {
        // Just used as a convenience to get default values from the annotation
    }
}
