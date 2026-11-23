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

import org.apache.kafka.clients.consumer.ConsumerRecord;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

/**
 * Configs of the {@code :connect:test-plugins} connectors as ducktape's MockSource, MockSink,
 * VerifiableSource and VerifiableSink helpers create them (tests/kafkatest/services/connect.py).
 * The workers need {@code KafkaConnectContainer.withTestPlugins()}.
 */
public final class TestConnectors {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Envelope> ENVELOPE = new TypeReference<>() { };
    public static final String MOCK_SOURCE = "mock-source";
    public static final String MOCK_SINK = "mock-sink";
    public static final String VERIFIABLE_SOURCE = "verifiable-source";
    public static final String VERIFIABLE_SINK = "verifiable-sink";

    private TestConnectors() {
    }

    /** MockSourceConnector failing as {@code mode} says ({@code connector-failure}, {@code task-failure}) after {@code delaySec}. */
    public static Map<String, String> mockSource(String mode, int delaySec) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("name", MOCK_SOURCE);
        config.put("connector.class", "org.apache.kafka.connect.tools.MockSourceConnector");
        config.put("tasks.max", "1");
        config.put("mock_mode", mode);
        config.put("delay_ms", String.valueOf(delaySec * 1000));
        return config;
    }

    /** MockSinkConnector on {@code topic}, failing as {@code mode} says after {@code delaySec}. */
    public static Map<String, String> mockSink(String topic, String mode, int delaySec, String groupProtocol) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("name", MOCK_SINK);
        config.put("connector.class", "org.apache.kafka.connect.tools.MockSinkConnector");
        config.put("tasks.max", "1");
        config.put("topics", topic);
        config.put("mock_mode", mode);
        config.put("delay_ms", String.valueOf(delaySec * 1000));
        config.put("consumer.override.group.protocol", groupProtocol);
        return config;
    }

    /** VerifiableSourceConnector writing numbered records to {@code topic} at 1000 a second. */
    public static Map<String, String> verifiableSource(String topic) {
        return verifiableSource(topic, 1, 1000, false);
    }

    /**
     * VerifiableSourceConnector with {@code tasks} tasks, each writing records numbered from 0
     * ({@code seqno}) at {@code throughput} a second, with the whole record in the value
     * ({@code task}, {@code seqno}) when {@code completeRecords}.
     */
    public static Map<String, String> verifiableSource(String topic, int tasks, int throughput, boolean completeRecords) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("name", VERIFIABLE_SOURCE);
        config.put("connector.class", "org.apache.kafka.connect.tools.VerifiableSourceConnector");
        config.put("tasks.max", String.valueOf(tasks));
        config.put("topic", topic);
        config.put("throughput", String.valueOf(throughput));
        config.put("complete.record.data", String.valueOf(completeRecords));
        return config;
    }

    /** VerifiableSinkConnector reading {@code topic}. */
    public static Map<String, String> verifiableSink(String topic, String groupProtocol) {
        return verifiableSink(topic, 1, groupProtocol);
    }

    /** VerifiableSinkConnector with {@code tasks} tasks reading {@code topic}. */
    public static Map<String, String> verifiableSink(String topic, int tasks, String groupProtocol) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("name", VERIFIABLE_SINK);
        config.put("connector.class", "org.apache.kafka.connect.tools.VerifiableSinkConnector");
        config.put("tasks.max", String.valueOf(tasks));
        config.put("topics", topic);
        config.put("consumer.override.group.protocol", groupProtocol);
        return config;
    }

    /** ducktape's connect-file-source.properties: FileStreamSourceConnector reading {@code file} into {@code topic}. */
    public static Map<String, String> fileSource(String file, String topic) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("name", "local-file-source");
        config.put("connector.class", "org.apache.kafka.connect.file.FileStreamSourceConnector");
        config.put("tasks.max", "1");
        config.put("file", file);
        config.put("topic", topic);
        config.put("errors.log.enable", "true");
        config.put("errors.log.include.messages", "true");
        config.put("errors.tolerance", "none");
        return config;
    }

    /** ducktape's connect-file-sink.properties: FileStreamSinkConnector writing {@code topic} to {@code file}. */
    public static Map<String, String> fileSink(String file, String topic, String groupProtocol) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("name", "local-file-sink");
        config.put("connector.class", "org.apache.kafka.connect.file.FileStreamSinkConnector");
        config.put("tasks.max", "1");
        config.put("file", file);
        config.put("topics", topic);
        config.put("key.converter.schemas.enable", "True");
        config.put("value.converter.schemas.enable", "True");
        config.put("errors.log.enable", "true");
        config.put("errors.log.include.messages", "true");
        config.put("errors.tolerance", "none");
        config.put("consumer.override.group.protocol", groupProtocol);
        return config;
    }

    /**
     * ducktape's sequence number checks of test_bounce and test_exactly_once_source for one side
     * ({@code label}: source or sink), per task: no gap below the highest seqno, no duplicate
     * unless {@code allowDuplicates}. Returns the errors and records each task's highest seqno in
     * {@code maxByTask}.
     */
    public static List<String> seqnoErrors(String label, Map<Integer, List<Long>> seqnosByTask, int tasks, boolean allowDuplicates,
                                           Map<Integer, Long> maxByTask) {
        List<String> errors = new ArrayList<>();
        for (int task = 0; task < tasks; task++) {
            List<Long> seqnos = seqnosByTask.getOrDefault(task, List.of());
            long max = seqnos.stream().mapToLong(Long::longValue).max().orElse(0);
            maxByTask.put(task, max);
            Set<Long> seen = new HashSet<>(seqnos);
            List<Long> missing = LongStream.range(0, max).filter(seqno -> !seen.contains(seqno)).boxed().collect(Collectors.toList());
            if (!missing.isEmpty()) {
                errors.add("Found missing " + label + " sequence numbers for task " + task + ": " + missing);
            }
            if (!allowDuplicates && seen.size() != seqnos.size()) {
                Map<Long, Long> counts = seqnos.stream().collect(Collectors.groupingBy(seqno -> seqno, TreeMap::new, Collectors.counting()));
                List<Long> duplicates = counts.entrySet().stream().filter(e -> e.getValue() > 1).map(Map.Entry::getKey).collect(Collectors.toList());
                errors.add("Found duplicate " + label + " sequence numbers for task " + task + ": " + duplicates);
            }
        }
        return errors;
    }

    /** {@code seqno} by {@code task} from the verifiable connectors' records. */
    public static Map<Integer, List<Long>> seqnosByTask(List<Map<String, Object>> records) {
        return records.stream().collect(Collectors.groupingBy(
            record -> ((Number) record.get("task")).intValue(),
            Collectors.mapping(record -> ((Number) record.get("seqno")).longValue(), Collectors.toList())));
    }

    /**
     * The {@code payload} of each value a VerifiableSourceConnector with {@code complete.record.data}
     * wrote through the JsonConverter ({@code task}, {@code seqno}...), what ducktape's
     * test_exactly_once_source reads back with {@code json.loads}.
     */
    public static List<Map<String, Object>> completeRecordPayloads(List<ConsumerRecord<String, String>> records) {
        List<Map<String, Object>> payloads = new ArrayList<>();
        for (ConsumerRecord<String, String> record : records) {
            try {
                payloads.add(MAPPER.readValue(record.value(), ENVELOPE).payload);
            } catch (JsonProcessingException e) {
                throw new IllegalStateException("Not a JsonConverter envelope at offset " + record.offset() + ": " + record.value(), e);
            }
        }
        return payloads;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private static final class Envelope {
        public Map<String, Object> payload;
    }
}
