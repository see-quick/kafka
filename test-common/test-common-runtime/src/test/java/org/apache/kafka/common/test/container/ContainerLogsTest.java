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

import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.event.Level;
import org.testcontainers.containers.output.OutputFrame;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

public class ContainerLogsTest {

    private static OutputFrame stdout(String text) {
        return new OutputFrame(OutputFrame.OutputType.STDOUT, text.getBytes(StandardCharsets.UTF_8));
    }

    private static OutputFrame stderr(String text) {
        return new OutputFrame(OutputFrame.OutputType.STDERR, text.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void testFrameWithSeveralLinesIsSplit() {
        var splitter = new ContainerLogs.LineSplitter(line -> { });
        assertEquals(List.of("first", "second", "third"), splitter.lines(stdout("first\nsecond\nthird\n")));
    }

    @Test
    void testLineSpanningFramesIsJoined() {
        var splitter = new ContainerLogs.LineSplitter(line -> { });
        assertEquals(List.of(), splitter.lines(stdout("[2026-10-23] INFO Kafka ")));
        assertEquals(List.of(), splitter.lines(stdout("Server ")));
        assertEquals(List.of("[2026-10-23] INFO Kafka Server started", "next"),
            splitter.lines(stdout("started\nnext\npartial")));
    }

    @Test
    void testStdoutAndStderrAreBufferedSeparately() {
        var splitter = new ContainerLogs.LineSplitter(line -> { });
        assertEquals(List.of(), splitter.lines(stdout("out-")));
        assertEquals(List.of(), splitter.lines(stderr("err-")));
        assertEquals(List.of("out-line"), splitter.lines(stdout("line\n")));
        assertEquals(List.of("err-line"), splitter.lines(stderr("line\n")));
    }

    @Test
    void testEndFrameFlushesUnterminatedLines() {
        var splitter = new ContainerLogs.LineSplitter(line -> { });
        splitter.lines(stdout("last words"));
        splitter.lines(stderr("last error"));
        assertEquals(List.of("last words", "last error"), splitter.lines(OutputFrame.END));
        assertEquals(List.of(), splitter.lines(OutputFrame.END));
    }

    @Test
    void testBlankLinesAndCarriageReturnsAreDropped() {
        var splitter = new ContainerLogs.LineSplitter(line -> { });
        assertEquals(List.of("windows line", "after blank"), splitter.lines(stdout("windows line\r\n\n   \nafter blank\n")));
    }

    @Test
    void testSplitterHandsEveryLineToItsConsumer() {
        List<String> seen = new ArrayList<>();
        var splitter = new ContainerLogs.LineSplitter(seen::add);
        splitter.accept(stdout("a\nb"));
        splitter.accept(stdout("c\n"));
        assertEquals(List.of("a", "bc"), seen);
    }

    @Test
    void testLevelOfLog4jLine() {
        assertEquals(Level.WARN, ContainerLogs.levelOf("[2026-10-23 07:44:58,818] WARN [RaftManager id=0] Connection lost", Level.INFO));
        assertEquals(Level.ERROR, ContainerLogs.levelOf("[2026-10-23 07:44:58,818] ERROR Fatal error during startup", Level.INFO));
        assertEquals(Level.DEBUG, ContainerLogs.levelOf("[2026-10-23 07:44:58,818] DEBUG detail", Level.INFO));
    }

    @Test
    void testLevelOfLineWithoutTimestamp() {
        assertEquals(Level.WARN, ContainerLogs.levelOf("WARN Option --producer.config is deprecated", Level.INFO));
    }

    @Test
    void testFatalMapsToError() {
        assertEquals(Level.ERROR, ContainerLogs.levelOf("[2026-10-23 07:44:58,818] FATAL broken", Level.INFO));
    }

    @Test
    void testPlainOutputGetsFallback() {
        assertEquals(Level.INFO, ContainerLogs.levelOf("===> Configuring ...", Level.INFO));
        assertEquals(Level.ERROR, ContainerLogs.levelOf("Exception in thread main", Level.ERROR));
        // A level word later in the line is the message's content, not the line's level.
        assertEquals(Level.INFO, ContainerLogs.levelOf("Retrying after ERROR from broker", Level.INFO));
        assertEquals(Level.INFO, ContainerLogs.levelOf("WARNING: not a log4j level", Level.INFO));
    }

    @Test
    void testLeadingTimestampIsDropped() {
        assertEquals("WARN [RaftManager id=0] Connection lost",
            ContainerLogs.withoutTimestamp("[2026-10-23 07:44:58,818] WARN [RaftManager id=0] Connection lost"));
        assertEquals("===> Configuring ...", ContainerLogs.withoutTimestamp("===> Configuring ..."));
        // Only a leading timestamp, and only a timestamp: a bracketed prefix stays.
        assertEquals("[RaftManager id=0] at [2026-10-23 07:44:58,818]",
            ContainerLogs.withoutTimestamp("[RaftManager id=0] at [2026-10-23 07:44:58,818]"));
    }

    @Test
    void testLogDropsTimestamp() {
        Logger log = mock(Logger.class);
        ContainerLogs.log(log, "kafka-0", "[2026-10-23 07:44:58,818] WARN Connection lost", Level.WARN);
        verify(log).warn("{} | {}", "kafka-0", "WARN Connection lost");
        verifyNoMoreInteractions(log);
    }

    @Test
    void testLogUsesGivenLevelAndPrefix() {
        Logger log = mock(Logger.class);
        ContainerLogs.log(log, "kafka-1", "line one", Level.WARN);
        ContainerLogs.log(log, "kafka-1", "line two", Level.ERROR);
        ContainerLogs.log(log, "kafka-1", "line three", Level.INFO);
        ContainerLogs.log(log, "kafka-1", "line four", Level.DEBUG);
        ContainerLogs.log(log, "kafka-1", "line five", Level.TRACE);
        verify(log).warn("{} | {}", "kafka-1", "line one");
        verify(log).error("{} | {}", "kafka-1", "line two");
        verify(log).info("{} | {}", "kafka-1", "line three");
        verify(log).debug("{} | {}", "kafka-1", "line four");
        verify(log).trace("{} | {}", "kafka-1", "line five");
        verifyNoMoreInteractions(log);
    }
}
