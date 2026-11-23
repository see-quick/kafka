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
import com.github.dockerjava.api.model.Frame;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.OutputFrame;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Turns a container's output into test log lines that read like one log: one line per line the
 * container printed, prefixed with the container's name ({@code kafka-1 | ...}), at the level the
 * container's own log line carries, so that grepping the report for a node, for {@code ERROR} or
 * for a message finds whole lines. Testcontainers hands output over in frames, and a frame can
 * hold several lines or end mid-line; both are taken care of here.
 */
public final class ContainerLogs {
    // The level of a log4j line ("[2026-10-22 08:57:29,148] WARN ..."), or of a tool's
    // "WARN ..."/"ERROR ..." line without a timestamp.
    private static final Pattern LEVEL = Pattern.compile("^(?:\\[[^]]*]\\s+)?(TRACE|DEBUG|INFO|WARN|ERROR|FATAL)\\b");
    // The timestamp a log4j line starts with. The test log prints its own (in UTC, like the
    // containers), so the line keeps only one.
    private static final Pattern LEADING_TIMESTAMP = Pattern.compile("^\\[\\d{4}-\\d{2}-\\d{2} [\\d:,.]+]\\s+");

    private ContainerLogs() {
    }

    /**
     * The last {@code count} lines a container printed, stdout and stderr interleaved. Unlike
     * {@code getLogs()}, which streams the whole log and stalls on one of a million lines, this
     * reads only the tail.
     */
    public static String tail(GenericContainer<?> container, int count, Duration timeout) {
        StringBuilder output = new StringBuilder();
        ResultCallback.Adapter<Frame> callback = new ResultCallback.Adapter<>() {
            @Override
            public void onNext(Frame frame) {
                output.append(new String(frame.getPayload(), StandardCharsets.UTF_8));
            }
        };
        try {
            container.getDockerClient().logContainerCmd(container.getContainerId())
                .withStdOut(true)
                .withStdErr(true)
                .withTail(count)
                .exec(callback)
                .awaitCompletion(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return output.toString();
    }

    /** A log consumer writing every line {@code source} prints to logger {@code loggerName}. */
    public static Consumer<OutputFrame> toLogger(String loggerName, String source) {
        Logger log = LoggerFactory.getLogger(loggerName);
        return new LineSplitter(line -> log(log, source, line, levelOf(line, Level.INFO)));
    }

    /**
     * Logs one line of {@code source}'s output as {@code <source> | <line>} at {@code level},
     * without the line's own leading timestamp.
     */
    public static void log(Logger log, String source, String line, Level level) {
        line = withoutTimestamp(line);
        switch (level) {
            case ERROR:
                log.error("{} | {}", source, line);
                break;
            case WARN:
                log.warn("{} | {}", source, line);
                break;
            case DEBUG:
                log.debug("{} | {}", source, line);
                break;
            case TRACE:
                log.trace("{} | {}", source, line);
                break;
            default:
                log.info("{} | {}", source, line);
        }
    }

    /** {@code line} without the timestamp a log4j line starts with, if it has one. */
    static String withoutTimestamp(String line) {
        return LEADING_TIMESTAMP.matcher(line).replaceFirst("");
    }

    /** The level the line's own log statement carries, or {@code fallback} for plain output. */
    public static Level levelOf(String line, Level fallback) {
        Matcher matcher = LEVEL.matcher(line);
        if (!matcher.find()) {
            return fallback;
        }
        String level = matcher.group(1);
        return "FATAL".equals(level) ? Level.ERROR : Level.valueOf(level);
    }

    /**
     * Reassembles lines from output frames, separately for stdout and stderr, and hands each
     * complete, non-blank line on. A frame can carry several lines, or part of one.
     */
    public static final class LineSplitter implements Consumer<OutputFrame> {
        private final Consumer<String> lineConsumer;
        private final StringBuilder stdout = new StringBuilder();
        private final StringBuilder stderr = new StringBuilder();

        public LineSplitter(Consumer<String> lineConsumer) {
            this.lineConsumer = lineConsumer;
        }

        @Override
        public void accept(OutputFrame frame) {
            for (String line : lines(frame)) {
                lineConsumer.accept(line);
            }
        }

        /** The complete lines this frame finishes, in order; an END frame flushes what is left. */
        public synchronized List<String> lines(OutputFrame frame) {
            List<String> lines = new ArrayList<>();
            StringBuilder buffer = frame.getType() == OutputFrame.OutputType.STDERR ? stderr : stdout;
            if (frame.getType() == OutputFrame.OutputType.END) {
                flush(stdout, lines);
                flush(stderr, lines);
                return lines;
            }
            String text = frame.getUtf8String();
            if (text == null) {
                return lines;
            }
            buffer.append(text);
            int newline;
            while ((newline = buffer.indexOf("\n")) >= 0) {
                add(buffer.substring(0, newline), lines);
                buffer.delete(0, newline + 1);
            }
            return lines;
        }

        private static void flush(StringBuilder buffer, List<String> lines) {
            add(buffer.toString(), lines);
            buffer.setLength(0);
        }

        private static void add(String line, List<String> lines) {
            String trimmed = line.endsWith("\r") ? line.substring(0, line.length() - 1) : line;
            if (!trimmed.isBlank()) {
                lines.add(trimmed);
            }
        }
    }
}
