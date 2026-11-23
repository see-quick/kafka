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

import org.apache.kafka.common.test.container.KafkaConnectContainer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The Connect REST API of a distributed worker, as ducktape's {@code ConnectDistributedService}
 * calls it (tests/kafkatest/services/connect.py). Any worker of a Connect cluster answers for the
 * whole cluster, forwarding to the leader where it has to.
 */
public final class ConnectRestClient {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(60);

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private final String baseUrl;

    private ConnectRestClient(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    /** A client for {@code worker}'s REST API. */
    public static ConnectRestClient of(KafkaConnectContainer worker) {
        return new ConnectRestClient(worker.restUrl());
    }

    /** A non-2xx answer, with the status code the test can assert on, e.g. 409 for a duplicate connector. */
    public static final class ConnectRestException extends RuntimeException {
        private final int status;

        ConnectRestException(int status, String method, String path, String body) {
            super(method + " " + path + " returned " + status + ": " + body);
            this.status = status;
        }

        public int status() {
            return status;
        }
    }

    public List<String> listConnectors() {
        return get("/connectors", new TypeReference<>() { });
    }

    public List<Map<String, Object>> listConnectorPlugins() {
        return get("/connector-plugins", new TypeReference<>() { });
    }

    /** {@code PUT /connector-plugins/<class>/config/validate}: error count and every config definition. */
    public Map<String, Object> validateConfig(String connectorClass, Map<String, String> config) {
        return send("PUT", "/connector-plugins/" + encode(connectorClass) + "/config/validate", config, new TypeReference<>() { });
    }

    /** The names of the config definitions in a {@link #validateConfig} answer. */
    @SuppressWarnings("unchecked")
    public static Set<String> configNames(Map<String, Object> validation) {
        return ((List<Map<String, Object>>) validation.get("configs")).stream()
            .map(config -> String.valueOf(((Map<String, Object>) config.get("definition")).get("name")))
            .collect(Collectors.toSet());
    }

    /** {@code POST /connectors} with {@code name} and {@code config} split out of {@code config}, as ducktape's create_connector. */
    public Map<String, Object> createConnector(Map<String, String> config) {
        return send("POST", "/connectors", Map.of("name", config.get("name"), "config", config), new TypeReference<>() { });
    }

    public Map<String, Object> getConnector(String name) {
        return get("/connectors/" + encode(name), new TypeReference<>() { });
    }

    public Map<String, String> getConnectorConfig(String name) {
        return get("/connectors/" + encode(name) + "/config", new TypeReference<>() { });
    }

    public Map<String, Object> setConnectorConfig(String name, Map<String, String> config) {
        return send("PUT", "/connectors/" + encode(name) + "/config", config, new TypeReference<>() { });
    }

    public List<Map<String, Object>> getConnectorTasks(String name) {
        return get("/connectors/" + encode(name) + "/tasks", new TypeReference<>() { });
    }

    /** {@code GET /connectors/<name>/status}: the connector's and its tasks' states and workers. */
    public Map<String, Object> getConnectorStatus(String name) {
        return get("/connectors/" + encode(name) + "/status", new TypeReference<>() { });
    }

    public void deleteConnector(String name) {
        send("DELETE", "/connectors/" + encode(name), null, new TypeReference<Object>() { });
    }

    public void pauseConnector(String name) {
        send("PUT", "/connectors/" + encode(name) + "/pause", null, new TypeReference<Object>() { });
    }

    public void resumeConnector(String name) {
        send("PUT", "/connectors/" + encode(name) + "/resume", null, new TypeReference<Object>() { });
    }

    public void restartConnector(String name) {
        send("POST", "/connectors/" + encode(name) + "/restart", null, new TypeReference<Object>() { });
    }

    /** {@code POST /connectors/<name>/restart?includeTasks=...&onlyFailed=...}. */
    public void restartConnectorAndTasks(String name, boolean onlyFailed, boolean includeTasks) {
        send("POST", "/connectors/" + encode(name) + "/restart?includeTasks=" + includeTasks + "&onlyFailed=" + onlyFailed,
            null, new TypeReference<Object>() { });
    }

    public void restartTask(String name, int task) {
        send("POST", "/connectors/" + encode(name) + "/tasks/" + task + "/restart", null, new TypeReference<Object>() { });
    }

    /** {@code GET /admin/loggers}: every logger's level. */
    public Map<String, Map<String, Object>> getAllLoggers() {
        return get("/admin/loggers", new TypeReference<>() { });
    }

    /** {@code PUT /admin/loggers/<logger>?scope=...}, returning the loggers it changed. */
    public List<String> setLogLevel(String logger, String level, String scope) {
        String query = scope == null ? "" : "?scope=" + encode(scope);
        return send("PUT", "/admin/loggers/" + encode(logger) + query, Map.of("level", level), new TypeReference<>() { });
    }

    private <T> T get(String path, TypeReference<T> type) {
        return send("GET", path, null, type);
    }

    private <T> T send(String method, String path, Object body, TypeReference<T> type) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(baseUrl + path))
            .timeout(REQUEST_TIMEOUT)
            .header("Accept", "application/json");
        try {
            if (body == null) {
                request.method(method, HttpRequest.BodyPublishers.noBody());
            } else {
                request.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body)));
            }
            HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() / 100 != 2) {
                throw new ConnectRestException(response.statusCode(), method, path, response.body());
            }
            return response.body().isBlank() ? null : MAPPER.readValue(response.body(), type);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(method + " " + path + ": unexpected JSON", e);
        } catch (IOException e) {
            throw new IllegalStateException(method + " " + path + " failed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during " + method + " " + path, e);
        }
    }

    private static String encode(String segment) {
        return URLEncoder.encode(segment, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
