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
package org.apache.kafka.systemtests.utils.security;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.container.KafkaClientToolContainer;
import org.apache.kafka.systemtests.KafkaVersions;
import org.apache.kafka.systemtests.utils.security.AuthorizationUtils.ToolResult;

import java.util.List;
import java.util.Map;

/**
 * ducktape's {@code DelegationTokens} service: {@code kafka-delegation-tokens.sh} run with the
 * cluster's client credentials (the token's owner), and the SCRAM client configuration that
 * authenticates with a token ({@code tokenauth=true}).
 */
public final class DelegationTokenUtils {
    public static final String TOKEN_MECHANISM = "SCRAM-SHA-256";

    private DelegationTokenUtils() {
    }

    /** One line of the tool's token table. */
    public record Token(String tokenId, String hmac, String owner, String requester, String renewers,
                        String issueDate, String expiryDate, String maxDate) {
    }

    /** {@code --create --max-life-time-period <ms>} (-1 for the broker's maximum), returning the token printed. */
    public static Token create(ClusterInstance cluster, long maxLifeTimePeriodMs) throws Exception {
        ToolResult result = run(cluster, "--create", "--max-life-time-period", String.valueOf(maxLifeTimePeriodMs));
        requireSuccess(result);
        return parseLastLine(result.stdout());
    }

    /** {@code --renew --renew-time-period <ms> --hmac <hmac>}. */
    public static ToolResult renew(ClusterInstance cluster, String hmac, long renewTimePeriodMs) throws Exception {
        ToolResult result = run(cluster, "--renew", "--renew-time-period", String.valueOf(renewTimePeriodMs), "--hmac", hmac);
        requireSuccess(result);
        return result;
    }

    /** {@code --expire --expiry-time-period -1 --hmac <hmac>}: the token is invalid from now on. */
    public static ToolResult expire(ClusterInstance cluster, String hmac) throws Exception {
        ToolResult result = run(cluster, "--expire", "--expiry-time-period", "-1", "--hmac", hmac);
        requireSuccess(result);
        return result;
    }

    /** Client configuration authenticating with {@code token} over SASL_PLAINTEXT, ducktape's jaas_deleg.conf plus client.properties. */
    public static Map<String, Object> tokenClientConfig(Token token) {
        return Map.of(
            CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, SecurityProtocol.SASL_PLAINTEXT.name,
            SaslConfigs.SASL_MECHANISM, TOKEN_MECHANISM,
            SaslConfigs.SASL_JAAS_CONFIG, "org.apache.kafka.common.security.scram.ScramLoginModule required username=\""
                + token.tokenId() + "\" password=\"" + token.hmac() + "\" tokenauth=true;");
    }

    /** The container is named after the operation (the first argument) so each run keeps its own retained log. */
    private static ToolResult run(ClusterInstance cluster, String... args) throws Exception {
        try (KafkaClientToolContainer tool = KafkaClientToolContainer.commandLine(cluster, KafkaVersions.targetImage(),
                "kafka-delegation-tokens-" + args[0].replaceFirst("^-+", ""), "kafka-delegation-tokens.sh", "--command-config", args)) {
            return AuthorizationUtils.run(tool);
        }
    }

    /** ducktape's parse_delegation_token_out: the last line of the table on stdout, eight whitespace-separated columns. */
    static Token parseLastLine(List<String> stdout) {
        List<String> lines = stdout.stream().map(String::trim).filter(line -> !line.isEmpty()).toList();
        String last = lines.isEmpty() ? "" : lines.get(lines.size() - 1);
        String[] parts = last.split("\\s+");
        if (parts.length != 8) {
            throw new IllegalStateException("Could not parse a delegation token from '" + last + "', got " + parts.length + " columns:\n"
                + String.join("\n", stdout));
        }
        return new Token(parts[0], parts[1], parts[2], parts[3], parts[4], parts[5], parts[6], parts[7]);
    }

    private static void requireSuccess(ToolResult result) {
        if (!result.succeeded()) {
            throw new IllegalStateException("kafka-delegation-tokens.sh failed with exit code " + result.exitCode() + ":\n" + result.output());
        }
    }
}
