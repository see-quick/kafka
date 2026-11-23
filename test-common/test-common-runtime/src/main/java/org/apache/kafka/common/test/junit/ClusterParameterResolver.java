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

import org.apache.kafka.common.test.api.ClusterParameter;
import org.apache.kafka.common.test.api.Param;

import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolutionException;
import org.junit.jupiter.api.extension.ParameterResolver;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;

/**
 * Resolves test method parameters annotated with {@link Param} to this invocation's
 * {@link ClusterParameter} value, converted to the parameter's type.
 */
public class ClusterParameterResolver implements ParameterResolver {
    private final Map<String, String> parameters;

    public ClusterParameterResolver(Map<String, String> parameters) {
        this.parameters = parameters;
    }

    @Override
    public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
        return parameterContext.isAnnotated(Param.class);
    }

    @Override
    public Object resolveParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
        String name = parameterContext.findAnnotation(Param.class).orElseThrow().value();
        String value = parameters.get(name);
        if (value == null) {
            throw new ParameterResolutionException("No @ClusterParameter named '" + name + "', the test declares " + parameters.keySet());
        }
        return convert(value, parameterContext.getParameter().getType(), name);
    }

    static Object convert(String value, Class<?> type, String name) {
        if (type == String.class) {
            return value;
        }
        if (type == boolean.class || type == Boolean.class) {
            if (!value.equalsIgnoreCase("true") && !value.equalsIgnoreCase("false")) {
                throw new ParameterResolutionException("@ClusterParameter " + name + "=" + value + " is not a boolean");
            }
            return Boolean.parseBoolean(value);
        }
        if (type == int.class || type == Integer.class) {
            return Integer.parseInt(value);
        }
        if (type == long.class || type == Long.class) {
            return Long.parseLong(value);
        }
        if (type.isEnum()) {
            String constant = value.toUpperCase(Locale.ROOT);
            return Arrays.stream(type.getEnumConstants())
                .filter(c -> ((Enum<?>) c).name().equals(constant))
                .findFirst()
                .orElseThrow(() -> new ParameterResolutionException("@ClusterParameter " + name + "=" + value
                    + " is not a constant of " + type.getSimpleName()));
        }
        throw new ParameterResolutionException("@Param supports String, boolean, int, long and enums, not " + type.getName());
    }
}
