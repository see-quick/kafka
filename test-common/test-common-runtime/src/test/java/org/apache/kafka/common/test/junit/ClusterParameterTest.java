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
import org.apache.kafka.common.test.api.ClusterSystemTest;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ParameterResolutionException;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class ClusterParameterTest {

    enum FailureMode { CLEAN_BOUNCE, HARD_BOUNCE }

    @ClusterSystemTest(parameters = {
        @ClusterParameter(name = "failureMode", values = {"clean_bounce", "hard_bounce"}),
        @ClusterParameter(name = "checkOrder", values = {"true", "false"})
    })
    private void twoParameters() {
    }

    @ClusterSystemTest
    private void noParameters() {
    }

    @ClusterSystemTest(parameters = {
        @ClusterParameter(name = "a", values = {"1"}),
        @ClusterParameter(name = "a", values = {"2"})
    })
    private void duplicateName() {
    }

    @ClusterSystemTest(parameters = @ClusterParameter(name = "version", values = "3.7", valuesSource = "moreVersions"))
    private void valuesFromSource() {
    }

    @ClusterSystemTest(parameters = @ClusterParameter(name = "version", valuesSource = "noVersions"))
    private void emptySource() {
    }

    private static ClusterParameter[] parametersOf(String method) throws NoSuchMethodException {
        return ClusterParameterTest.class.getDeclaredMethod(method).getAnnotation(ClusterSystemTest.class).parameters();
    }

    @Test
    public void testCombinationsCrossEveryValue() throws Exception {
        assertEquals(List.of(
            Map.of("failureMode", "clean_bounce", "checkOrder", "true"),
            Map.of("failureMode", "clean_bounce", "checkOrder", "false"),
            Map.of("failureMode", "hard_bounce", "checkOrder", "true"),
            Map.of("failureMode", "hard_bounce", "checkOrder", "false")),
            ClusterTestExtensions.parameterCombinations(parametersOf("twoParameters")));
    }

    @Test
    public void testNoParametersIsOneEmptyCombination() throws Exception {
        assertEquals(List.of(Map.of()), ClusterTestExtensions.parameterCombinations(parametersOf("noParameters")));
    }

    @Test
    public void testDuplicateNamesAreRejected() {
        assertThrows(IllegalStateException.class, () -> ClusterTestExtensions.parameterCombinations(parametersOf("duplicateName")));
    }

    @Test
    public void testValuesSourceAddsToValues() throws Exception {
        assertEquals(List.of(Map.of("version", "3.7"), Map.of("version", "3.9"), Map.of("version", "4.0")),
            ClusterTestExtensions.parameterCombinations(parametersOf("valuesFromSource"),
                source -> "moreVersions".equals(source) ? new String[] {"3.9", "4.0"} : new String[0]));
    }

    @Test
    public void testEmptyValuesSourceIsRejected() {
        assertThrows(IllegalStateException.class,
            () -> ClusterTestExtensions.parameterCombinations(parametersOf("emptySource"), source -> new String[0]));
    }

    @Test
    public void testConversion() {
        assertEquals("x", ClusterParameterResolver.convert("x", String.class, "p"));
        assertEquals(true, ClusterParameterResolver.convert("TRUE", boolean.class, "p"));
        assertEquals(42, ClusterParameterResolver.convert("42", int.class, "p"));
        assertEquals(FailureMode.HARD_BOUNCE, ClusterParameterResolver.convert("hard_bounce", FailureMode.class, "p"));
        assertThrows(ParameterResolutionException.class, () -> ClusterParameterResolver.convert("maybe", boolean.class, "p"));
        assertThrows(ParameterResolutionException.class, () -> ClusterParameterResolver.convert("soft", FailureMode.class, "p"));
    }
}
