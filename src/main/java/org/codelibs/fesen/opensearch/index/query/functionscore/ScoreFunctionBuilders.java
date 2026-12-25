/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.codelibs.fesen.opensearch.index.query.functionscore;

import org.codelibs.fesen.opensearch.common.Nullable;
import org.codelibs.fesen.opensearch.script.Script;
import org.codelibs.fesen.opensearch.script.ScriptType;

import static java.util.Collections.emptyMap;

/**
 * Static method aliases for constructors of known {@link ScoreFunctionBuilder}s.
 *
 * @opensearch.internal
 */
public class ScoreFunctionBuilders {
    /**
     * Creates a new ScoreFunctionBuilders.
     */
    public ScoreFunctionBuilders() {
    }

    /**
     * Runs exponential decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @return the value
     */
    public static ExponentialDecayFunctionBuilder exponentialDecayFunction(String fieldName, Object origin, Object scale) {
        return new ExponentialDecayFunctionBuilder(fieldName, origin, scale, null);
    }

    /**
     * Runs exponential decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param functionName the function name
     * @return the value
     */
    public static ExponentialDecayFunctionBuilder exponentialDecayFunction(
        String fieldName,
        Object origin,
        Object scale,
        @Nullable String functionName
    ) {
        return new ExponentialDecayFunctionBuilder(fieldName, origin, scale, null, functionName);
    }

    /**
     * Runs exponential decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @return the value
     */
    public static ExponentialDecayFunctionBuilder exponentialDecayFunction(String fieldName, Object origin, Object scale, Object offset) {
        return new ExponentialDecayFunctionBuilder(fieldName, origin, scale, offset);
    }

    /**
     * Runs exponential decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @param functionName the function name
     * @return the value
     */
    public static ExponentialDecayFunctionBuilder exponentialDecayFunction(
        String fieldName,
        Object origin,
        Object scale,
        Object offset,
        @Nullable String functionName
    ) {
        return new ExponentialDecayFunctionBuilder(fieldName, origin, scale, offset, functionName);
    }

    /**
     * Runs exponential decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @param decay the decay
     * @return the value
     */
    public static ExponentialDecayFunctionBuilder exponentialDecayFunction(
        String fieldName,
        Object origin,
        Object scale,
        Object offset,
        double decay
    ) {
        return new ExponentialDecayFunctionBuilder(fieldName, origin, scale, offset, decay);
    }

    /**
     * Runs exponential decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @param decay the decay
     * @param functionName the function name
     * @return the value
     */
    public static ExponentialDecayFunctionBuilder exponentialDecayFunction(
        String fieldName,
        Object origin,
        Object scale,
        Object offset,
        double decay,
        @Nullable String functionName
    ) {
        return new ExponentialDecayFunctionBuilder(fieldName, origin, scale, offset, decay, functionName);
    }

    /**
     * Runs gauss decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @return the value
     */
    public static GaussDecayFunctionBuilder gaussDecayFunction(String fieldName, Object origin, Object scale) {
        return new GaussDecayFunctionBuilder(fieldName, origin, scale, null);
    }

    /**
     * Runs gauss decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param functionName the function name
     * @return the value
     */
    public static GaussDecayFunctionBuilder gaussDecayFunction(
        String fieldName,
        Object origin,
        Object scale,
        @Nullable String functionName
    ) {
        return new GaussDecayFunctionBuilder(fieldName, origin, scale, null, functionName);
    }

    /**
     * Runs gauss decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @return the value
     */
    public static GaussDecayFunctionBuilder gaussDecayFunction(String fieldName, Object origin, Object scale, Object offset) {
        return new GaussDecayFunctionBuilder(fieldName, origin, scale, offset);
    }

    /**
     * Runs gauss decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @param decay the decay
     * @return the value
     */
    public static GaussDecayFunctionBuilder gaussDecayFunction(String fieldName, Object origin, Object scale, Object offset, double decay) {
        return new GaussDecayFunctionBuilder(fieldName, origin, scale, offset, decay);
    }

    /**
     * Runs gauss decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @param decay the decay
     * @param functionName the function name
     * @return the value
     */
    public static GaussDecayFunctionBuilder gaussDecayFunction(
        String fieldName,
        Object origin,
        Object scale,
        Object offset,
        double decay,
        @Nullable String functionName
    ) {
        return new GaussDecayFunctionBuilder(fieldName, origin, scale, offset, decay, functionName);
    }

    /**
     * Runs linear decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param functionName the function name
     * @return the value
     */
    public static LinearDecayFunctionBuilder linearDecayFunction(
        String fieldName,
        Object origin,
        Object scale,
        @Nullable String functionName
    ) {
        return new LinearDecayFunctionBuilder(fieldName, origin, scale, null, functionName);
    }

    /**
     * Runs linear decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @return the value
     */
    public static LinearDecayFunctionBuilder linearDecayFunction(String fieldName, Object origin, Object scale) {
        return new LinearDecayFunctionBuilder(fieldName, origin, scale, null);
    }

    /**
     * Runs linear decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @return the value
     */
    public static LinearDecayFunctionBuilder linearDecayFunction(String fieldName, Object origin, Object scale, Object offset) {
        return new LinearDecayFunctionBuilder(fieldName, origin, scale, offset);
    }

    /**
     * Runs linear decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @param functionName the function name
     * @return the value
     */
    public static LinearDecayFunctionBuilder linearDecayFunction(
        String fieldName,
        Object origin,
        Object scale,
        Object offset,
        @Nullable String functionName
    ) {
        return new LinearDecayFunctionBuilder(fieldName, origin, scale, offset, functionName);
    }

    /**
     * Runs linear decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @param decay the decay
     * @return the value
     */
    public static LinearDecayFunctionBuilder linearDecayFunction(
        String fieldName,
        Object origin,
        Object scale,
        Object offset,
        double decay
    ) {
        return new LinearDecayFunctionBuilder(fieldName, origin, scale, offset, decay);
    }

    /**
     * Runs linear decay function.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @param decay the decay
     * @param functionName the function name
     * @return the value
     */
    public static LinearDecayFunctionBuilder linearDecayFunction(
        String fieldName,
        Object origin,
        Object scale,
        Object offset,
        double decay,
        @Nullable String functionName
    ) {
        return new LinearDecayFunctionBuilder(fieldName, origin, scale, offset, decay, functionName);
    }

    /**
     * Sets the script function.
     *
     * @param script the script
     * @return the value
     */
    public static ScriptScoreFunctionBuilder scriptFunction(Script script) {
        return scriptFunction(script, null);
    }

    /**
     * Sets the script function.
     *
     * @param script the script
     * @return the value
     */
    public static ScriptScoreFunctionBuilder scriptFunction(String script) {
        return scriptFunction(script, null);
    }

    /**
     * Runs script function.
     *
     * @param script the script
     * @param functionName the function name
     * @return the value
     */
    public static ScriptScoreFunctionBuilder scriptFunction(Script script, @Nullable String functionName) {
        return new ScriptScoreFunctionBuilder(script, functionName);
    }

    /**
     * Runs script function.
     *
     * @param script the script
     * @param functionName the function name
     * @return the value
     */
    public static ScriptScoreFunctionBuilder scriptFunction(String script, @Nullable String functionName) {
        return new ScriptScoreFunctionBuilder(new Script(ScriptType.INLINE, Script.DEFAULT_SCRIPT_LANG, script, emptyMap()), functionName);
    }


    /**
     * Returns the random function.
     *
     * @return the random function
     */
    public static RandomScoreFunctionBuilder randomFunction() {
        return randomFunction(null);
    }

    /**
     * Returns the weight factor function.
     *
     * @param weight the weight
     * @return the weight factor function
     */
    public static WeightBuilder weightFactorFunction(float weight) {
        return weightFactorFunction(weight, null);
    }

    /**
     * Returns the field value factor function.
     *
     * @param fieldName the field name
     * @return the field value factor function
     */
    public static FieldValueFactorFunctionBuilder fieldValueFactorFunction(String fieldName) {
        return fieldValueFactorFunction(fieldName, null);
    }

    /**
     * Returns the random function.
     *
     * @param functionName the function name
     * @return the random function
     */
    public static RandomScoreFunctionBuilder randomFunction(@Nullable String functionName) {
        return new RandomScoreFunctionBuilder(functionName);
    }

    /**
     * Returns the weight factor function.
     *
     * @param weight the weight
     * @param functionName the function name
     * @return the weight factor function
     */
    public static WeightBuilder weightFactorFunction(float weight, @Nullable String functionName) {
        return (WeightBuilder) (new WeightBuilder(functionName).setWeight(weight));
    }

    /**
     * Returns the field value factor function.
     *
     * @param fieldName the field name
     * @param functionName the function name
     * @return the field value factor function
     */
    public static FieldValueFactorFunctionBuilder fieldValueFactorFunction(String fieldName, @Nullable String functionName) {
        return new FieldValueFactorFunctionBuilder(fieldName, functionName);
    }
}
