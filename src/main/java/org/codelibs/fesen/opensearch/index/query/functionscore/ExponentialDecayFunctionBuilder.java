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
import org.codelibs.fesen.opensearch.core.common.bytes.BytesReference;


/**
 * Foundation builder for an exponential decay
 *
 * @opensearch.internal
 */
public class ExponentialDecayFunctionBuilder extends DecayFunctionBuilder<ExponentialDecayFunctionBuilder> {
    /**
     * The NAME constant.
     */
    public static final String NAME = "exp";

    /**
     * Creates a new ExponentialDecayFunctionBuilder.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @param functionName the function name
     */
    public ExponentialDecayFunctionBuilder(String fieldName, Object origin, Object scale, Object offset, @Nullable String functionName) {
        super(fieldName, origin, scale, offset, functionName);
    }

    /**
     * Creates a new ExponentialDecayFunctionBuilder.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     */
    public ExponentialDecayFunctionBuilder(String fieldName, Object origin, Object scale, Object offset) {
        super(fieldName, origin, scale, offset);
    }

    /**
     * Creates a new ExponentialDecayFunctionBuilder.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @param decay the decay
     */
    public ExponentialDecayFunctionBuilder(String fieldName, Object origin, Object scale, Object offset, double decay) {
        super(fieldName, origin, scale, offset, decay);
    }

    /**
     * Creates a new ExponentialDecayFunctionBuilder.
     *
     * @param fieldName the field name
     * @param origin the origin
     * @param scale the scale
     * @param offset the offset
     * @param decay the decay
     * @param functionName the function name
     */
    public ExponentialDecayFunctionBuilder(
        String fieldName,
        Object origin,
        Object scale,
        Object offset,
        double decay,
        @Nullable String functionName
    ) {
        super(fieldName, origin, scale, offset, decay, functionName);
    }

    ExponentialDecayFunctionBuilder(String fieldName, BytesReference functionBytes) {
        super(fieldName, functionBytes);
    }


    @Override
    public String getName() {
        return NAME;
    }
}
