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
 *     http://www.apache.org/licenses/LICENSE-2.0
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

package org.codelibs.fesen.opensearch.action.admin.indices.get;

import org.codelibs.fesen.opensearch.action.support.clustermanager.info.ClusterInfoRequestBuilder;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.transport.client.OpenSearchClient;

/**
 * Transport request builder to get information about an index.
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class GetIndexRequestBuilder extends ClusterInfoRequestBuilder<GetIndexRequest, GetIndexResponse, GetIndexRequestBuilder> {

    /**
     * Creates a new GetIndexRequestBuilder.
     *
     * @param client the client
     * @param action the action
     * @param indices the indices
     */
    public GetIndexRequestBuilder(OpenSearchClient client, GetIndexAction action, String... indices) {
        super(client, action, new GetIndexRequest().indices(indices));
    }

    /**
     * Sets the features.
     *
     * @param features the features
     * @return the value
     */
    public GetIndexRequestBuilder setFeatures(GetIndexRequest.Feature... features) {
        request.features(features);
        return this;
    }

    /**
     * Adds the features.
     *
     * @param features the features
     * @return the value
     */
    public GetIndexRequestBuilder addFeatures(GetIndexRequest.Feature... features) {
        request.addFeatures(features);
        return this;
    }
}
