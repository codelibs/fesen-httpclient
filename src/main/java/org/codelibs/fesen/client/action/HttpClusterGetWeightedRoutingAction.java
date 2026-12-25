/*
 * Copyright 2012-2025 CodeLibs Project and the Others.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language
 * governing permissions and limitations under the License.
 */
package org.codelibs.fesen.client.action;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.get.ClusterGetWeightedRoutingAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.get.ClusterGetWeightedRoutingRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.get.ClusterGetWeightedRoutingResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the get weighted routing API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpClusterGetWeightedRoutingAction extends HttpAction {

    /** The get weighted routing action definition. */
    protected final ClusterGetWeightedRoutingAction action;

    /**
     * Creates a new HttpClusterGetWeightedRoutingAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the get weighted routing action definition
     */
    public HttpClusterGetWeightedRoutingAction(final HttpClient client, final ClusterGetWeightedRoutingAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the get weighted routing request asynchronously and notifies the listener with the result.
     *
     * @param request the get weighted routing request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final ClusterGetWeightedRoutingRequest request, final ActionListener<ClusterGetWeightedRoutingResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(ClusterGetWeightedRoutingResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the get weighted routing request.
     *
     * @param request the get weighted routing request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final ClusterGetWeightedRoutingRequest request) {
        final CurlRequest curlRequest =
                client.getCurlRequest(GET, "/_cluster/routing/awareness/" + UrlUtils.encode(request.getAwarenessAttribute()) + "/weights");
        if (request.local()) {
            curlRequest.param("local", "true");
        }
        return curlRequest;
    }
}
