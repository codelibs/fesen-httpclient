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

import java.util.LinkedHashMap;
import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.client.util.XContentUtils;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.put.ClusterAddWeightedRoutingAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.put.ClusterPutWeightedRoutingRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.put.ClusterPutWeightedRoutingResponse;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the put weighted routing API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpClusterPutWeightedRoutingAction extends HttpAction {

    /** The put weighted routing action definition. */
    protected final ClusterAddWeightedRoutingAction action;

    /**
     * Creates a new HttpClusterPutWeightedRoutingAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the put weighted routing action definition
     */
    public HttpClusterPutWeightedRoutingAction(final HttpClient client, final ClusterAddWeightedRoutingAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the put weighted routing request asynchronously and notifies the listener with the result.
     *
     * @param request the put weighted routing request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final ClusterPutWeightedRoutingRequest request, final ActionListener<ClusterPutWeightedRoutingResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(new ClusterPutWeightedRoutingResponse(AcknowledgedResponse.fromXContent(parser).isAcknowledged()));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the put weighted routing request.
     *
     * @param request the put weighted routing request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final ClusterPutWeightedRoutingRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(PUT,
                "/_cluster/routing/awareness/" + UrlUtils.encode(request.getWeightedRouting().attributeName()) + "/weights");
        final Map<String, String> weights = new LinkedHashMap<>();
        request.getWeightedRouting().weights().forEach((name, weight) -> weights.put(name, weight.toString()));
        curlRequest
                .body(XContentUtils.toJson((builder, params) -> builder.field("weights", weights).field("_version", request.getVersion())));
        return curlRequest;
    }
}
