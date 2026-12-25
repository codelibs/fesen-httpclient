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
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.get.GetDecommissionStateAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.get.GetDecommissionStateRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.get.GetDecommissionStateResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the get decommission state API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpGetDecommissionStateAction extends HttpAction {

    /** The get decommission state action definition. */
    protected final GetDecommissionStateAction action;

    /**
     * Creates a new HttpGetDecommissionStateAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the get decommission state action definition
     */
    public HttpGetDecommissionStateAction(final HttpClient client, final GetDecommissionStateAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the get decommission state request asynchronously and notifies the listener with the result.
     *
     * @param request the get decommission state request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final GetDecommissionStateRequest request, final ActionListener<GetDecommissionStateResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(GetDecommissionStateResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the get decommission state request.
     *
     * @param request the get decommission state request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final GetDecommissionStateRequest request) {
        final CurlRequest curlRequest =
                client.getCurlRequest(GET, "/_cluster/decommission/awareness/" + UrlUtils.encode(request.attributeName()) + "/_status");
        return curlRequest;
    }
}
