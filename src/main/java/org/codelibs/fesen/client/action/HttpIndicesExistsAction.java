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
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.admin.indices.exists.indices.IndicesExistsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.exists.indices.IndicesExistsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.exists.indices.IndicesExistsResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;

/**
 * Handles the indices exists API over HTTP for OpenSearch/Elasticsearch,
 * checking whether one or more indices exist.
 */
public class HttpIndicesExistsAction extends HttpAction {

    /** The indices exists action. */
    protected final IndicesExistsAction action;

    /**
     * Creates a new HttpIndicesExistsAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the indices exists action
     */
    public HttpIndicesExistsAction(final HttpClient client, final IndicesExistsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the indices exists request and notifies the listener with the response.
     *
     * @param request the indices exists request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final IndicesExistsRequest request, final ActionListener<IndicesExistsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            // HEAD, so there is no body to tell an error from a result
            final int status = response.getHttpStatusCode();
            if (status == 200 || status == 404) {
                try {
                    listener.onResponse(new IndicesExistsResponse(status == 200));
                } catch (final Exception e) {
                    listener.onFailure(toOpenSearchException(response, e));
                }
            } else {
                listener.onFailure(toOpenSearchException(response, new OpenSearchException("Unexpected status: " + status)));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the curl request for the indices exists API.
     *
     * @param request the indices exists request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final IndicesExistsRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(HEAD, null, request.indices());
        if (request.local()) {
            curlRequest.param("local", "true");
        }
        appendIndicesOptions(curlRequest, request.indicesOptions(), new IndicesExistsRequest().indicesOptions());
        return curlRequest;
    }
}
