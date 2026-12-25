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
import org.codelibs.fesen.opensearch.action.admin.indices.flush.FlushAction;
import org.codelibs.fesen.opensearch.action.admin.indices.flush.FlushRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.flush.FlushResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the Flush API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpFlushAction extends HttpAction {

    /** The flush action definition. */
    protected final FlushAction action;

    /**
     * Creates a new HTTP flush action.
     *
     * @param client the HTTP client used to send requests
     * @param action the flush action definition
     */
    public HttpFlushAction(final HttpClient client, final FlushAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the flush request asynchronously.
     *
     * @param request the flush request
     * @param listener the listener notified with the flush response or a failure
     */
    public void execute(final FlushRequest request, final ActionListener<FlushResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response, ACCEPT_ANY)) {
                final FlushResponse flushResponse = FlushResponse.fromXContent(parser);
                listener.onResponse(flushResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the curl request for the flush API.
     *
     * @param request the flush request
     * @return the curl request to send
     */
    protected CurlRequest getCurlRequest(final FlushRequest request) {
        // RestFlushAction
        final CurlRequest curlRequest = client.getCurlRequest(POST, "/_flush", request.indices());
        curlRequest.param("wait_if_ongoing", Boolean.toString(request.waitIfOngoing()));
        curlRequest.param("force", Boolean.toString(request.force()));
        appendIndicesOptions(curlRequest, request.indicesOptions());
        return curlRequest;
    }
}
