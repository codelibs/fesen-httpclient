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
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.GetTieringStatusAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.GetTieringStatusRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.GetTieringStatusResponse;

/**
 * Handles the get tiering status API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpGetTieringStatusAction extends HttpAction {

    /** The get tiering status action definition. */
    protected final GetTieringStatusAction action;

    /**
     * Creates a new HttpGetTieringStatusAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the get tiering status action definition
     */
    public HttpGetTieringStatusAction(final HttpClient client, final GetTieringStatusAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the get tiering status request asynchronously and notifies the listener with the result.
     *
     * @param request the get tiering status request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final GetTieringStatusRequest request, final ActionListener<GetTieringStatusResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(GetTieringStatusResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the get tiering status request.
     *
     * @param request the get tiering status request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final GetTieringStatusRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(GET, "/" + UrlUtils.encode(request.getIndex()) + "/_tier");
        if (Boolean.TRUE.equals(request.getDetailedFlag())) {
            curlRequest.param("detailed", "true");
        }
        return curlRequest;
    }
}
