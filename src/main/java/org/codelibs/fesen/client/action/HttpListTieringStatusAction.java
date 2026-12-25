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

import java.util.Locale;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.ListTieringStatusAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.ListTieringStatusRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.ListTieringStatusResponse;

/**
 * Handles the list tiering status API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpListTieringStatusAction extends HttpAction {

    /** The list tiering status action definition. */
    protected final ListTieringStatusAction action;

    /**
     * Creates a new HttpListTieringStatusAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the list tiering status action definition
     */
    public HttpListTieringStatusAction(final HttpClient client, final ListTieringStatusAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the list tiering status request asynchronously and notifies the listener with the result.
     *
     * @param request the list tiering status request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final ListTieringStatusRequest request, final ActionListener<ListTieringStatusResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(ListTieringStatusResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the list tiering status request.
     *
     * @param request the list tiering status request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final ListTieringStatusRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(GET, "/_tier/all").param("format", "json");
        if (request.getTargetTier() != null) {
            curlRequest.param("target", "_" + request.getTargetTier().toLowerCase(Locale.ROOT));
        }
        return curlRequest;
    }
}
