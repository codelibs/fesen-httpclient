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
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.cleanup.CleanupRepositoryAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.cleanup.CleanupRepositoryRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.cleanup.CleanupRepositoryResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the cleanup repository API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpCleanupRepositoryAction extends HttpAction {

    /** The cleanup repository action definition. */
    protected final CleanupRepositoryAction action;

    /**
     * Creates a new HttpCleanupRepositoryAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the cleanup repository action definition
     */
    public HttpCleanupRepositoryAction(final HttpClient client, final CleanupRepositoryAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the cleanup repository request asynchronously and notifies the listener with the result.
     *
     * @param request the cleanup repository request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final CleanupRepositoryRequest request, final ActionListener<CleanupRepositoryResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(CleanupRepositoryResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the cleanup repository request.
     *
     * @param request the cleanup repository request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final CleanupRepositoryRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(POST, "/_snapshot/" + UrlUtils.encode(request.name()) + "/_cleanup");
        client.extendReadTimeout(curlRequest, null); // the server answers when it is done
        if (request.timeout() != null) {
            curlRequest.param("timeout", request.timeout().toString());
        }
        if (request.clusterManagerNodeTimeout() != null) {
            setClusterManagerTimeout(curlRequest, request.clusterManagerNodeTimeout());
        }
        return curlRequest;
    }
}
