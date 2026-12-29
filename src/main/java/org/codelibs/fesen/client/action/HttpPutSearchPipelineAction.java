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
import org.codelibs.fesen.client.util.XContentUtils;
import org.codelibs.fesen.opensearch.action.search.PutSearchPipelineAction;
import org.codelibs.fesen.opensearch.action.search.PutSearchPipelineRequest;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the put search pipeline API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpPutSearchPipelineAction extends HttpAction {

    /** The put search pipeline action definition. */
    protected final PutSearchPipelineAction action;

    /**
     * Creates a new HttpPutSearchPipelineAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the put search pipeline action definition
     */
    public HttpPutSearchPipelineAction(final HttpClient client, final PutSearchPipelineAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the put search pipeline request asynchronously and notifies the listener with the result.
     *
     * @param request the put search pipeline request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final PutSearchPipelineRequest request, final ActionListener<AcknowledgedResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(AcknowledgedResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the put search pipeline request.
     *
     * @param request the put search pipeline request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final PutSearchPipelineRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(PUT, "/_search/pipeline/" + UrlUtils.encode(request.getId()));
        if (request.timeout() != null) {
            curlRequest.param("timeout", request.timeout().toString());
        }
        if (request.clusterManagerNodeTimeout() != null) {
            // OpenSearch only, and it does not accept master_timeout
            curlRequest.param("cluster_manager_timeout", request.clusterManagerNodeTimeout().toString());
        }
        curlRequest.body(XContentUtils.toJson(request));
        return curlRequest;
    }
}
