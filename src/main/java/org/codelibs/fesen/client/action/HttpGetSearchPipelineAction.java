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

import java.util.Collections;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.search.GetSearchPipelineAction;
import org.codelibs.fesen.opensearch.action.search.GetSearchPipelineRequest;
import org.codelibs.fesen.opensearch.action.search.GetSearchPipelineResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the get search pipeline API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpGetSearchPipelineAction extends HttpAction {

    /** The get search pipeline action definition. */
    protected final GetSearchPipelineAction action;

    /**
     * Creates a new HttpGetSearchPipelineAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the get search pipeline action definition
     */
    public HttpGetSearchPipelineAction(final HttpClient client, final GetSearchPipelineAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the get search pipeline request asynchronously and notifies the listener with the result.
     *
     * @param request the get search pipeline request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final GetSearchPipelineRequest request, final ActionListener<GetSearchPipelineResponse> listener) {
        getCurlRequest(request).execute(response -> {
            if (response.getHttpStatusCode() == 404 && "{}".equals(response.getContentAsString().strip())) {
                // no pipeline matches the IDs
                listener.onResponse(new GetSearchPipelineResponse(Collections.emptyList()));
                return;
            }
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(GetSearchPipelineResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the get search pipeline request.
     *
     * @param request the get search pipeline request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final GetSearchPipelineRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(GET, "/_search/pipeline"
                + (request.getIds() == null || request.getIds().length == 0 ? "" : "/" + UrlUtils.joinAndEncode(",", request.getIds())));
        if (request.clusterManagerNodeTimeout() != null) {
            // OpenSearch only, and it does not accept master_timeout
            curlRequest.param("cluster_manager_timeout", request.clusterManagerNodeTimeout().toString());
        }
        return curlRequest;
    }
}
