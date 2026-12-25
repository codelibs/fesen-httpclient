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
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateIndexTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateIndexTemplateRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateIndexTemplateResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.template.put.PutComposableIndexTemplateAction;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the simulate index template API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpSimulateIndexTemplateAction extends HttpAction {

    /** The simulate index template action definition. */
    protected final SimulateIndexTemplateAction action;

    /**
     * Creates a new HttpSimulateIndexTemplateAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the simulate index template action definition
     */
    public HttpSimulateIndexTemplateAction(final HttpClient client, final SimulateIndexTemplateAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the simulate index template request asynchronously and notifies the listener with the result.
     *
     * @param request the simulate index template request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final SimulateIndexTemplateRequest request, final ActionListener<SimulateIndexTemplateResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(SimulateIndexTemplateResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the simulate index template request.
     *
     * @param request the simulate index template request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final SimulateIndexTemplateRequest request) {
        final CurlRequest curlRequest =
                client.getCurlRequest(POST, "/_index_template/_simulate_index/" + UrlUtils.encode(request.getIndexName()));
        if (request.clusterManagerNodeTimeout() != null) {
            setClusterManagerTimeout(curlRequest, request.clusterManagerNodeTimeout());
        }
        final PutComposableIndexTemplateAction.Request templateRequest = request.getIndexTemplateRequest();
        if (templateRequest != null) {
            if (templateRequest.create()) {
                curlRequest.param("create", "true");
            }
            curlRequest.body(XContentUtils.toJson(templateRequest.indexTemplate()));
        }
        return curlRequest;
    }
}
