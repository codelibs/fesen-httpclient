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
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateIndexTemplateResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.put.PutComposableIndexTemplateAction;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the simulate template API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpSimulateTemplateAction extends HttpAction {

    /** The simulate template action definition. */
    protected final SimulateTemplateAction action;

    /**
     * Creates a new HttpSimulateTemplateAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the simulate template action definition
     */
    public HttpSimulateTemplateAction(final HttpClient client, final SimulateTemplateAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the simulate template request asynchronously and notifies the listener with the result.
     *
     * @param request the simulate template request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final SimulateTemplateAction.Request request, final ActionListener<SimulateIndexTemplateResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(SimulateIndexTemplateResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the simulate template request.
     *
     * @param request the simulate template request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final SimulateTemplateAction.Request request) {
        final CurlRequest curlRequest = client.getCurlRequest(POST, "/_index_template/_simulate"
                + (Strings.isNullOrEmpty(request.getTemplateName()) ? "" : "/" + UrlUtils.encode(request.getTemplateName())));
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
