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
import org.codelibs.fesen.opensearch.action.admin.indices.template.delete.DeleteComposableIndexTemplateAction;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the delete composable index template API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpDeleteComposableIndexTemplateAction extends HttpAction {

    /** The delete composable index template action definition. */
    protected final DeleteComposableIndexTemplateAction action;

    /**
     * Creates a new HttpDeleteComposableIndexTemplateAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the delete composable index template action definition
     */
    public HttpDeleteComposableIndexTemplateAction(final HttpClient client, final DeleteComposableIndexTemplateAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the delete composable index template request asynchronously and notifies the listener with the result.
     *
     * @param request the delete composable index template request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final DeleteComposableIndexTemplateAction.Request request, final ActionListener<AcknowledgedResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(AcknowledgedResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the delete composable index template request.
     *
     * @param request the delete composable index template request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final DeleteComposableIndexTemplateAction.Request request) {
        final CurlRequest curlRequest = client.getCurlRequest(DELETE, "/_index_template/" + UrlUtils.encode(request.name()));
        if (request.clusterManagerNodeTimeout() != null) {
            setClusterManagerTimeout(curlRequest, request.clusterManagerNodeTimeout());
        }
        return curlRequest;
    }
}
