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
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.GetDeploymentAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.GetDeploymentRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.GetDeploymentResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the get deployment API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpGetDeploymentAction extends HttpAction {

    /** The get deployment action definition. */
    protected final GetDeploymentAction action;

    /**
     * Creates a new HttpGetDeploymentAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the get deployment action definition
     */
    public HttpGetDeploymentAction(final HttpClient client, final GetDeploymentAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the get deployment request asynchronously and notifies the listener with the result.
     *
     * @param request the get deployment request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final GetDeploymentRequest request, final ActionListener<GetDeploymentResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(GetDeploymentResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the get deployment request.
     *
     * @param request the get deployment request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final GetDeploymentRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(GET,
                "/_cluster/deployment" + (request.deploymentId() == null ? "" : "/" + UrlUtils.encode(request.deploymentId())));
        return curlRequest;
    }
}
