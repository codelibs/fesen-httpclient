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
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.AddVotingConfigExclusionsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.AddVotingConfigExclusionsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.AddVotingConfigExclusionsResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;

/**
 * Handles the add voting config exclusions API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpAddVotingConfigExclusionsAction extends HttpAction {

    /** The add voting config exclusions action definition. */
    protected final AddVotingConfigExclusionsAction action;

    /**
     * Creates a new HttpAddVotingConfigExclusionsAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the add voting config exclusions action definition
     */
    public HttpAddVotingConfigExclusionsAction(final HttpClient client, final AddVotingConfigExclusionsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the add voting config exclusions request asynchronously and notifies the listener with the result.
     *
     * @param request the add voting config exclusions request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final AddVotingConfigExclusionsRequest request, final ActionListener<AddVotingConfigExclusionsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            // the body is empty
            if (response.getHttpStatusCode() >= 400) {
                listener.onFailure(
                        toOpenSearchException(response, new OpenSearchException("Unexpected status: " + response.getHttpStatusCode())));
            } else {
                listener.onResponse(new AddVotingConfigExclusionsResponse());
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the add voting config exclusions request.
     *
     * @param request the add voting config exclusions request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final AddVotingConfigExclusionsRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(POST, "/_cluster/voting_config_exclusions"
                + (request.getNodeDescriptions().length == 0 ? "" : "/" + UrlUtils.joinAndEncode(",", request.getNodeDescriptions())));
        if (request.getNodeIds().length > 0) {
            curlRequest.param("node_ids", String.join(",", request.getNodeIds()));
        }
        if (request.getNodeNames().length > 0) {
            curlRequest.param("node_names", String.join(",", request.getNodeNames()));
        }
        if (request.getTimeout() != null) {
            curlRequest.param("timeout", request.getTimeout().toString());
        }
        return curlRequest;
    }
}
