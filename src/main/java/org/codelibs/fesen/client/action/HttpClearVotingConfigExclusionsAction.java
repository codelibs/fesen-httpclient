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
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.ClearVotingConfigExclusionsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.ClearVotingConfigExclusionsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.ClearVotingConfigExclusionsResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;

/**
 * Handles the clear voting config exclusions API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpClearVotingConfigExclusionsAction extends HttpAction {

    /** The clear voting config exclusions action definition. */
    protected final ClearVotingConfigExclusionsAction action;

    /**
     * Creates a new HttpClearVotingConfigExclusionsAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the clear voting config exclusions action definition
     */
    public HttpClearVotingConfigExclusionsAction(final HttpClient client, final ClearVotingConfigExclusionsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the clear voting config exclusions request asynchronously and notifies the listener with the result.
     *
     * @param request the clear voting config exclusions request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final ClearVotingConfigExclusionsRequest request,
            final ActionListener<ClearVotingConfigExclusionsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            // the body is empty
            if (response.getHttpStatusCode() >= 400) {
                listener.onFailure(
                        toOpenSearchException(response, new OpenSearchException("Unexpected status: " + response.getHttpStatusCode())));
            } else {
                listener.onResponse(new ClearVotingConfigExclusionsResponse());
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the clear voting config exclusions request.
     *
     * @param request the clear voting config exclusions request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final ClearVotingConfigExclusionsRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(DELETE, "/_cluster/voting_config_exclusions");
        if (!request.getWaitForRemoval()) {
            curlRequest.param("wait_for_removal", "false");
        }
        return curlRequest;
    }
}
