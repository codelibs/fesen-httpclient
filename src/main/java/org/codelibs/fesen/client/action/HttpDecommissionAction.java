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
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.put.DecommissionAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.put.DecommissionRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.put.DecommissionResponse;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the decommission API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpDecommissionAction extends HttpAction {

    /** The decommission action definition. */
    protected final DecommissionAction action;

    /**
     * Creates a new HttpDecommissionAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the decommission action definition
     */
    public HttpDecommissionAction(final HttpClient client, final DecommissionAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the decommission request asynchronously and notifies the listener with the result.
     *
     * @param request the decommission request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final DecommissionRequest request, final ActionListener<DecommissionResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(new DecommissionResponse(AcknowledgedResponse.fromXContent(parser).isAcknowledged()));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the decommission request.
     *
     * @param request the decommission request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final DecommissionRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(PUT,
                "/_cluster/decommission/awareness/" + UrlUtils.encode(request.getDecommissionAttribute().attributeName()) + "/"
                        + UrlUtils.encode(request.getDecommissionAttribute().attributeValue()));
        if (request.isNoDelay()) {
            curlRequest.param("no_delay", "true");
        } else if (!DecommissionRequest.DEFAULT_NODE_DRAINING_TIMEOUT.equals(request.getDelayTimeout())) {
            curlRequest.param("delay_timeout", request.getDelayTimeout().toString());
        }
        return curlRequest;
    }
}
