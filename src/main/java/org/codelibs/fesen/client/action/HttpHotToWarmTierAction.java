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
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.storage.action.tiering.HotToWarmTierAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.IndexTieringRequest;

/**
 * Handles the move to the warm tier API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpHotToWarmTierAction extends HttpAction {

    /** The move to the warm tier action definition. */
    protected final HotToWarmTierAction action;

    /**
     * Creates a new HttpHotToWarmTierAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the move to the warm tier action definition
     */
    public HttpHotToWarmTierAction(final HttpClient client, final HotToWarmTierAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the move to the warm tier request asynchronously and notifies the listener with the result.
     *
     * @param request the move to the warm tier request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final IndexTieringRequest request, final ActionListener<AcknowledgedResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(AcknowledgedResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the move to the warm tier request.
     *
     * @param request the move to the warm tier request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final IndexTieringRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(POST, "/" + UrlUtils.encode(request.getIndex()) + "/_tier/warm");
        if (request.timeout() != null) {
            curlRequest.param("timeout", request.timeout().toString());
        }
        if (request.clusterManagerNodeTimeout() != null) {
            // OpenSearch only, and it does not accept master_timeout
            curlRequest.param("cluster_manager_timeout", request.clusterManagerNodeTimeout().toString());
        }
        return curlRequest;
    }
}
