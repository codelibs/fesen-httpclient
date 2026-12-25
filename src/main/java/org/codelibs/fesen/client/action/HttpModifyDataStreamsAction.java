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
import org.codelibs.fesen.client.util.XContentUtils;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.ModifyDataStreamsAction;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the modify data streams API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpModifyDataStreamsAction extends HttpAction {

    /** The modify data streams action definition. */
    protected final ModifyDataStreamsAction action;

    /**
     * Creates a new HttpModifyDataStreamsAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the modify data streams action definition
     */
    public HttpModifyDataStreamsAction(final HttpClient client, final ModifyDataStreamsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the modify data streams request asynchronously and notifies the listener with the result.
     *
     * @param request the modify data streams request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final ModifyDataStreamsAction.Request request, final ActionListener<AcknowledgedResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(AcknowledgedResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the modify data streams request.
     *
     * @param request the modify data streams request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final ModifyDataStreamsAction.Request request) {
        final CurlRequest curlRequest = client.getCurlRequest(POST, "/_data_stream/_modify");
        if (request.timeout() != null) {
            curlRequest.param("timeout", request.timeout().toString());
        }
        if (request.clusterManagerNodeTimeout() != null) {
            setClusterManagerTimeout(curlRequest, request.clusterManagerNodeTimeout());
        }
        curlRequest.body(XContentUtils.toJson((builder, params) -> builder.field("actions", request.getActions())));
        return curlRequest;
    }
}
