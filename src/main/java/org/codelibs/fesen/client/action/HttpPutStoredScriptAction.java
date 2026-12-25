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

import java.io.IOException;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.PutStoredScriptAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.PutStoredScriptRequest;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.common.xcontent.XContentHelper;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the put stored script API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpPutStoredScriptAction extends HttpAction {

    /** The put stored script action. */
    protected final PutStoredScriptAction action;

    /**
     * Creates a new instance.
     *
     * @param client the HTTP client
     * @param action the put stored script action
     */
    public HttpPutStoredScriptAction(final HttpClient client, final PutStoredScriptAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the put stored script request and notifies the listener with the response.
     *
     * @param request the put stored script request
     * @param listener the listener to be notified with the acknowledged response or a failure
     */
    public void execute(final PutStoredScriptRequest request, final ActionListener<AcknowledgedResponse> listener) {
        String source = null;
        try {
            source = XContentHelper.convertToJson(request.content(), true, false, request.mediaType());
        } catch (final IOException e) {
            throw new OpenSearchException("Failed to parse a reqsuest.", e);
        }
        getCurlRequest(request).body(source).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final AcknowledgedResponse putStoredScriptResponse = AcknowledgedResponse.fromXContent(parser);
                listener.onResponse(putStoredScriptResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds a curl request for the put stored script request.
     *
     * @param request the put stored script request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final PutStoredScriptRequest request) {
        // RestPutStoredScriptAction
        final CurlRequest curlRequest = client.getCurlRequest(POST,
                "/_scripts/" + UrlUtils.encode(request.id()) + (request.context() != null ? "/" + UrlUtils.encode(request.context()) : ""));
        if (request.timeout() != null) {
            curlRequest.param("timeout", request.timeout().toString());
        }
        if (request.masterNodeTimeout() != null) {
            setClusterManagerTimeout(curlRequest, request.masterNodeTimeout());
        }
        return curlRequest;
    }
}
