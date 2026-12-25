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
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.clone.CloneSnapshotAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.clone.CloneSnapshotRequest;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the clone snapshot API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpCloneSnapshotAction extends HttpAction {

    /** The clone snapshot action definition. */
    protected final CloneSnapshotAction action;

    /**
     * Creates a new HttpCloneSnapshotAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the clone snapshot action definition
     */
    public HttpCloneSnapshotAction(final HttpClient client, final CloneSnapshotAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the clone snapshot request asynchronously and notifies the listener with the result.
     *
     * @param request the clone snapshot request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final CloneSnapshotRequest request, final ActionListener<AcknowledgedResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(AcknowledgedResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the clone snapshot request.
     *
     * @param request the clone snapshot request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final CloneSnapshotRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(PUT, "/_snapshot/" + UrlUtils.encode(request.repository()) + "/"
                + UrlUtils.encode(request.source()) + "/_clone/" + UrlUtils.encode(request.target()));
        client.extendReadTimeout(curlRequest, null); // the server answers when it is done
        if (request.clusterManagerNodeTimeout() != null) {
            setClusterManagerTimeout(curlRequest, request.clusterManagerNodeTimeout());
        }
        curlRequest.body(XContentUtils.toJson(request));
        return curlRequest;
    }
}
