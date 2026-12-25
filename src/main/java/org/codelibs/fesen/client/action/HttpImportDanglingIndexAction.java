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
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.import_index.ImportDanglingIndexAction;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.import_index.ImportDanglingIndexRequest;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the import dangling index API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpImportDanglingIndexAction extends HttpAction {

    /** The import dangling index action definition. */
    protected final ImportDanglingIndexAction action;

    /**
     * Creates a new HttpImportDanglingIndexAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the import dangling index action definition
     */
    public HttpImportDanglingIndexAction(final HttpClient client, final ImportDanglingIndexAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the import dangling index request asynchronously and notifies the listener with the result.
     *
     * @param request the import dangling index request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final ImportDanglingIndexRequest request, final ActionListener<AcknowledgedResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(AcknowledgedResponse.fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the HTTP request for the import dangling index request.
     *
     * @param request the import dangling index request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final ImportDanglingIndexRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(POST, "/_dangling/" + UrlUtils.encode(request.getIndexUUID()));
        if (request.timeout() != null) {
            curlRequest.param("timeout", request.timeout().toString());
        }
        if (request.clusterManagerNodeTimeout() != null) {
            setClusterManagerTimeout(curlRequest, request.clusterManagerNodeTimeout());
        }
        if (request.isAcceptDataLoss()) {
            curlRequest.param("accept_data_loss", "true");
        }
        return curlRequest;
    }
}
