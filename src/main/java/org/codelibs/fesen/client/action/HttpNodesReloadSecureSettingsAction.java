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
import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.client.util.XContentUtils;
import org.codelibs.fesen.client.util.NodesResponseUtils;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.reload.NodesReloadSecureSettingsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.reload.NodesReloadSecureSettingsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.reload.NodesReloadSecureSettingsResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the reload secure settings API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpNodesReloadSecureSettingsAction extends HttpAction {

    /** The reload secure settings action definition. */
    protected final NodesReloadSecureSettingsAction action;

    /**
     * Creates a new HttpNodesReloadSecureSettingsAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the reload secure settings action definition
     */
    public HttpNodesReloadSecureSettingsAction(final HttpClient client, final NodesReloadSecureSettingsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the reload secure settings request asynchronously and notifies the listener with the result.
     *
     * @param request the reload secure settings request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final NodesReloadSecureSettingsRequest request, final ActionListener<NodesReloadSecureSettingsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses the response of the API.
     *
     * @param parser the parser of the response
     * @return the response
     * @throws IOException if the response cannot be parsed
     */
    protected NodesReloadSecureSettingsResponse fromXContent(final XContentParser parser) throws IOException {
        final Map<String, Object> response = parser.map();
        return new NodesReloadSecureSettingsResponse(NodesResponseUtils.clusterName(response),
                NodesResponseUtils
                        .nodes(response,
                                (node, properties) -> new NodesReloadSecureSettingsResponse.NodeResponse(node,
                                        NodesResponseUtils.cause(properties.get("reload_exception")))),
                NodesResponseUtils.failures(response));
    }

    /**
     * Builds the HTTP request for the reload secure settings request.
     *
     * @param request the reload secure settings request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final NodesReloadSecureSettingsRequest request) {
        final CurlRequest curlRequest =
                client.getCurlRequest(POST, "/_nodes" + (request.nodesIds() == null || request.nodesIds().length == 0 ? ""
                        : "/" + UrlUtils.joinAndEncode(",", request.nodesIds())) + "/reload_secure_settings");
        if (request.timeout() != null) {
            curlRequest.param("timeout", request.timeout().toString());
        }
        if (request.getSecureSettingsPassword() != null) {
            curlRequest.body(XContentUtils.toJson(
                    (builder, params) -> builder.field("secure_settings_password", request.getSecureSettingsPassword().toString())));
        }
        return curlRequest;
    }
}
