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
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.NodesResponseUtils;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.DanglingIndexInfo;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.list.ListDanglingIndicesAction;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.list.ListDanglingIndicesRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.list.ListDanglingIndicesResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.list.NodeListDanglingIndicesResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the list dangling indices API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpListDanglingIndicesAction extends HttpAction {

    /** The list dangling indices action definition. */
    protected final ListDanglingIndicesAction action;

    /**
     * Creates a new HttpListDanglingIndicesAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the list dangling indices action definition
     */
    public HttpListDanglingIndicesAction(final HttpClient client, final ListDanglingIndicesAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the list dangling indices request asynchronously and notifies the listener with the result.
     *
     * @param request the list dangling indices request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final ListDanglingIndicesRequest request, final ActionListener<ListDanglingIndicesResponse> listener) {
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
    protected ListDanglingIndicesResponse fromXContent(final XContentParser parser) throws IOException {
        final Map<String, Object> response = parser.map();
        final Map<String, List<DanglingIndexInfo>> indices = new LinkedHashMap<>();
        for (final Object item : (List<?>) response.get("dangling_indices")) {
            final Map<?, ?> index = (Map<?, ?>) item;
            for (final Object nodeId : (List<?>) index.get("node_ids")) {
                indices.computeIfAbsent(nodeId.toString(), id -> new ArrayList<>())
                        .add(new DanglingIndexInfo(nodeId.toString(), index.get("index_name").toString(),
                                index.get("index_uuid").toString(), ((Number) index.get("creation_date_millis")).longValue()));
            }
        }
        final List<NodeListDanglingIndicesResponse> nodes = new ArrayList<>();
        indices.forEach((id, list) -> nodes.add(new NodeListDanglingIndicesResponse(NodesResponseUtils.node(id, null), list)));
        return new ListDanglingIndicesResponse(NodesResponseUtils.clusterName(response), nodes, NodesResponseUtils.failures(response));
    }

    /**
     * Builds the HTTP request for the list dangling indices request.
     *
     * @param request the list dangling indices request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final ListDanglingIndicesRequest request) {
        final CurlRequest curlRequest = client.getCurlRequest(GET, "/_dangling");
        return curlRequest;
    }
}
