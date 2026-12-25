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
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.NodesResponseUtils;
import org.codelibs.fesen.client.util.StatsResponseUtils;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsResponse;
import org.codelibs.fesen.opensearch.cluster.node.DiscoveryNode;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.wlm.ResourceType;
import org.codelibs.fesen.opensearch.wlm.stats.WlmStats;
import org.codelibs.fesen.opensearch.wlm.stats.WorkloadGroupStats.ResourceStats;
import org.codelibs.fesen.opensearch.wlm.stats.WorkloadGroupStats.WorkloadGroupStatsHolder;

/**
 * Handles the workload management (WLM) stats API over HTTP for OpenSearch.
 */
public class HttpWlmStatsAction extends HttpAction {

    /** The WLM stats action definition. */
    protected WlmStatsAction action;

    /**
     * Creates a new HTTP WLM stats action.
     *
     * @param client the HTTP client used to send requests
     * @param action the WLM stats action definition
     */
    public HttpWlmStatsAction(final HttpClient client, final WlmStatsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the WLM stats request and notifies the listener with the response.
     *
     * @param request the WLM stats request
     * @param listener the listener notified with the response or a failure
     */
    public void execute(final WlmStatsRequest request, final ActionListener<WlmStatsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final WlmStatsResponse wlmStatsResponse = fromXContent(parser);
                listener.onResponse(wlmStatsResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses a WLM stats response.
     *
     * <p>A node has only the ID, since the response does not have more, and its name is the ID. The failures of a workload group
     * are always 0 because the engine does not return them.
     *
     * @param parser the parser positioned at the response content
     * @return the parsed WLM stats response
     * @throws IOException if parsing fails
     */
    protected WlmStatsResponse fromXContent(final XContentParser parser) throws IOException {
        final Map<String, Object> response = parser.map();
        final List<WlmStats> nodes = new ArrayList<>();
        for (final String name : response.keySet()) {
            final Map<String, Object> node = StatsResponseUtils.mapValue(response, name);
            // OpenSearch 2 calls the workload groups query groups
            for (final String groups : new String[] { "workload_groups", "query_groups" }) {
                if (node.containsKey(groups)) {
                    nodes.add(toWlmStats(NodesResponseUtils.node(name, null), StatsResponseUtils.mapValue(node, groups)));
                }
            }
        }
        return new WlmStatsResponse(NodesResponseUtils.clusterName(response), nodes, NodesResponseUtils.failures(response));
    }

    /**
     * Creates the WLM statistics of a node.
     *
     * @param node the node
     * @param groups the statistics of each workload group
     * @return the statistics
     * @throws IOException if the statistics cannot be created
     */
    protected WlmStats toWlmStats(final DiscoveryNode node, final Map<String, Object> groups) throws IOException {
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            node.writeTo(out);
            out.writeVInt(groups.size());
            for (final String name : groups.keySet()) {
                // the format of WorkloadGroupStatsHolder#writeTo
                final Map<String, Object> group = StatsResponseUtils.mapValue(groups, name);
                out.writeString(name);
                out.writeVLong(StatsResponseUtils.longValue(group, WorkloadGroupStatsHolder.COMPLETIONS));
                out.writeVLong(StatsResponseUtils.longValue(group, WorkloadGroupStatsHolder.REJECTIONS));
                out.writeVLong(StatsResponseUtils.longValue(group, WorkloadGroupStatsHolder.FAILURES));
                out.writeVLong(StatsResponseUtils.longValue(group, WorkloadGroupStatsHolder.TOTAL_CANCELLATIONS));
                final List<String> types =
                        Arrays.stream(ResourceType.values()).map(ResourceType::getName).filter(group::containsKey).toList();
                out.writeVInt(types.size());
                for (final String type : types) {
                    final Map<String, Object> resource = StatsResponseUtils.mapValue(group, type);
                    out.writeString(type);
                    out.writeDouble(StatsResponseUtils.doubleValue(resource, ResourceStats.CURRENT_USAGE));
                    out.writeVLong(StatsResponseUtils.longValue(resource, ResourceStats.CANCELLATIONS));
                    out.writeVLong(StatsResponseUtils.longValue(resource, ResourceStats.REJECTIONS));
                }
            }
            return new WlmStats(out.toStreamInput());
        }
    }

    /**
     * Builds the curl request for the WLM stats API.
     *
     * @param request the WLM stats request
     * @return the curl request for the WLM stats endpoint
     */
    protected CurlRequest getCurlRequest(final WlmStatsRequest request) {
        final StringBuilder buf = new StringBuilder();
        buf.append("/_wlm");

        if (request.nodesIds() != null && request.nodesIds().length > 0) {
            buf.append('/').append(String.join(",", request.nodesIds()));
        }

        buf.append("/stats");

        if (!request.getWorkloadGroupIds().isEmpty() && !request.getWorkloadGroupIds().contains("_all")) {
            buf.append('/').append(String.join(",", request.getWorkloadGroupIds()));
        }

        final CurlRequest curlRequest = client.getCurlRequest(GET, buf.toString());

        if (request.isBreach() != null && request.isBreach()) {
            curlRequest.param("breach", "true");
        }

        return curlRequest;
    }
}
