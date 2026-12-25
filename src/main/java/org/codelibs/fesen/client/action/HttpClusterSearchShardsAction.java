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

import static org.codelibs.fesen.client.action.ShardResponseParser.number;
import static org.codelibs.fesen.client.action.ShardResponseParser.object;
import static org.codelibs.fesen.client.action.ShardResponseParser.text;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsGroup;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsResponse;
import org.codelibs.fesen.opensearch.cluster.node.DiscoveryNode;
import org.codelibs.fesen.opensearch.cluster.routing.ShardRouting;
import org.codelibs.fesen.opensearch.common.xcontent.json.JsonXContent;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.index.Index;
import org.codelibs.fesen.opensearch.core.index.shard.ShardId;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.index.query.WrapperQueryBuilder;
import org.codelibs.fesen.opensearch.search.internal.AliasFilter;

/**
 * Handles the cluster search shards API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpClusterSearchShardsAction extends HttpAction {

    /** The cluster search shards action. */
    protected final ClusterSearchShardsAction action;

    /**
     * Creates a new HTTP cluster search shards action.
     *
     * @param client the HTTP client
     * @param action the cluster search shards action
     */
    public HttpClusterSearchShardsAction(final HttpClient client, final ClusterSearchShardsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the cluster search shards request asynchronously.
     *
     * @param request the cluster search shards request
     * @param listener the listener notified with the response or a failure
     */
    public void execute(final ClusterSearchShardsRequest request, final ActionListener<ClusterSearchShardsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final ClusterSearchShardsResponse searchShardsResponse = fromXContent(parser);
                listener.onResponse(searchShardsResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses a cluster search shards response from the given parser. A shard copy in a state that this
     * library does not know is left out.
     *
     * <p>The filter of an alias is a {@link WrapperQueryBuilder} of the JSON in the response, because this
     * library does not register the parsers of the queries. It is the same filter if it is sent to the server.</p>
     *
     * <p>The API does not return the UUIDs of the indices, which are "_na_", and OpenSearch does not return
     * the roles and the version of the nodes: the roles are empty and the version is the one of this library then.</p>
     *
     * @param parser the parser positioned at the response body
     * @return the cluster search shards response
     * @throws IOException if parsing fails
     */
    protected ClusterSearchShardsResponse fromXContent(final XContentParser parser) throws IOException {
        final Map<String, Object> response = parser.mapOrdered();

        final Map<String, Object> nodes = object(response, "nodes");
        final DiscoveryNode[] discoveryNodes =
                nodes.keySet().stream().map(id -> ShardResponseParser.parseNode(id, object(nodes, id))).toArray(DiscoveryNode[]::new);

        final Map<String, AliasFilter> indicesAndFilters = new LinkedHashMap<>();
        final Map<String, Object> indices = object(response, "indices");
        for (final String index : indices.keySet()) {
            final Map<String, Object> properties = object(indices, index);
            final Map<String, Object> filter = object(properties, "filter");
            indicesAndFilters.put(index, new AliasFilter(filter.isEmpty() ? null : new WrapperQueryBuilder(toJson(filter)),
                    ShardResponseParser.strings(properties.get("aliases")).toArray(String[]::new)));
        }

        return new ClusterSearchShardsResponse(parseGroups(response.get("shards")), discoveryNodes, indicesAndFilters);
    }

    /**
     * Parses the copies of each shard.
     *
     * @param shards the array of the arrays of the copies
     * @return the groups
     * @throws IOException if the groups cannot be created
     */
    protected ClusterSearchShardsGroup[] parseGroups(final Object shards) throws IOException {
        final Map<ShardId, List<ShardRouting>> groups = new LinkedHashMap<>();
        if (shards instanceof final List<?> list) {
            for (final Object group : list) {
                final List<Map<String, Object>> copies = ShardResponseParser.objects(group);
                if (!copies.isEmpty()) {
                    final ShardId shardId = new ShardId(new Index(text(copies.get(0), "index", ""), Strings.UNKNOWN_UUID_VALUE),
                            (int) number(copies.get(0), "shard", 0));
                    groups.put(shardId, ShardResponseParser.parseShardRoutings(shardId, copies));
                }
            }
        }
        // the constructor is not accessible, so they are read from a response in the format of the transport protocol
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            out.writeVInt(groups.size());
            for (final Map.Entry<ShardId, List<ShardRouting>> group : groups.entrySet()) {
                group.getKey().writeTo(out);
                out.writeVInt(group.getValue().size());
                for (final ShardRouting shardRouting : group.getValue()) {
                    shardRouting.writeToThin(out);
                }
            }
            out.writeVInt(0); // the nodes
            out.writeVInt(0); // the filters
            return new ClusterSearchShardsResponse(out.toStreamInput()).getGroups();
        }
    }

    /**
     * Converts an object in the response to JSON.
     *
     * @param object the object
     * @return the JSON
     * @throws IOException if the object cannot be converted
     */
    private String toJson(final Map<String, Object> object) throws IOException {
        try (final XContentBuilder builder = JsonXContent.contentBuilder()) {
            return builder.map(object).toString();
        }
    }

    /**
     * Builds the curl request for the cluster search shards API.
     *
     * @param request the cluster search shards request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final ClusterSearchShardsRequest request) {
        // RestClusterSearchShardsAction
        final StringBuilder buf = new StringBuilder();
        if (request.indices() != null && request.indices().length > 0) {
            buf.append("/").append(UrlUtils.joinAndEncode(",", request.indices()));
        }
        buf.append("/_search_shards");
        final CurlRequest curlRequest = client.getCurlRequest(GET, buf.toString());
        if (request.local()) {
            curlRequest.param("local", "true");
        }
        if (request.routing() != null) {
            curlRequest.param("routing", request.routing());
        }
        if (request.preference() != null) {
            curlRequest.param("preference", request.preference());
        }
        appendIndicesOptions(curlRequest, request.indicesOptions(), new ClusterSearchShardsRequest().indicesOptions());
        return curlRequest;
    }
}
