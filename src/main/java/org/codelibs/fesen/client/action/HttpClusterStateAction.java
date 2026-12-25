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
import static org.codelibs.fesen.opensearch.core.xcontent.XContentParserUtils.ensureExpectedToken;

import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.NodesResponseUtils;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateResponse;
import org.codelibs.fesen.opensearch.cluster.ClusterName;
import org.codelibs.fesen.opensearch.cluster.ClusterState;
import org.codelibs.fesen.opensearch.cluster.block.ClusterBlock;
import org.codelibs.fesen.opensearch.cluster.block.ClusterBlockLevel;
import org.codelibs.fesen.opensearch.cluster.block.ClusterBlocks;
import org.codelibs.fesen.opensearch.cluster.coordination.CoordinationMetadata;
import org.codelibs.fesen.opensearch.cluster.coordination.CoordinationMetadata.VotingConfigExclusion;
import org.codelibs.fesen.opensearch.cluster.coordination.CoordinationMetadata.VotingConfiguration;
import org.codelibs.fesen.opensearch.cluster.metadata.AliasMetadata;
import org.codelibs.fesen.opensearch.cluster.metadata.IndexMetadata;
import org.codelibs.fesen.opensearch.cluster.metadata.IndexTemplateMetadata;
import org.codelibs.fesen.opensearch.cluster.metadata.IngestionStatus;
import org.codelibs.fesen.opensearch.cluster.metadata.MappingMetadata;
import org.codelibs.fesen.opensearch.cluster.metadata.Metadata;
import org.codelibs.fesen.opensearch.cluster.node.DiscoveryNodes;
import org.codelibs.fesen.opensearch.cluster.routing.IndexRoutingTable;
import org.codelibs.fesen.opensearch.cluster.routing.IndexShardRoutingTable;
import org.codelibs.fesen.opensearch.cluster.routing.RoutingTable;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.xcontent.LoggingDeprecationHandler;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.index.Index;
import org.codelibs.fesen.opensearch.core.index.shard.ShardId;
import org.codelibs.fesen.opensearch.core.xcontent.MapXContentParser;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the cluster state API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpClusterStateAction extends HttpAction {

    private static final Logger logger = LogManager.getLogger(HttpClusterStateAction.class);

    /** The cluster state action. */
    protected final ClusterStateAction action;

    /**
     * Creates a new HTTP cluster state action.
     *
     * @param client the HTTP client
     * @param action the cluster state action
     */
    public HttpClusterStateAction(final HttpClient client, final ClusterStateAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the cluster state request asynchronously.
     *
     * @param request the cluster state request
     * @param listener the listener notified with the response or a failure
     */
    public void execute(final ClusterStateRequest request, final ActionListener<ClusterStateResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final ClusterStateResponse clusterStateResponse = fromXContent(parser);
                listener.onResponse(clusterStateResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses a cluster state response from the given parser. The state has the parts that the request
     * selects, except for the values that cannot be created from the response:
     * <ul>
     * <li>nodes: OpenSearch does not return the roles and the version, so the roles are empty (and
     * {@code DiscoveryNodes#getDataNodes()} and the like are empty, too) and the version is the one of this library</li>
     * <li>indices: an index that {@link IndexMetadata} does not accept is left out. It only accepts the indices
     * that OpenSearch created, so <b>there are no indices in the metadata of Elasticsearch</b>. The aliases only have
     * their names. The rollover information, the context, the split shards and the custom data are not set</li>
     * <li>legacy templates: a template that cannot be parsed is left out</li>
     * <li>the other metadata (settings, component and composable index templates, data streams, repositories
     * and so on) and the custom parts of the state are not set</li>
     * <li>routing table: a shard copy in a state that this library does not know is left out. The UUIDs of the indices
     * come from the metadata, so they are "_na_" if the request does not select it</li>
     * <li>blocks: the API does not return the REST status and if the block allows to release resources, which are
     * null and false</li>
     * </ul>
     *
     * @param parser the parser positioned at the response body
     * @return the cluster state response
     * @throws IOException if parsing fails
     */
    protected ClusterStateResponse fromXContent(final XContentParser parser) throws IOException {
        ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.nextToken(), parser);
        final Map<String, Object> response = parser.mapOrdered();
        final ClusterName clusterName = NodesResponseUtils.clusterName(response);
        final Map<String, Object> metadata = object(response, "metadata");
        final ClusterState clusterState = ClusterState.builder(clusterName)//
                .version(number(response, "version", 0))//
                .stateUUID(text(response, "state_uuid", ClusterState.UNKNOWN_UUID))//
                .nodes(parseNodes(response))//
                .metadata(parseMetadata(text(response, "cluster_uuid", Metadata.UNKNOWN_CLUSTER_UUID), metadata))//
                .routingTable(parseRoutingTable(object(object(response, "routing_table"), "indices"), object(metadata, "indices")))//
                .blocks(parseBlocks(object(response, "blocks")))//
                .build();
        return new ClusterStateResponse(clusterName, clusterState, Boolean.TRUE.equals(response.get("wait_for_timed_out")));
    }

    /**
     * Parses the nodes and the ID of the cluster manager node.
     *
     * @param response the response
     * @return the nodes
     * @throws IOException if the nodes cannot be created
     */
    protected DiscoveryNodes parseNodes(final Map<String, Object> response) throws IOException {
        final Map<String, Object> nodes = object(response, "nodes");
        final String clusterManagerNodeId = text(response, "master_node", null);
        // the builder does not accept nodes, so they are read from the format of the transport protocol
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            out.writeOptionalString(clusterManagerNodeId);
            out.writeVInt(nodes.size());
            for (final String id : nodes.keySet()) {
                ShardResponseParser.parseNode(id, object(nodes, id)).writeToWithAttribute(out);
            }
            return DiscoveryNodes.readFrom(out.toStreamInput(), null);
        }
    }

    /**
     * Parses the metadata.
     *
     * @param clusterUuid the UUID of the cluster
     * @param metadata the metadata in the response, which may be empty
     * @return the metadata
     */
    protected Metadata parseMetadata(final String clusterUuid, final Map<String, Object> metadata) {
        final Metadata.Builder builder = new Metadata.Builder().clusterUUID(clusterUuid)
                .clusterUUIDCommitted(Boolean.TRUE.equals(metadata.get("cluster_uuid_committed")));

        final Map<String, Object> coordination = object(metadata, "cluster_coordination");
        final Set<VotingConfigExclusion> exclusions = new HashSet<>();
        for (final Map<String, Object> exclusion : ShardResponseParser.objects(coordination.get("voting_config_exclusions"))) {
            exclusions.add(new VotingConfigExclusion(text(exclusion, "node_id", ""), text(exclusion, "node_name", "")));
        }
        builder.coordinationMetadata(new CoordinationMetadata(number(coordination, "term", 0),
                new VotingConfiguration(new HashSet<>(ShardResponseParser.strings(coordination.get("last_committed_config")))),
                new VotingConfiguration(new HashSet<>(ShardResponseParser.strings(coordination.get("last_accepted_config")))), exclusions));

        final Map<String, Object> templates = object(metadata, "templates");
        for (final String name : templates.keySet()) {
            try (final XContentParser parser = new MapXContentParser(client.getNamedXContentRegistry(), LoggingDeprecationHandler.INSTANCE,
                    object(templates, name), XContentType.JSON)) {
                builder.put(IndexTemplateMetadata.Builder.fromXContent(parser, name));
            } catch (final IOException | RuntimeException e) {
                logger.debug("Failed to parse the template {}: {}", name, templates.get(name), e);
            }
        }

        final Map<String, Object> indices = object(metadata, "indices");
        for (final String index : indices.keySet()) {
            try {
                builder.put(parseIndexMetadata(index, object(indices, index)), false);
            } catch (final RuntimeException e) {
                logger.debug("Failed to parse the metadata of the index {}: {}", index, indices.get(index), e);
            }
        }
        return builder.build();
    }

    /**
     * Parses the metadata of an index.
     *
     * @param index the name of the index
     * @param metadata the metadata of the index in the response
     * @return the metadata of the index
     */
    protected IndexMetadata parseIndexMetadata(final String index, final Map<String, Object> metadata) {
        final IndexMetadata.Builder builder = new IndexMetadata.Builder(index)//
                .version(number(metadata, "version", 1))//
                .mappingVersion(number(metadata, "mapping_version", 1))//
                .settingsVersion(number(metadata, "settings_version", 1))//
                .aliasesVersion(number(metadata, "aliases_version", 1))//
                .state(IndexMetadata.State.valueOf(text(metadata, "state", "").toUpperCase(Locale.ROOT)))//
                .settings(Settings.builder().loadFromMap(object(metadata, "settings")).build())//
                .system(Boolean.TRUE.equals(metadata.get("system")))//
                .ingestionStatus(new IngestionStatus(Boolean.TRUE.equals(object(metadata, "ingestion_status").get("is_paused"))));
        if (metadata.get("routing_num_shards") instanceof final Number routingNumShards) {
            builder.setRoutingNumShards(routingNumShards.intValue());
        }
        final Map<String, Object> mappings = object(metadata, "mappings");
        for (final String type : mappings.keySet()) {
            builder.putMapping(new MappingMetadata(type, Map.of(type, object(mappings, type))));
        }
        for (final String alias : ShardResponseParser.strings(metadata.get("aliases"))) {
            builder.putAlias(new AliasMetadata.Builder(alias).build());
        }
        final Map<String, Object> primaryTerms = object(metadata, "primary_terms");
        builder.primaryTermsMap(
                primaryTerms.keySet().stream().collect(Collectors.toMap(Integer::valueOf, shard -> number(primaryTerms, shard, 0))));
        final Map<String, Object> inSyncAllocations = object(metadata, "in_sync_allocations");
        for (final String shard : inSyncAllocations.keySet()) {
            builder.putInSyncAllocationIds(Integer.parseInt(shard),
                    new HashSet<>(ShardResponseParser.strings(inSyncAllocations.get(shard))));
        }
        return builder.build();
    }

    /**
     * Parses the routing table.
     *
     * @param routingIndices the indices in the routing table in the response
     * @param metadataIndices the indices in the metadata in the response, which have the UUIDs of the indices
     * @return the routing table
     */
    protected RoutingTable parseRoutingTable(final Map<String, Object> routingIndices, final Map<String, Object> metadataIndices) {
        final RoutingTable.Builder builder = new RoutingTable.Builder();
        for (final String name : routingIndices.keySet()) {
            final Index index = new Index(name,
                    text(object(object(object(metadataIndices, name), "settings"), "index"), "uuid", IndexMetadata.INDEX_UUID_NA_VALUE));
            final IndexRoutingTable.Builder indexBuilder = new IndexRoutingTable.Builder(index);
            final Map<String, Object> shards = object(object(routingIndices, name), "shards");
            for (final String shard : shards.keySet()) {
                final ShardId shardId = new ShardId(index, Integer.parseInt(shard));
                final IndexShardRoutingTable.Builder shardBuilder = new IndexShardRoutingTable.Builder(shardId);
                ShardResponseParser.parseShardRoutings(shardId, ShardResponseParser.objects(shards.get(shard)))
                        .forEach(shardBuilder::addShard);
                indexBuilder.addIndexShard(shardBuilder.build());
            }
            builder.add(indexBuilder.build());
        }
        return builder.build();
    }

    /**
     * Parses the blocks.
     *
     * @param blocks the blocks in the response
     * @return the blocks
     */
    protected ClusterBlocks parseBlocks(final Map<String, Object> blocks) {
        final ClusterBlocks.Builder builder = new ClusterBlocks.Builder();
        final Map<String, Object> global = object(blocks, "global");
        global.keySet().forEach(id -> builder.addGlobalBlock(parseBlock(id, object(global, id))));
        final Map<String, Object> indices = object(blocks, "indices");
        for (final String index : indices.keySet()) {
            final Map<String, Object> indexBlocks = object(indices, index);
            indexBlocks.keySet().forEach(id -> builder.addIndexBlock(index, parseBlock(id, object(indexBlocks, id))));
        }
        return builder.build();
    }

    /**
     * Parses a block. A level that this library does not know is ignored.
     *
     * @param id the ID of the block
     * @param block the block in the response
     * @return the block
     */
    protected ClusterBlock parseBlock(final String id, final Map<String, Object> block) {
        final List<String> levels = ShardResponseParser.strings(block.get("levels"));
        final EnumSet<ClusterBlockLevel> blockLevels = EnumSet.allOf(ClusterBlockLevel.class);
        blockLevels.removeIf(level -> !levels.contains(level.name().toLowerCase(Locale.ROOT)));
        return new ClusterBlock(Integer.parseInt(id), text(block, "uuid", null), text(block, "description", ""),
                Boolean.TRUE.equals(block.get("retryable")), Boolean.TRUE.equals(block.get("disable_state_persistence")), false, null,
                blockLevels);
    }

    /**
     * Builds the curl request for the cluster state API.
     *
     * @param request the cluster state request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final ClusterStateRequest request) {
        // RestClusterStateAction
        final StringBuilder buf = new StringBuilder();
        buf.append("/_cluster/state");

        final List<String> metrics = new ArrayList<>();
        metrics.add("version");
        metrics.add("master_node"); // every engine accepts it, unlike cluster_manager_node
        if (request.routingTable()) {
            metrics.add("routing_table");
        }
        if (request.nodes()) {
            metrics.add("nodes");
        }
        if (request.metadata()) {
            metrics.add("metadata");
        }
        if (request.blocks()) {
            metrics.add("blocks");
        }
        if (request.customs()) {
            metrics.add("customs");
        }
        buf.append("/").append(String.join(",", metrics));

        if (request.indices() != null && request.indices().length > 0) {
            buf.append("/").append(UrlUtils.joinAndEncode(",", request.indices()));
        }

        final CurlRequest curlRequest = client.getCurlRequest(GET, buf.toString());
        if (request.local()) {
            curlRequest.param("local", "true");
        }
        if (request.waitForMetadataVersion() != null) {
            curlRequest.param("wait_for_metadata_version", String.valueOf(request.waitForMetadataVersion()));
        }
        if (request.waitForTimeout() != null) {
            curlRequest.param("wait_for_timeout", request.waitForTimeout().toString());
        }
        if (request.masterNodeTimeout() != null) {
            setClusterManagerTimeout(curlRequest, request.masterNodeTimeout());
        }
        appendIndicesOptions(curlRequest, request.indicesOptions(), new ClusterStateRequest().indicesOptions());
        return curlRequest;
    }
}
