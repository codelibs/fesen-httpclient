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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.StatsResponseUtils;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.stats.NodesStatsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.CommonStats;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.CommonStatsFlags.Flag;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.CommonStatsFlags;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.ShardStats;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.index.shard.ShardId;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.index.engine.CommitStats;
import org.codelibs.fesen.opensearch.index.seqno.RetentionLeases;
import org.codelibs.fesen.opensearch.index.seqno.SeqNoStats;

/**
 * Handles the Indices Stats API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpIndicesStatsAction extends HttpAction {

    /** The properties of a shard that are not in the common statistics. */
    private static final Set<String> SHARD_PROPERTIES = Set.of("routing", "commit", "seq_no", "retention_leases", "shard_path");

    /** The indices stats action definition. */
    protected IndicesStatsAction action;

    /** The action that parses the statistics in common with the nodes. */
    protected final HttpNodesStatsAction statsParser;

    /**
     * Creates a new HTTP indices stats action.
     *
     * @param client the HTTP client
     * @param action the indices stats action definition
     */
    public HttpIndicesStatsAction(final HttpClient client, final IndicesStatsAction action) {
        super(client);
        this.action = action;
        this.statsParser = new HttpNodesStatsAction(client, NodesStatsAction.INSTANCE);
    }

    /**
     * Executes the indices stats request and notifies the listener with the response.
     *
     * @param request the indices stats request
     * @param listener the listener to notify with the response or failure
     */
    public void execute(final IndicesStatsRequest request, final ActionListener<IndicesStatsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final IndicesStatsResponse indicesStatsResponse = fromXContent(parser);
                listener.onResponse(indicesStatsResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses the indices stats response from the XContent parser.
     *
     * <p>The statistics of the indices and the totals are computed from the statistics of the shards. The routing of a shard has
     * only the values in the response, see {@link StatsResponseUtils#shardRouting(ShardId, Map)}. The polling ingest statistics and
     * the document status counts of the indexing statistics are not available.
     *
     * @param parser the XContent parser positioned at the response body
     * @return the parsed indices stats response
     * @throws IOException if parsing fails
     */
    protected IndicesStatsResponse fromXContent(final XContentParser parser) throws IOException {
        Map<String, Object> shards = Collections.emptyMap();
        final List<ShardStats> shardStats = new ArrayList<>();
        if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
            throw new IOException("Expected START_OBJECT but got " + parser.currentToken());
        }
        while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
            final String fieldName = parser.currentName();
            parser.nextToken();
            if ("_shards".equals(fieldName)) {
                shards = parser.map();
            } else if ("indices".equals(fieldName)) {
                while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
                    final String index = parser.currentName();
                    parser.nextToken();
                    shardStats.addAll(parseIndex(parser, index));
                }
            } else {
                parser.skipChildren();
            }
        }
        return new IndicesStatsResponse(shardStats.toArray(ShardStats[]::new), StatsResponseUtils.intValue(shards, "total"),
                StatsResponseUtils.intValue(shards, "successful"), StatsResponseUtils.intValue(shards, "failed"),
                StatsResponseUtils.shardFailures(shards));
    }

    /**
     * Parses the statistics of the shards of an index.
     *
     * @param parser the XContent parser positioned at the start of the index object
     * @param index the name of the index
     * @return the statistics of the shards
     * @throws IOException if parsing fails
     */
    protected List<ShardStats> parseIndex(final XContentParser parser, final String index) throws IOException {
        final List<ShardStats> shardStats = new ArrayList<>();
        String uuid = Strings.UNKNOWN_UUID_VALUE;
        while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
            final String fieldName = parser.currentName();
            parser.nextToken();
            if ("uuid".equals(fieldName)) {
                uuid = parser.text();
            } else if ("shards".equals(fieldName)) {
                while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
                    final ShardId shardId = new ShardId(index, uuid, Integer.parseInt(parser.currentName()));
                    parser.nextToken();
                    while (parser.nextToken() != XContentParser.Token.END_ARRAY) {
                        shardStats.add(parseShard(parser, shardId));
                    }
                }
            } else {
                parser.skipChildren();
            }
        }
        return shardStats;
    }

    /**
     * Parses the statistics of a shard.
     *
     * @param parser the XContent parser positioned at the start of the shard object
     * @param shardId the shard ID
     * @return the statistics of the shard
     * @throws IOException if parsing fails
     */
    protected ShardStats parseShard(final XContentParser parser, final ShardId shardId) throws IOException {
        final Map<String, Object> properties = new HashMap<>();
        final CommonStats commonStats = new CommonStats();
        while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
            final String fieldName = parser.currentName();
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                parser.skipChildren();
            } else if (SHARD_PROPERTIES.contains(fieldName)) {
                properties.put(fieldName, parser.map());
            } else {
                parser.nextToken();
                statsParser.parseCommonStats(parser, fieldName, commonStats);
            }
        }
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            StatsResponseUtils.shardRouting(shardId, StatsResponseUtils.mapValue(properties, "routing")).writeTo(out);
            new CommonStats().writeTo(out);
            writeCommitStats(out, StatsResponseUtils.mapValue(properties, "commit"));
            final Map<String, Object> path = StatsResponseUtils.mapValue(properties, "shard_path");
            out.writeString(Objects.requireNonNullElse(path.get("state_path"), "").toString());
            out.writeString(Objects.requireNonNullElse(path.get("data_path"), "").toString());
            out.writeBoolean(Boolean.TRUE.equals(path.get("is_custom_data_path")));
            final Map<String, Object> seqNo = StatsResponseUtils.mapValue(properties, "seq_no");
            out.writeOptionalWriteable(seqNo.isEmpty() ? null
                    : new SeqNoStats(StatsResponseUtils.longValue(seqNo, "max_seq_no"),
                            StatsResponseUtils.longValue(seqNo, "local_checkpoint"),
                            StatsResponseUtils.longValue(seqNo, "global_checkpoint")));
            writeRetentionLeases(out, StatsResponseUtils.mapValue(properties, "retention_leases"));
            out.writeOptionalWriteable(null); // polling ingest stats
            final ShardStats shardStats = new ShardStats(out.toStreamInput());
            // the stream cannot have the negative values that some statistics use for unknown
            shardStats.getStats().add(commonStats);
            return shardStats;
        }
    }

    /**
     * Writes the optional commit statistics of a shard in the format of {@link CommitStats#writeTo(StreamOutput)}.
     *
     * @param out the output
     * @param commit the {@code commit} property of the shard
     * @throws IOException if writing fails
     */
    protected void writeCommitStats(final StreamOutput out, final Map<String, Object> commit) throws IOException {
        out.writeBoolean(!commit.isEmpty());
        if (!commit.isEmpty()) {
            final Map<String, Object> userData = StatsResponseUtils.mapValue(commit, "user_data");
            out.writeVInt(userData.size());
            for (final Map.Entry<String, Object> entry : userData.entrySet()) {
                out.writeString(entry.getKey());
                out.writeString(String.valueOf(entry.getValue()));
            }
            out.writeLong(StatsResponseUtils.longValue(commit, "generation"));
            out.writeOptionalString((String) commit.get("id"));
            out.writeInt(StatsResponseUtils.intValue(commit, "num_docs"));
        }
    }

    /**
     * Writes the optional retention lease statistics of a shard in the format of
     * {@link RetentionLeases#writeTo(StreamOutput)}.
     *
     * @param out the output
     * @param retentionLeases the {@code retention_leases} property of the shard
     * @throws IOException if writing fails
     */
    protected void writeRetentionLeases(final StreamOutput out, final Map<String, Object> retentionLeases) throws IOException {
        out.writeBoolean(!retentionLeases.isEmpty());
        if (!retentionLeases.isEmpty()) {
            out.writeVLong(StatsResponseUtils.longValue(retentionLeases, "primary_term"));
            out.writeVLong(StatsResponseUtils.longValue(retentionLeases, "version"));
            final List<Map<String, Object>> leases = StatsResponseUtils.listValue(retentionLeases, "leases");
            out.writeVInt(leases.size());
            for (final Map<String, Object> lease : leases) {
                out.writeString((String) lease.get("id"));
                out.writeZLong(StatsResponseUtils.longValue(lease, "retaining_seq_no"));
                out.writeVLong(StatsResponseUtils.longValue(lease, "timestamp"));
                out.writeString((String) lease.get("source"));
            }
        }
    }

    /**
     * Builds the curl request for the indices stats API.
     *
     * @param request the indices stats request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final IndicesStatsRequest request) {
        final StringBuilder buf = new StringBuilder();
        if (request.indices() != null && request.indices().length > 0) {
            buf.append('/').append(UrlUtils.joinAndEncode(",", request.indices()));
        }
        buf.append("/_stats");

        final String metric = getMetric(request.flags());
        if (metric.length() > 0) {
            buf.append('/').append(metric);
        }

        final CurlRequest curlRequest = client.getCurlRequest(GET, buf.toString());
        // the response is built from the statistics of the shards
        curlRequest.param("level", "shards");
        if (request.timeout() != null) {
            curlRequest.param("timeout", request.timeout().getStringRep());
        }

        // Add query parameters
        if (request.flags().completionDataFields() != null && request.flags().completionDataFields().length > 0) {
            curlRequest.param("completion_fields", String.join(",", request.flags().completionDataFields()));
        }
        if (request.flags().fieldDataFields() != null && request.flags().fieldDataFields().length > 0) {
            curlRequest.param("fielddata_fields", String.join(",", request.flags().fieldDataFields()));
        }
        if (request.flags().groups() != null && request.flags().groups().length > 0) {
            curlRequest.param("groups", String.join(",", request.flags().groups()));
        }
        if (request.flags().includeSegmentFileSizes()) {
            curlRequest.param("include_segment_file_sizes", "true");
        }
        if (request.flags().includeUnloadedSegments()) {
            curlRequest.param("include_unloaded_segments", "true");
        }
        appendIndicesOptions(curlRequest, request.indicesOptions(), new IndicesStatsRequest().indicesOptions());

        return curlRequest;
    }

    /**
     * Converts the stats flags to a comma-separated metric path segment.
     *
     * @param flags the common stats flags
     * @return the comma-separated metric names, or an empty string if all metrics are set
     */
    protected String getMetric(final CommonStatsFlags flags) {
        final List<String> metrics = new ArrayList<>();
        if (flags.isSet(Flag.Docs)) {
            metrics.add("docs");
        }
        if (flags.isSet(Flag.Store)) {
            metrics.add("store");
        }
        if (flags.isSet(Flag.Indexing)) {
            metrics.add("indexing");
        }
        if (flags.isSet(Flag.Get)) {
            metrics.add("get");
        }
        if (flags.isSet(Flag.Search)) {
            metrics.add("search");
        }
        if (flags.isSet(Flag.Merge)) {
            metrics.add("merge");
        }
        if (flags.isSet(Flag.Refresh)) {
            metrics.add("refresh");
        }
        if (flags.isSet(Flag.Flush)) {
            metrics.add("flush");
        }
        if (flags.isSet(Flag.Warmer)) {
            metrics.add("warmer");
        }
        if (flags.isSet(Flag.QueryCache)) {
            metrics.add("query_cache");
        }
        if (flags.isSet(Flag.FieldData)) {
            metrics.add("fielddata");
        }
        if (flags.isSet(Flag.Segments)) {
            metrics.add("segments");
        }
        if (flags.isSet(Flag.Completion)) {
            metrics.add("completion");
        }
        if (flags.isSet(Flag.Translog)) {
            metrics.add("translog");
        }
        if (flags.isSet(Flag.RequestCache)) {
            metrics.add("request_cache");
        }
        if (flags.isSet(Flag.Recovery)) {
            metrics.add("recovery");
        }

        // If all metrics are set, use _all or return empty
        if (metrics.size() == Flag.values().length) {
            return "";
        }
        return String.join(",", metrics);
    }
}
