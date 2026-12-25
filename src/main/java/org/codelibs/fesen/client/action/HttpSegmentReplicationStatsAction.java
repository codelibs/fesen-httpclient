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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.index.shard.ShardId;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.index.SegmentReplicationPerGroupStats;

/**
 * Handles the segment replication stats API over HTTP for OpenSearch/Elasticsearch.
 * Uses the CAT segment replication endpoint to retrieve replication statistics.
 */
public class HttpSegmentReplicationStatsAction extends HttpAction {

    /** The segment replication stats action definition. */
    protected SegmentReplicationStatsAction action;

    /**
     * Creates a new HTTP segment replication stats action.
     *
     * @param client the HTTP client used to send requests
     * @param action the segment replication stats action definition
     */
    public HttpSegmentReplicationStatsAction(final HttpClient client, final SegmentReplicationStatsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the segment replication stats request and notifies the listener with the response.
     *
     * @param request the segment replication stats request
     * @param listener the listener notified with the response or a failure
     */
    public void execute(final SegmentReplicationStatsRequest request, final ActionListener<SegmentReplicationStatsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final SegmentReplicationStatsResponse segmentReplicationStatsResponse = fromXContent(parser);
                listener.onResponse(segmentReplicationStatsResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses the CAT segment replication response, which has a row for each replica.
     *
     * <p>The rows do not have the numbers of the shards, which are 0, the failures, the UUID of the index and the allocation ID of
     * the replica, which are {@code _na_}, and the current replication time, which is 0. The current replication state is null. The
     * node of the replica is in the rows but has no place in the response.
     *
     * @param parser the parser positioned at the response content
     * @return the segment replication stats response
     * @throws IOException if parsing fails
     */
    protected SegmentReplicationStatsResponse fromXContent(final XContentParser parser) throws IOException {
        final Map<ShardId, List<Map<String, Object>>> replicas = new LinkedHashMap<>();
        for (final Object row : parser.list()) {
            @SuppressWarnings("unchecked")
            final Map<String, Object> replica = (Map<String, Object>) row;
            replicas.computeIfAbsent(ShardId.fromString((String) replica.get("shardId")), key -> new ArrayList<>()).add(replica);
        }
        final Map<String, List<SegmentReplicationPerGroupStats>> replicationStats = new HashMap<>();
        for (final Map.Entry<ShardId, List<Map<String, Object>>> entry : replicas.entrySet()) {
            replicationStats.computeIfAbsent(entry.getKey().getIndexName(), key -> new ArrayList<>())
                    .add(toPerGroupStats(entry.getKey(), entry.getValue()));
        }
        return new SegmentReplicationStatsResponse(0, 0, 0, replicationStats, Collections.emptyList());
    }

    /**
     * Creates the statistics of the replicas of a shard.
     *
     * @param shardId the shard ID
     * @param replicas the rows of the replicas
     * @return the statistics
     * @throws IOException if the statistics cannot be created
     */
    protected SegmentReplicationPerGroupStats toPerGroupStats(final ShardId shardId, final List<Map<String, Object>> replicas)
            throws IOException {
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            shardId.writeTo(out);
            out.writeVInt(replicas.size());
            for (final Map<String, Object> replica : replicas) {
                // the format of SegmentReplicationShardStats#writeTo
                out.writeString(Strings.UNKNOWN_UUID_VALUE); // allocation ID
                out.writeVLong(toLong(replica.get("checkpoints_behind")));
                out.writeVLong(toLong(replica.get("bytes_behind")));
                out.writeVLong(0); // current replication time
                out.writeVLong(toLong(replica.get("last_completed_lag")));
                out.writeVLong(toLong(replica.get("current_lag")));
            }
            // every row has the count of the shard
            out.writeVLong(toLong(replicas.get(0).get("rejected_requests")));
            return new SegmentReplicationPerGroupStats(out.toStreamInput());
        }
    }

    /**
     * Converts the value of a column to a number.
     *
     * @param value the value, or null if the engine does not have it
     * @return the number
     */
    protected long toLong(final Object value) {
        return value == null ? 0 : Long.parseLong(value.toString());
    }

    /**
     * Builds the curl request for the segment replication stats API.
     *
     * @param request the segment replication stats request
     * @return the curl request for the CAT segment replication endpoint
     */
    protected CurlRequest getCurlRequest(final SegmentReplicationStatsRequest request) {
        final StringBuilder buf = new StringBuilder();
        buf.append("/_cat/segment_replication");
        if (request.indices() != null && request.indices().length > 0) {
            buf.append('/').append(UrlUtils.joinAndEncode(",", request.indices()));
        }

        final CurlRequest curlRequest = client.getCurlRequest(GET, buf.toString());

        // Request JSON format
        curlRequest.param("format", "json");
        // without the units, the values are rounded
        curlRequest.param("bytes", "b");
        curlRequest.param("time", "ms");

        if (request.detailed()) {
            curlRequest.param("detailed", "true");
        }
        if (request.activeOnly()) {
            curlRequest.param("active_only", "true");
        }
        if (request.shards() != null && request.shards().length > 0) {
            curlRequest.param("shards", String.join(",", request.shards()));
        }

        return curlRequest;
    }
}
