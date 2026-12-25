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

import static org.codelibs.fesen.client.util.StatsResponseUtils.doubleValue;
import static org.codelibs.fesen.client.util.StatsResponseUtils.intValue;
import static org.codelibs.fesen.client.util.StatsResponseUtils.listValue;
import static org.codelibs.fesen.client.util.StatsResponseUtils.longValue;
import static org.codelibs.fesen.client.util.StatsResponseUtils.mapValue;

import java.io.IOException;
import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.StatsResponseUtils;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.index.shard.ShardId;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.index.remote.RemoteSegmentTransferTracker;
import org.codelibs.fesen.opensearch.index.remote.RemoteTranslogTransferTracker;
import org.codelibs.fesen.opensearch.index.store.DirectoryFileTransferTracker;

/**
 * Handles the remote store stats API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpRemoteStoreStatsAction extends HttpAction {

    /** The remote store stats action. */
    protected RemoteStoreStatsAction action;

    /**
     * Creates a new instance.
     *
     * @param client the HTTP client
     * @param action the remote store stats action
     */
    public HttpRemoteStoreStatsAction(final HttpClient client, final RemoteStoreStatsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the remote store stats request and notifies the listener with the response.
     *
     * @param request the remote store stats request
     * @param listener the listener to be notified with the remote store stats response or a failure
     */
    public void execute(final RemoteStoreStatsRequest request, final ActionListener<RemoteStoreStatsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final RemoteStoreStatsResponse remoteStoreStatsResponse = fromXContent(parser);
                listener.onResponse(remoteStoreStatsResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses a remote store stats response from the given parser.
     *
     * <p>The routing of a shard has only the values in the response, see {@link StatsResponseUtils#shardRouting(ShardId, Map)}, and
     * the UUID of the index is unknown. See {@link #toSegmentStats(ShardId, Map)} for the segment statistics that are not
     * available.
     *
     * @param parser the content parser
     * @return the parsed remote store stats response
     * @throws IOException if parsing fails
     */
    protected RemoteStoreStatsResponse fromXContent(final XContentParser parser) throws IOException {
        final Map<String, Object> response = parser.map();
        final Map<String, Object> summary = mapValue(response, "_shards");
        final Map<String, Object> indices = mapValue(response, "indices");
        int count = 0;
        try (final ByteArrayStreamOutput stats = new ByteArrayStreamOutput();
                final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            for (final String index : indices.keySet()) {
                final Map<String, Object> shards = mapValue(mapValue(indices, index), "shards");
                for (final String id : shards.keySet()) {
                    final ShardId shardId = new ShardId(index, Strings.UNKNOWN_UUID_VALUE, Integer.parseInt(id));
                    for (final Map<String, Object> shard : listValue(shards, id)) {
                        // the format of RemoteStoreStats#writeTo
                        stats.writeOptionalWriteable(toSegmentStats(shardId, mapValue(shard, "segment")));
                        stats.writeOptionalWriteable(toTranslogStats(shardId, mapValue(shard, "translog")));
                        StatsResponseUtils.shardRouting(shardId, mapValue(shard, "routing")).writeTo(stats);
                        count++;
                    }
                }
            }
            // the format of RemoteStoreStatsResponse#writeTo
            out.writeVInt(intValue(summary, "total"));
            out.writeVInt(intValue(summary, "successful"));
            out.writeVInt(intValue(summary, "failed"));
            out.writeList(StatsResponseUtils.shardFailures(summary));
            out.writeVInt(count);
            out.writeBytes(stats.toByteArray());
            return new RemoteStoreStatsResponse(out.toStreamInput());
        }
    }

    /**
     * Creates the segment statistics of a shard.
     *
     * <p>The response has only the difference of the local and the remote refresh number, so the local number is the difference and
     * the remote number is 0. The total times of the uploads and the downloads are not in the response and are 0.
     *
     * @param shardId the shard ID
     * @param segment the {@code segment} property of the shard
     * @return the segment statistics
     */
    protected RemoteSegmentTransferTracker.Stats toSegmentStats(final ShardId shardId, final Map<String, Object> segment) {
        final Map<String, Object> download = mapValue(segment, "download");
        final Map<String, Object> downloadSize = mapValue(download, "total_download_size");
        final DirectoryFileTransferTracker.Stats directory =
                new DirectoryFileTransferTracker.Stats.Builder().lastTransferTimestampMs(longValue(download, "last_sync_timestamp"))
                        .transferredBytesStarted(longValue(downloadSize, "started_bytes"))
                        .transferredBytesSucceeded(longValue(downloadSize, "succeeded_bytes"))
                        .transferredBytesFailed(longValue(downloadSize, "failed_bytes"))
                        .lastSuccessfulTransferInBytes(longValue(mapValue(download, "download_size_in_bytes"), "last_successful"))
                        .transferredBytesMovingAverage(movingAverage(download, "download_size_in_bytes"))
                        .transferredBytesPerSecMovingAverage(movingAverage(download, "download_speed_in_bytes_per_sec")).build();
        final Map<String, Object> upload = mapValue(segment, "upload");
        final Map<String, Object> uploads = mapValue(upload, "total_uploads");
        final Map<String, Object> uploadSize = mapValue(upload, "total_upload_size");
        return new RemoteSegmentTransferTracker.Stats.Builder().shardId(shardId)
                .localRefreshClockTimeMs(longValue(upload, "local_refresh_timestamp_in_millis"))
                .remoteRefreshClockTimeMs(longValue(upload, "remote_refresh_timestamp_in_millis"))
                .refreshTimeLagMs(longValue(upload, "refresh_time_lag_in_millis")).localRefreshNumber(longValue(upload, "refresh_lag"))
                .bytesLag(longValue(upload, "bytes_lag")).rejectionCount(longValue(upload, "backpressure_rejection_count"))
                .consecutiveFailuresCount(longValue(upload, "consecutive_failure_count")).totalUploadsStarted(longValue(uploads, "started"))
                .totalUploadsSucceeded(longValue(uploads, "succeeded")).totalUploadsFailed(longValue(uploads, "failed"))
                .uploadBytesStarted(longValue(uploadSize, "started_bytes")).uploadBytesSucceeded(longValue(uploadSize, "succeeded_bytes"))
                .uploadBytesFailed(longValue(uploadSize, "failed_bytes"))
                .lastSuccessfulRemoteRefreshBytes(longValue(mapValue(upload, "remote_refresh_size_in_bytes"), "last_successful"))
                .uploadBytesMovingAverage(movingAverage(upload, "remote_refresh_size_in_bytes"))
                .uploadBytesPerSecMovingAverage(movingAverage(upload, "upload_speed_in_bytes_per_sec"))
                .uploadTimeMovingAverage(movingAverage(upload, "remote_refresh_latency_in_millis"))
                .directoryFileTransferTrackerStats(directory).build();
    }

    /**
     * Creates the translog statistics of a shard.
     *
     * @param shardId the shard ID
     * @param translog the {@code translog} property of the shard
     * @return the translog statistics
     */
    protected RemoteTranslogTransferTracker.Stats toTranslogStats(final ShardId shardId, final Map<String, Object> translog) {
        final Map<String, Object> download = mapValue(translog, "download");
        final Map<String, Object> upload = mapValue(translog, "upload");
        final Map<String, Object> uploads = mapValue(upload, "total_uploads");
        final Map<String, Object> uploadSize = mapValue(upload, "total_upload_size");
        return new RemoteTranslogTransferTracker.Stats.Builder().shardId(shardId)
                .lastSuccessfulUploadTimestamp(longValue(upload, "last_successful_upload_timestamp"))
                .totalUploadsStarted(longValue(uploads, "started")).totalUploadsSucceeded(longValue(uploads, "succeeded"))
                .totalUploadsFailed(longValue(uploads, "failed")).uploadBytesStarted(longValue(uploadSize, "started_bytes"))
                .uploadBytesSucceeded(longValue(uploadSize, "succeeded_bytes")).uploadBytesFailed(longValue(uploadSize, "failed_bytes"))
                .totalUploadTimeInMillis(longValue(upload, "total_upload_time_in_millis"))
                .uploadBytesMovingAverage(movingAverage(upload, "upload_size_in_bytes"))
                .uploadBytesPerSecMovingAverage(movingAverage(upload, "upload_speed_in_bytes_per_sec"))
                .uploadTimeMovingAverage(movingAverage(upload, "upload_time_in_millis"))
                .lastSuccessfulDownloadTimestamp(longValue(download, "last_successful_download_timestamp"))
                .totalDownloadsSucceeded(longValue(mapValue(download, "total_downloads"), "succeeded"))
                .downloadBytesSucceeded(longValue(mapValue(download, "total_download_size"), "succeeded_bytes"))
                .totalDownloadTimeInMillis(longValue(download, "total_download_time_in_millis"))
                .downloadBytesMovingAverage(movingAverage(download, "download_size_in_bytes"))
                .downloadBytesPerSecMovingAverage(movingAverage(download, "download_speed_in_bytes_per_sec"))
                .downloadTimeMovingAverage(movingAverage(download, "download_time_in_millis")).build();
    }

    /**
     * Returns the moving average of a value.
     *
     * @param stats the statistics
     * @param key the name of the value
     * @return the moving average
     */
    protected double movingAverage(final Map<String, Object> stats, final String key) {
        return doubleValue(mapValue(stats, key), "moving_avg");
    }

    /**
     * Builds a curl request for the remote store stats request.
     *
     * @param request the remote store stats request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final RemoteStoreStatsRequest request) {
        final StringBuilder buf = new StringBuilder();
        buf.append("/_remotestore/stats");
        if (request.indices() != null && request.indices().length > 0) {
            buf.append('/').append(UrlUtils.joinAndEncode(",", request.indices()));
        } else {
            // there is no endpoint without an index
            buf.append("/_all");
        }
        if (request.shards() != null && request.shards().length > 0) {
            buf.append('/').append(String.join(",", request.shards()));
        }
        final CurlRequest curlRequest = client.getCurlRequest(GET, buf.toString());
        if (request.local()) {
            curlRequest.param("local", "true");
        }
        return curlRequest;
    }
}
