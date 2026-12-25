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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.admin.indices.recovery.RecoveryAction;
import org.codelibs.fesen.opensearch.action.admin.indices.recovery.RecoveryRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.recovery.RecoveryResponse;
import org.codelibs.fesen.opensearch.cluster.routing.RecoverySource;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.index.Index;
import org.codelibs.fesen.opensearch.core.index.shard.ShardId;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.indices.recovery.RecoveryState;
import org.codelibs.fesen.opensearch.indices.replication.common.ReplicationLuceneIndex;

/**
 * Handles the indices recovery API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpRecoveryAction extends HttpAction {

    private static final Logger logger = LogManager.getLogger(HttpRecoveryAction.class);

    /** The limit of the files that are created from the numbers in a response, far more than a shard has. */
    private static final int MAX_ARTIFICIAL_FILES = 100_000;

    /** The recovery action. */
    protected final RecoveryAction action;

    /**
     * Creates a new instance.
     *
     * @param client the HTTP client
     * @param action the recovery action
     */
    public HttpRecoveryAction(final HttpClient client, final RecoveryAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the recovery request and notifies the listener with the response.
     *
     * @param request the recovery request
     * @param listener the listener to be notified with the recovery response or a failure
     */
    public void execute(final RecoveryRequest request, final ActionListener<RecoveryResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final RecoveryResponse recoveryResponse = fromXContent(parser);
                listener.onResponse(recoveryResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses a recovery response from the given parser. A shard with a type or a stage of recovery that this
     * library does not know is counted but has no recovery state.
     *
     * <p>The values that the API does not return are:</p>
     * <ul>
     * <li>the UUID of the index, and the UUIDs of the snapshot and its index: they are "_na_"</li>
     * <li>the roles, the version, the attributes and the ephemeral ID of the nodes</li>
     * <li>the number of the local translog operations, and the start and stop times of the index, translog and
     * verify index stages</li>
     * <li>the names and sizes of the files, unless the request is detailed: the numbers and the sizes of the
     * total, reused and recovered files are correct, but the files that they are calculated from are artificial</li>
     * </ul>
     * <p>The total time of a recovery in progress is the time when the response was created.</p>
     *
     * @param parser the content parser
     * @return the parsed recovery response
     * @throws IOException if parsing fails
     */
    protected RecoveryResponse fromXContent(final XContentParser parser) throws IOException {
        ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.nextToken(), parser);
        final Map<String, Object> indices = parser.mapOrdered();
        // The recovery response JSON is {"indexName":{"shards":[{...}]}} with no _shards header.
        int totalShards = 0;
        final Map<String, List<RecoveryState>> shardRecoveryStates = new LinkedHashMap<>();
        for (final String index : indices.keySet()) {
            final List<RecoveryState> recoveryStates = new ArrayList<>();
            for (final Map<String, Object> shard : ShardResponseParser.objects(object(indices, index).get("shards"))) {
                totalShards++;
                try {
                    recoveryStates.add(parseRecoveryState(index, shard));
                } catch (final IOException | RuntimeException e) {
                    logger.debug("Failed to parse a recovery of {}: {}", index, shard, e);
                }
            }
            shardRecoveryStates.put(index, recoveryStates);
        }
        return new RecoveryResponse(totalShards, totalShards, 0, shardRecoveryStates, new ArrayList<>());
    }

    /**
     * Parses the recovery of a shard. {@link RecoveryState} can only be filled from the format of the transport protocol.
     *
     * @param index the name of the index
     * @param shard the recovery in the response
     * @return the recovery state
     * @throws IOException if the recovery state cannot be created
     */
    protected RecoveryState parseRecoveryState(final String index, final Map<String, Object> shard) throws IOException {
        final String type = text(shard, "type", "");
        final Map<String, Object> source = object(shard, "source");
        final Map<String, Object> target = object(shard, "target");
        final Map<String, Object> translog = object(shard, "translog");
        final Map<String, Object> verifyIndex = object(shard, "verify_index");
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            writeTimer(out, shard);
            out.writeByte(RecoveryState.Stage.valueOf(text(shard, "stage", "")).id());
            new ShardId(new Index(index, Strings.UNKNOWN_UUID_VALUE), (int) number(shard, "id", 0)).writeTo(out);
            ShardResponseParser.writeRecoverySource(out, type, source);
            ShardResponseParser.parseNode(text(target, "id", ""), target).writeTo(out);
            out.writeOptionalWriteable(RecoverySource.Type.PEER.name().equals(type) //
                    ? ShardResponseParser.parseNode(text(source, "id", ""), source)
                    : null);
            writeIndex(out, object(shard, "index"));
            writeTimer(out, translog);
            out.writeVInt((int) number(translog, "recovered", 0));
            out.writeVInt((int) number(translog, "total", RecoveryState.Translog.UNKNOWN));
            out.writeVInt((int) number(translog, "total_on_start", RecoveryState.Translog.UNKNOWN));
            out.writeVInt(RecoveryState.Translog.UNKNOWN); // totalLocal
            writeTimer(out, verifyIndex);
            out.writeVLong(Math.max(0, number(verifyIndex, "check_index_time_in_millis", 0)));
            out.writeBoolean(Boolean.TRUE.equals(shard.get("primary")));
            return new RecoveryState(out.toStreamInput());
        }
    }

    /**
     * Writes a timer in the format of the transport protocol.
     *
     * @param out the output
     * @param times the object that has the times
     * @throws IOException if the timer cannot be written
     */
    protected void writeTimer(final StreamOutput out, final Map<String, Object> times) throws IOException {
        out.writeVLong(Math.max(0, number(times, "start_time_in_millis", 0)));
        out.writeVLong(1); // the start in nanoseconds: if it is 0, the timer ignores the total time
        out.writeVLong(Math.max(0, number(times, "stop_time_in_millis", 0)));
        out.writeVLong(Math.max(0, number(times, "total_time_in_millis", 0)));
    }

    /**
     * Writes the recovery of the files in the format of the transport protocol.
     *
     * @param out the output
     * @param index the recovery of the files in the response
     * @throws IOException if the files cannot be written
     */
    protected void writeIndex(final StreamOutput out, final Map<String, Object> index) throws IOException {
        writeTimer(out, index);
        final Map<String, Object> files = object(index, "files");
        if (files.containsKey("details")) {
            final List<Map<String, Object>> details = ShardResponseParser.objects(files.get("details"));
            out.writeVInt(details.size());
            for (final Map<String, Object> file : details) {
                writeFile(out, text(file, "name", ""), number(file, "length_in_bytes", 0), number(file, "recovered_in_bytes", 0),
                        Boolean.TRUE.equals(file.get("reused")));
            }
        } else {
            writeArtificialFiles(out, files, object(index, "size"));
        }
        out.writeBoolean(false); // complete
        writeThrottleTime(out, number(index, "source_throttle_time_in_millis", ReplicationLuceneIndex.UNKNOWN));
        writeThrottleTime(out, number(index, "target_throttle_time_in_millis", ReplicationLuceneIndex.UNKNOWN));
    }

    /**
     * Writes files that have the numbers and the sizes in the response, because {@link ReplicationLuceneIndex}
     * calculates them from its files and the response only has the files if the request is detailed. The first
     * reused and the first recovered file have the size of all of them, and the last of the other files has the rest.
     *
     * @param out the output
     * @param files the numbers of the files
     * @param size the sizes of the files
     * @throws IOException if the files cannot be written
     */
    protected void writeArtificialFiles(final StreamOutput out, final Map<String, Object> files, final Map<String, Object> size)
            throws IOException {
        final int total = (int) number(files, "total", 0);
        final int reused = (int) number(files, "reused", 0);
        final int recovered = (int) number(files, "recovered", 0);
        if (reused < 0 || recovered < 0 || total > MAX_ARTIFICIAL_FILES || (long) reused + recovered > total) {
            throw new IOException("Unexpected number of files: " + files);
        }
        final long reusedBytes = number(size, "reused_in_bytes", 0);
        final long recoveredBytes = number(size, "recovered_in_bytes", 0);
        final long bytes = number(size, "total_in_bytes", 0) - reusedBytes;
        out.writeVInt(total);
        for (int i = 0; i < total; i++) {
            final String name = "file_" + i;
            if (i < reused) {
                writeFile(out, name, i == 0 ? reusedBytes : 0, 0, true);
            } else if (i < reused + recovered) {
                final long length = i == reused ? recoveredBytes : 0;
                writeFile(out, name, length, length, false);
            } else if (i < total - 1) {
                writeFile(out, name, 1, 0, false); // a file is recovered if all of its bytes are, so it is not empty
            } else {
                final int others = total - reused - recovered - 1;
                writeFile(out, name, bytes - others - (recovered > 0 ? recoveredBytes : 0), recovered > 0 ? 0 : recoveredBytes, false);
            }
        }
    }

    /**
     * Writes a file in the format of the transport protocol.
     *
     * @param out the output
     * @param name the name of the file
     * @param length the size of the file
     * @param recovered the size of the recovered part
     * @param reused true if the file is not copied
     * @throws IOException if the file cannot be written
     */
    private void writeFile(final StreamOutput out, final String name, final long length, final long recovered, final boolean reused)
            throws IOException {
        out.writeString(name);
        out.writeVLong(length);
        out.writeVLong(recovered);
        out.writeBoolean(reused);
    }

    /**
     * Writes a throttle time in the format of the transport protocol.
     *
     * @param out the output
     * @param millis the time, or -1 if it is unknown
     * @throws IOException if the time cannot be written
     */
    private void writeThrottleTime(final StreamOutput out, final long millis) throws IOException {
        out.writeLong(millis < 0 ? ReplicationLuceneIndex.UNKNOWN : TimeUnit.MILLISECONDS.toNanos(millis));
    }

    /**
     * Builds a curl request for the recovery request.
     *
     * @param request the recovery request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final RecoveryRequest request) {
        // RestRecoveryAction
        final StringBuilder buf = new StringBuilder();
        if (request.indices() != null && request.indices().length > 0) {
            buf.append('/').append(UrlUtils.joinAndEncode(",", request.indices()));
        }
        buf.append("/_recovery");

        final CurlRequest curlRequest = client.getCurlRequest(GET, buf.toString());
        curlRequest.param("detailed", Boolean.toString(request.detailed()));
        curlRequest.param("active_only", Boolean.toString(request.activeOnly()));
        appendIndicesOptions(curlRequest, request.indicesOptions(), new RecoveryRequest().indicesOptions());
        return curlRequest;
    }
}
