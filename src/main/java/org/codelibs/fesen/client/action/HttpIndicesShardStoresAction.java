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
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.NodesResponseUtils;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresAction;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresResponse.StoreStatus.AllocationStatus;
import org.codelibs.fesen.opensearch.cluster.health.ClusterHealthStatus;
import org.codelibs.fesen.opensearch.common.CheckedBiConsumer;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.rest.RestStatus;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the Indices Shard Stores API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpIndicesShardStoresAction extends HttpAction {

    private static final Logger logger = LogManager.getLogger(HttpIndicesShardStoresAction.class);

    /** The indices shard stores action definition. */
    protected final IndicesShardStoresAction action;

    /**
     * Creates a new HTTP indices shard stores action.
     *
     * @param client the HTTP client
     * @param action the indices shard stores action definition
     */
    public HttpIndicesShardStoresAction(final HttpClient client, final IndicesShardStoresAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the indices shard stores request and notifies the listener with the response.
     *
     * @param request the indices shard stores request
     * @param listener the listener to notify with the response or failure
     */
    public void execute(final IndicesShardStoresRequest request, final ActionListener<IndicesShardStoresResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final IndicesShardStoresResponse indicesShardStoresResponse = fromXContent(parser);
                listener.onResponse(indicesShardStoresResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses the indices shard stores response from the XContent parser. A store or a failure with a status
     * that this library does not know is left out. The exceptions have the type and the reason of the ones on
     * the server as their message. OpenSearch does not return the roles and the version of the nodes: the
     * roles are empty and the version is the one of this library then.
     *
     * @param parser the XContent parser positioned at the response body
     * @return the parsed indices shard stores response
     * @throws IOException if parsing fails
     */
    protected IndicesShardStoresResponse fromXContent(final XContentParser parser) throws IOException {
        ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.nextToken(), parser);
        final Map<String, Object> response = parser.mapOrdered();
        // the constructors are not accessible, so the response is read from the format of the transport protocol
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            final Map<String, Object> indices = object(response, "indices");
            out.writeVInt(indices.size());
            for (final String index : indices.keySet()) {
                out.writeString(index);
                final Map<String, Object> shards = object(object(indices, index), "shards");
                out.writeVInt(shards.size());
                for (final String shard : shards.keySet()) {
                    out.writeInt(Integer.parseInt(shard));
                    writeItems(out, object(shards, shard).get("stores"), this::writeStoreStatus);
                }
            }
            writeItems(out, response.get("failures"), this::writeFailure);
            return new IndicesShardStoresResponse(out.toStreamInput());
        }
    }

    /**
     * Writes a list in the format of the transport protocol. An item that cannot be written is left out.
     *
     * @param out the output
     * @param items the items in the response
     * @param writer writes an item
     * @throws IOException if the list cannot be written
     */
    private void writeItems(final StreamOutput out, final Object items,
            final CheckedBiConsumer<StreamOutput, Map<String, Object>, IOException> writer) throws IOException {
        final List<byte[]> written = new ArrayList<>();
        for (final Map<String, Object> item : ShardResponseParser.objects(items)) {
            try (final ByteArrayStreamOutput buffer = new ByteArrayStreamOutput()) {
                writer.accept(buffer, item);
                written.add(buffer.toByteArray());
            } catch (final IOException | RuntimeException e) {
                logger.debug("Failed to parse a store or a failure: {}", item, e);
            }
        }
        out.writeVInt(written.size());
        for (final byte[] item : written) {
            out.writeBytes(item, 0, item.length);
        }
    }

    /**
     * Writes a store of a shard in the format of the transport protocol.
     *
     * @param out the output
     * @param store the store in the response
     * @throws IOException if the store cannot be written
     */
    protected void writeStoreStatus(final StreamOutput out, final Map<String, Object> store) throws IOException {
        // the name of the property that has the node is the node ID
        final String nodeId = store.keySet().stream().filter(key -> store.get(key) instanceof Map && !"store_exception".equals(key))
                .findFirst().orElseThrow();
        ShardResponseParser.parseNode(nodeId, object(store, nodeId)).writeToWithAttribute(out);
        out.writeOptionalString(text(store, "allocation_id", null));
        out.writeByte((byte) AllocationStatus.valueOf(text(store, "allocation", "").toUpperCase(Locale.ROOT)).ordinal());
        final Exception storeException = NodesResponseUtils.cause(store.get("store_exception"));
        out.writeBoolean(storeException != null);
        if (storeException != null) {
            out.writeException(storeException);
        }
    }

    /**
     * Writes a failure to read the store of a node in the format of the transport protocol.
     *
     * @param out the output
     * @param failure the failure in the response
     * @throws IOException if the failure cannot be written
     */
    protected void writeFailure(final StreamOutput out, final Map<String, Object> failure) throws IOException {
        out.writeOptionalString(text(failure, "index", null));
        out.writeVInt((int) number(failure, "shard", 0));
        out.writeException(NodesResponseUtils.cause(failure.get("reason")));
        RestStatus.writeTo(out, RestStatus.valueOf(text(failure, "status", "")));
        out.writeString(text(failure, "node", ""));
    }

    /**
     * Builds the curl request for the indices shard stores API.
     *
     * @param request the indices shard stores request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final IndicesShardStoresRequest request) {
        // RestIndicesShardStoresAction
        final StringBuilder buf = new StringBuilder();
        if (request.indices() != null && request.indices().length > 0) {
            buf.append('/').append(UrlUtils.joinAndEncode(",", request.indices()));
        }
        buf.append("/_shard_stores");

        final CurlRequest curlRequest = client.getCurlRequest(GET, buf.toString());
        if (request.shardStatuses() != null && !request.shardStatuses().isEmpty()) {
            final List<String> statuses = new ArrayList<>();
            for (final ClusterHealthStatus status : request.shardStatuses()) {
                statuses.add(status.name().toLowerCase());
            }
            curlRequest.param("status", String.join(",", statuses));
        }
        appendIndicesOptions(curlRequest, request.indicesOptions(), new IndicesShardStoresRequest().indicesOptions());
        return curlRequest;
    }
}
