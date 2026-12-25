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
import java.util.List;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStats;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsResponse;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.action.support.DefaultShardOperationFailedException;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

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
     * Parses a remote store stats response from the given parser. Shard counts are extracted while
     * per-index stats are skipped, so the returned response contains an empty stats array.
     *
     * @param parser the content parser
     * @return the parsed remote store stats response
     * @throws IOException if parsing fails
     */
    protected RemoteStoreStatsResponse fromXContent(final XContentParser parser) throws IOException {
        String fieldName = null;
        int totalShards = 0;
        int successfulShards = 0;
        int failedShards = 0;
        final List<DefaultShardOperationFailedException> shardFailures = new ArrayList<>();

        // Initialize parser - move to START_OBJECT
        XContentParser.Token token = parser.nextToken();
        if (token != XContentParser.Token.START_OBJECT) {
            throw new IOException("Expected START_OBJECT but got " + token);
        }

        // Move to first field or END_OBJECT
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                fieldName = parser.currentName();
            } else if (token == XContentParser.Token.START_OBJECT) {
                if ("_shards".equals(fieldName)) {
                    while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
                        if (token == XContentParser.Token.FIELD_NAME) {
                            fieldName = parser.currentName();
                        } else if (token == XContentParser.Token.VALUE_NUMBER) {
                            if ("total".equals(fieldName)) {
                                totalShards = parser.intValue();
                            } else if ("successful".equals(fieldName)) {
                                successfulShards = parser.intValue();
                            } else if ("failed".equals(fieldName)) {
                                failedShards = parser.intValue();
                            }
                        }
                    }
                } else if ("indices".equals(fieldName)) {
                    // Skip indices section - complex to parse
                    consumeObject(parser);
                } else {
                    consumeObject(parser);
                }
            }
        }

        // Build RemoteStoreStatsResponse with empty RemoteStoreStats array
        return new RemoteStoreStatsResponse(new RemoteStoreStats[0], totalShards, successfulShards, failedShards, shardFailures);
    }

    /**
     * Consumes the current object or array from the parser, including all nested structures.
     *
     * @param parser the content parser
     * @throws IOException if parsing fails
     */
    protected void consumeObject(final XContentParser parser) throws IOException {
        XContentParser.Token token;
        int depth = 1;
        while (depth > 0) {
            token = parser.nextToken();
            if (token == XContentParser.Token.START_OBJECT || token == XContentParser.Token.START_ARRAY) {
                depth++;
            } else if (token == XContentParser.Token.END_OBJECT || token == XContentParser.Token.END_ARRAY) {
                depth--;
            }
        }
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
