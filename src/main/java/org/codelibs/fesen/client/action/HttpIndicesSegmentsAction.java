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

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.admin.indices.segments.IndicesSegmentResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.segments.IndicesSegmentsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.segments.IndicesSegmentsRequest;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the Indices Segments API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpIndicesSegmentsAction extends HttpAction {

    /** The indices segments action definition. */
    protected final IndicesSegmentsAction action;

    /**
     * Creates a new HTTP indices segments action.
     *
     * @param client the HTTP client
     * @param action the indices segments action definition
     */
    public HttpIndicesSegmentsAction(final HttpClient client, final IndicesSegmentsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the indices segments request and notifies the listener with the response.
     *
     * @param request the indices segments request
     * @param listener the listener to notify with the response or failure
     */
    public void execute(final IndicesSegmentsRequest request, final ActionListener<IndicesSegmentResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final IndicesSegmentResponse indicesSegmentResponse = fromXContent(parser);
                listener.onResponse(indicesSegmentResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses the indices segments response from the XContent parser.
     *
     * @param parser the XContent parser positioned at the response body
     * @return the parsed indices segments response
     * @throws IOException if parsing fails
     */
    protected IndicesSegmentResponse fromXContent(final XContentParser parser) throws IOException {
        String fieldName = null;
        int totalShards = 0;
        int successfulShards = 0;
        int failedShards = 0;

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
                    consumeObject(parser);
                } else {
                    consumeObject(parser);
                }
            }
        }

        // IndicesSegmentResponse has package-private constructors, so use ByteArrayStreamOutput
        // BroadcastResponse wire format: totalShards(int), successfulShards(int), failedShards(int), shardFailures(vint size)
        // Then IndicesSegmentResponse reads: ShardSegments array(vint size)
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            out.writeVInt(totalShards);
            out.writeVInt(successfulShards);
            out.writeVInt(failedShards);
            out.writeVInt(0); // no shard failures
            out.writeVInt(0); // no ShardSegments
            return action.getResponseReader().read(out.toStreamInput());
        }
    }

    /**
     * Consumes and discards the current JSON object or array, including nested structures.
     *
     * @param parser the XContent parser positioned inside the object or array to skip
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
     * Builds the curl request for the indices segments API.
     *
     * @param request the indices segments request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final IndicesSegmentsRequest request) {
        // RestIndicesSegmentsAction
        final StringBuilder buf = new StringBuilder();
        if (request.indices() != null && request.indices().length > 0) {
            buf.append('/').append(UrlUtils.joinAndEncode(",", request.indices()));
        }
        buf.append("/_segments");

        final CurlRequest curlRequest = client.getCurlRequest(GET, buf.toString());
        if (request.verbose()) { // Elasticsearch 8 and later do not have it
            curlRequest.param("verbose", "true");
        }
        appendIndicesOptions(curlRequest, request.indicesOptions(), new IndicesSegmentsRequest().indicesOptions());
        return curlRequest;
    }
}
