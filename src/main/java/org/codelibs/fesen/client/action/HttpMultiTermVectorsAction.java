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
import java.util.List;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.common.xcontent.json.JsonXContent;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsAction;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsItemResponse;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsRequest;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsResponse;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsRequest;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the Multi Term Vectors API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpMultiTermVectorsAction extends HttpAction {

    /** The multi term vectors action definition. */
    protected final MultiTermVectorsAction action;

    /**
     * Creates a new HTTP multi term vectors action.
     *
     * @param client the HTTP client
     * @param action the multi term vectors action definition
     */
    public HttpMultiTermVectorsAction(final HttpClient client, final MultiTermVectorsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the multi term vectors request and notifies the listener with the response.
     *
     * @param request the multi term vectors request
     * @param listener the listener to notify with the response or failure
     */
    public void execute(final MultiTermVectorsRequest request, final ActionListener<MultiTermVectorsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final MultiTermVectorsResponse multiResponse = fromXContent(parser);
                listener.onResponse(multiResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses the multi term vectors response from the XContent parser. An item with an error becomes a
     * {@link MultiTermVectorsResponse.Failure}.
     *
     * @param parser the XContent parser positioned at the response body
     * @return the parsed multi term vectors response
     * @throws IOException if parsing fails
     */
    protected MultiTermVectorsResponse fromXContent(final XContentParser parser) throws IOException {
        String fieldName = null;
        final List<MultiTermVectorsItemResponse> items = new ArrayList<>();

        XContentParser.Token token = parser.nextToken();
        if (token != XContentParser.Token.START_OBJECT) {
            throw new IOException("Expected START_OBJECT but got " + token);
        }

        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                fieldName = parser.currentName();
            } else if (token == XContentParser.Token.START_ARRAY && "docs".equals(fieldName)) {
                while ((token = parser.nextToken()) != XContentParser.Token.END_ARRAY) {
                    if (token == XContentParser.Token.START_OBJECT) {
                        items.add(HttpTermVectorsAction.parseItem(parser));
                    }
                }
            } else if (token == XContentParser.Token.START_OBJECT) {
                parser.skipChildren();
            }
        }

        return new MultiTermVectorsResponse(items.toArray(new MultiTermVectorsItemResponse[0]));
    }

    /**
     * Builds the curl request for the multi term vectors API, including the request body.
     *
     * @param request the multi term vectors request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final MultiTermVectorsRequest request) {
        // Determine common index if all requests share the same index
        final List<TermVectorsRequest> requests = request.getRequests();
        String commonIndex = null;
        if (!requests.isEmpty()) {
            commonIndex = requests.get(0).index();
            for (final TermVectorsRequest tvRequest : requests) {
                if (!commonIndex.equals(tvRequest.index())) {
                    commonIndex = null;
                    break;
                }
            }
        }

        final StringBuilder buf = new StringBuilder();
        if (commonIndex != null) {
            buf.append('/').append(UrlUtils.encode(commonIndex));
        }
        buf.append("/_mtermvectors");

        final CurlRequest curlRequest = client.getCurlRequest(POST, buf.toString());

        // Build request body with docs using XContentBuilder for safe JSON construction
        try (final XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject();
            builder.startArray("docs");
            for (final TermVectorsRequest tvRequest : requests) {
                builder.startObject();
                builder.field("_index", tvRequest.index());
                if (tvRequest.id() != null) {
                    builder.field("_id", tvRequest.id());
                }
                if (tvRequest.selectedFields() != null && tvRequest.selectedFields().size() > 0) {
                    builder.field("fields", tvRequest.selectedFields());
                }
                if (!tvRequest.offsets()) {
                    builder.field("offsets", false);
                }
                if (!tvRequest.positions()) {
                    builder.field("positions", false);
                }
                if (!tvRequest.payloads()) {
                    builder.field("payloads", false);
                }
                if (tvRequest.termStatistics()) {
                    builder.field("term_statistics", true);
                }
                if (!tvRequest.fieldStatistics()) {
                    builder.field("field_statistics", false);
                }
                builder.endObject();
            }
            builder.endArray();
            builder.endObject();
            curlRequest.body(builder.toString());
        } catch (final IOException e) {
            throw new RuntimeException("Failed to build request body", e);
        }

        return curlRequest;
    }
}
