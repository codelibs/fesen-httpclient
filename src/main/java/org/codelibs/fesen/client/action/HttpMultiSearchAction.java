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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Locale;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.EngineInfo.EngineType;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.HttpClient.ContentType;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.search.MultiSearchAction;
import org.codelibs.fesen.opensearch.action.search.MultiSearchRequest;
import org.codelibs.fesen.opensearch.action.search.MultiSearchResponse;
import org.codelibs.fesen.opensearch.action.search.SearchRequest;
import org.codelibs.fesen.opensearch.action.support.IndicesOptions.WildcardStates;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesReference;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent;
import org.codelibs.fesen.opensearch.core.xcontent.XContent;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the Multi Search API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpMultiSearchAction extends HttpAction {

    /** The multi search action definition. */
    protected final MultiSearchAction action;

    /**
     * Creates a new HTTP multi search action.
     *
     * @param client the HTTP client
     * @param action the multi search action definition
     */
    public HttpMultiSearchAction(final HttpClient client, final MultiSearchAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the multi search request and notifies the listener with the response.
     *
     * @param request the multi search request
     * @param listener the listener to notify with the response or failure
     */
    public void execute(final MultiSearchRequest request, final ActionListener<MultiSearchResponse> listener) {
        String source = null;
        try {
            source = new String(writeMultiLineFormat(request, XContentType.JSON.xContent()));
        } catch (final Exception e) {
            throw new OpenSearchException("Failed to parse a request.", e);
        }
        getCurlRequest(request).body(source).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final MultiSearchResponse multiSearchResponse = MultiSearchResponse.fromXContext(parser);
                listener.onResponse(multiSearchResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Serializes the multi search request into the newline-delimited (NDJSON) multi-line format.
     *
     * @param multiSearchRequest the multi search request to serialize
     * @param xContent the content type used for serialization
     * @return the serialized request body bytes
     * @throws IOException if serialization fails
     */
    // MultiSearchRequest.writeMultiLineFormat(request, XContentFactory.xContent(XContentType.JSON))
    protected byte[] writeMultiLineFormat(final MultiSearchRequest multiSearchRequest, final XContent xContent) throws IOException {
        final ByteArrayOutputStream output = new ByteArrayOutputStream();
        for (final SearchRequest request : multiSearchRequest.requests()) {
            try (XContentBuilder xContentBuilder = XContentBuilder.builder(xContent)) {
                writeSearchRequestParams(request, xContentBuilder);
                BytesReference.bytes(xContentBuilder).writeTo(output);
            }
            output.write(xContent.streamSeparator());
            try (XContentBuilder xContentBuilder = XContentBuilder.builder(xContent)) {
                if (request.source() != null) {
                    request.source().toXContent(xContentBuilder, ToXContent.EMPTY_PARAMS);
                } else {
                    xContentBuilder.startObject();
                    xContentBuilder.endObject();
                }
                BytesReference.bytes(xContentBuilder).writeTo(output);
            }
            output.write(xContent.streamSeparator());
        }
        return output.toByteArray();
    }

    /**
     * Writes the header line parameters of a single search request, adjusting the output
     * for the target engine type (Elasticsearch 8 and OpenSearch 2 use a custom format).
     *
     * @param request the search request
     * @param xContentBuilder the builder to write the parameters to
     * @throws IOException if writing fails
     */
    //  MultiSearchRequest.writeSearchRequestParams(request, xContentBuilder)
    protected void writeSearchRequestParams(final SearchRequest request, final XContentBuilder xContentBuilder) throws IOException {
        final EngineType engineType = client.getEngineInfo().getType();
        if (engineType == EngineType.ELASTICSEARCH8 || engineType == EngineType.ELASTICSEARCH9 || engineType == EngineType.OPENSEARCH2) {
            xContentBuilder.startObject();
            if (request.indices() != null) {
                xContentBuilder.field("index", request.indices());
            }
            if (request.indicesOptions() != null && request.indicesOptions() != SearchRequest.DEFAULT_INDICES_OPTIONS) {
                WildcardStates.toXContent(request.indicesOptions().getExpandWildcards(), xContentBuilder);
                xContentBuilder.field("ignore_unavailable", request.indicesOptions().ignoreUnavailable());
                xContentBuilder.field("allow_no_indices", request.indicesOptions().allowNoIndices());
            }
            if (request.searchType() != null) {
                xContentBuilder.field("search_type", request.searchType().name().toLowerCase(Locale.ROOT));
            }
            xContentBuilder.field("ccs_minimize_roundtrips", request.isCcsMinimizeRoundtrips());
            if (request.requestCache() != null) {
                xContentBuilder.field("request_cache", request.requestCache());
            }
            if (request.preference() != null) {
                xContentBuilder.field("preference", request.preference());
            }
            if (request.routing() != null) {
                xContentBuilder.field("routing", request.routing());
            }
            if (request.allowPartialSearchResults() != null) {
                xContentBuilder.field("allow_partial_search_results", request.allowPartialSearchResults());
            }
            if (request.getCancelAfterTimeInterval() != null) {
                xContentBuilder.field("cancel_after_time_interval", request.getCancelAfterTimeInterval().getStringRep());
            }
            if (engineType == EngineType.OPENSEARCH2 && request.isPhaseTook() != null) {
                xContentBuilder.field("phase_took", request.isPhaseTook());
            }
            xContentBuilder.endObject();
        } else {
            MultiSearchRequest.writeSearchRequestParams(request, xContentBuilder);
        }
    }

    /**
     * Builds the curl request for the multi search API.
     *
     * @param request the multi search request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final MultiSearchRequest request) {
        // RestMultiSearchAction
        final CurlRequest curlRequest = client.getCurlRequest(GET, ContentType.X_NDJSON, "/_msearch");
        curlRequest.param("typed_keys", "true");
        if (request.maxConcurrentSearchRequests() > 0) {
            curlRequest.param("max_concurrent_searches", Integer.toString(request.maxConcurrentSearchRequests()));
        }
        return curlRequest;
    }
}
