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
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.search.SearchAction;
import org.codelibs.fesen.opensearch.action.search.SearchRequest;
import org.codelibs.fesen.opensearch.action.search.SearchResponse;
import org.codelibs.fesen.opensearch.action.search.SearchType;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent;
import org.codelibs.fesen.opensearch.core.xcontent.XContentHelper;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.search.SearchHits;
import org.codelibs.fesen.opensearch.search.builder.SearchSourceBuilder;

/**
 * Handles the search API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpSearchAction extends HttpAction {

    /** The search action. */
    protected final SearchAction action;

    /**
     * Creates a new instance.
     *
     * @param client the HTTP client
     * @param action the search action
     */
    public HttpSearchAction(final HttpClient client, final SearchAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the search request and notifies the listener with the response.
     *
     * @param request the search request
     * @param listener the listener to be notified with the search response or a failure
     */
    public void execute(final SearchRequest request, final ActionListener<SearchResponse> listener) {
        getCurlRequest(request).body(getQuerySource(request)).execute(response -> {
            try (final XContentParser parser = createParser(response, ACCEPT_ANY, SearchHits.Fields.HITS)) {
                final SearchResponse searchResponse = SearchResponse.fromXContent(parser);
                if (searchResponse.getHits() == null) {
                    listener.onFailure(toOpenSearchException(response, new OpenSearchException("hits is null.")));
                } else {
                    listener.onResponse(searchResponse);
                }
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Converts the search source of the request to a JSON string.
     *
     * @param request the search request
     * @return the JSON representation of the search source, or null if the request has no source
     */
    protected String getQuerySource(final SearchRequest request) {
        final SearchSourceBuilder source = request.source();
        if (source != null) {
            try {
                return XContentHelper.toXContent(source, XContentType.JSON, ToXContent.EMPTY_PARAMS, false).utf8ToString();
            } catch (final IOException e) {
                throw new OpenSearchException(e);
            }
        }
        return null;
    }

    /**
     * Builds a curl request for the search request.
     *
     * @param request the search request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final SearchRequest request) {
        // RestSearchAction#preparePointInTime rejects [indices], [indicesOptions], [routing],
        // [preference] and [ccs_minimize_roundtrips] with a 400 whenever the search carries a
        // point in time, and over HTTP a 400 on a request with a body manifests as an indefinite
        // hang rather than an error. A PIT already binds its own indices, routing and preference
        // -- they are given to CreatePitRequest instead -- so none of them may be sent here.
        final boolean hasPointInTime = request.source() != null && request.source().pointInTimeBuilder() != null;
        final CurlRequest curlRequest =
                hasPointInTime ? client.getCurlRequest(POST, "/_search") : client.getCurlRequest(POST, "/_search", request.indices());
        if (request.pipeline() != null) {
            curlRequest.param("search_pipeline", request.pipeline());
        }
        if (request.getCancelAfterTimeInterval() != null) {
            curlRequest.param("cancel_after_time_interval", request.getCancelAfterTimeInterval().getStringRep());
        }
        if (request.isPhaseTook() != null) {
            curlRequest.param("phase_took", request.isPhaseTook().toString());
        }
        curlRequest.param("typed_keys", "true");
        curlRequest.param("batched_reduce_size", Integer.toString(request.getBatchedReduceSize()));
        if (request.getPreFilterShardSize() != null) {
            curlRequest.param("pre_filter_shard_size", request.getPreFilterShardSize().toString());
        }
        if (request.getMaxConcurrentShardRequests() > 0) {
            curlRequest.param("max_concurrent_shard_requests", Integer.toString(request.getMaxConcurrentShardRequests()));
        }
        if (request.allowPartialSearchResults() != null) {
            curlRequest.param("allow_partial_search_results", request.allowPartialSearchResults().toString());
        }
        if (!SearchType.DEFAULT.equals(request.searchType())) {
            curlRequest.param("search_type", request.searchType().name().toLowerCase());
        }
        if (request.requestCache() != null) {
            curlRequest.param("request_cache", request.requestCache().toString());
        }
        if (request.scroll() != null) {
            curlRequest.param("scroll", request.scroll().keepAlive().toString());
        }
        if (!hasPointInTime) {
            if (request.routing() != null) {
                curlRequest.param("routing", request.routing());
            }
            if (request.preference() != null) {
                curlRequest.param("preference", request.preference());
            }
            curlRequest.param("ccs_minimize_roundtrips", Boolean.toString(request.isCcsMinimizeRoundtrips()));
            appendIndicesOptions(curlRequest, request.indicesOptions());
        }
        return curlRequest;
    }
}
