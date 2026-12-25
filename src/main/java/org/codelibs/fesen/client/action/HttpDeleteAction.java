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

import static org.codelibs.fesen.opensearch.core.xcontent.XContentParserUtils.ensureExpectedToken;

import java.io.IOException;
import java.util.Locale;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.delete.DeleteAction;
import org.codelibs.fesen.opensearch.action.delete.DeleteRequest;
import org.codelibs.fesen.opensearch.action.delete.DeleteResponse;
import org.codelibs.fesen.opensearch.action.delete.DeleteResponse.Builder;
import org.codelibs.fesen.opensearch.action.support.ActiveShardCount;
import org.codelibs.fesen.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.index.VersionType;

/**
 * Handles the delete document API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpDeleteAction extends HttpAction {

    /** The delete action definition. */
    protected final DeleteAction action;

    /**
     * Creates a new HttpDeleteAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the delete action definition
     */
    public HttpDeleteAction(final HttpClient client, final DeleteAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the delete request asynchronously and notifies the listener with the result.
     *
     * @param request the delete request
     * @param listener the listener to notify with the delete response or a failure
     */
    public void execute(final DeleteRequest request, final ActionListener<DeleteResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response, ACCEPT_NOT_FOUND)) {
                final DeleteResponse deleteResponse = fromXContent(parser);
                listener.onResponse(deleteResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    // DeleteResponse.fromXContent(parser)
    /**
     * Parses a delete response from the given XContent parser.
     *
     * @param parser the parser positioned at the response body
     * @return the parsed delete response
     * @throws IOException if parsing the response fails
     */
    protected DeleteResponse fromXContent(final XContentParser parser) throws IOException {
        ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.nextToken(), parser);

        final Builder context = new Builder();
        while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
            DeleteResponse.parseXContentFields(parser, context);
        }
        return context.build();
    }

    /**
     * Builds the HTTP request for the delete request.
     *
     * @param request the delete request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final DeleteRequest request) {
        // RestDeleteAction
        final CurlRequest curlRequest = client.getCurlRequest(DELETE, "/_doc/" + UrlUtils.encode(request.id()), request.index());
        if (request.timeout() != null) {
            curlRequest.param("timeout", request.timeout().toString());
        }
        if (!RefreshPolicy.NONE.equals(request.getRefreshPolicy())) {
            curlRequest.param("refresh", request.getRefreshPolicy().getValue());
        }
        if (!VersionType.INTERNAL.equals(request.versionType())) {
            curlRequest.param("version_type", request.versionType().name().toLowerCase(Locale.ROOT));
        }
        curlRequest.param("if_seq_no", Long.toString(request.ifSeqNo()));
        curlRequest.param("if_primary_term", Long.toString(request.ifPrimaryTerm()));
        if (!ActiveShardCount.DEFAULT.equals(request.waitForActiveShards())) {
            curlRequest.param("wait_for_active_shards", getActiveShardsCountString(request.waitForActiveShards()));
        }
        return curlRequest.param("routing", request.routing()).param("version", String.valueOf(request.version()));
    }
}
