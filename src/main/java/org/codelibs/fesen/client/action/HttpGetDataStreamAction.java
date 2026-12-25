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
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.client.util.XContentUtils;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.GetDataStreamAction;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the get data stream API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpGetDataStreamAction extends HttpAction {

    /** The get data stream action definition. */
    protected final GetDataStreamAction action;

    /**
     * Creates a new HttpGetDataStreamAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the get data stream action definition
     */
    public HttpGetDataStreamAction(final HttpClient client, final GetDataStreamAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the get data stream request asynchronously and notifies the listener with the result.
     *
     * @param request the get data stream request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final GetDataStreamAction.Request request, final ActionListener<GetDataStreamAction.Response> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                listener.onResponse(fromXContent(parser));
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses the response of the API.
     *
     * @param parser the parser of the response
     * @return the response
     * @throws IOException if the response cannot be parsed
     */
    protected GetDataStreamAction.Response fromXContent(final XContentParser parser) throws IOException {
        return new GetDataStreamAction.Response(
                XContentUtils.parseArray(parser, "data_streams", GetDataStreamAction.Response.DataStreamInfo::fromXContent));
    }

    /**
     * Builds the HTTP request for the get data stream request.
     *
     * @param request the get data stream request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final GetDataStreamAction.Request request) {
        final CurlRequest curlRequest = client.getCurlRequest(GET, "/_data_stream"
                + (request.indices() == null || request.indices().length == 0 ? "" : "/" + UrlUtils.joinAndEncode(",", request.indices())));
        return curlRequest;
    }
}
