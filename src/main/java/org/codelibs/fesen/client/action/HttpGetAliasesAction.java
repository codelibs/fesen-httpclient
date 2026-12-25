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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.EngineInfo.EngineType;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.get.GetAliasesAction;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.get.GetAliasesResponse;
import org.codelibs.fesen.opensearch.cluster.metadata.AliasMetadata;
import org.codelibs.fesen.opensearch.common.xcontent.LoggingDeprecationHandler;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParserUtils;

/**
 * Handles the Get Aliases API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpGetAliasesAction extends HttpAction {

    /** The get aliases action definition. */
    protected final GetAliasesAction action;

    /**
     * Creates a new HTTP get aliases action.
     *
     * @param client the HTTP client used to send requests
     * @param action the get aliases action definition
     */
    public HttpGetAliasesAction(final HttpClient client, final GetAliasesAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the get aliases request asynchronously.
     *
     * @param request the get aliases request
     * @param listener the listener notified with the get aliases response or a failure
     */
    public void execute(final GetAliasesRequest request, final ActionListener<GetAliasesResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response, ACCEPT_NOT_FOUND)) {
                final GetAliasesResponse getAliasesResponse = getGetAliasesResponse(parser);
                listener.onResponse(getAliasesResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds the curl request for the get aliases API.
     *
     * @param request the get aliases request
     * @return the curl request to send
     */
    protected CurlRequest getCurlRequest(final GetAliasesRequest request) {
        // RestGetAliasesAction
        final CurlRequest curlRequest =
                client.getCurlRequest(GET, "/_alias/" + UrlUtils.joinAndEncode(",", request.aliases()), request.indices());
        if (client.getEngineInfo().getType() != EngineType.ELASTICSEARCH9) {
            curlRequest.param("local", Boolean.toString(request.local()));
        }
        appendIndicesOptions(curlRequest, request.indicesOptions(), new GetAliasesRequest().indicesOptions());
        return curlRequest;
    }

    /**
     * A missing alias is reported as an error string and a status next to the indices that were found.
     * An error object, such as the one for a missing index, is a failure.
     */
    @Override
    protected boolean isErrorProperty(final String name, final XContentParser.Token token) {
        if (ERROR_FIELD_NAME.equals(name)) {
            return token == XContentParser.Token.START_OBJECT;
        }
        return token != XContentParser.Token.START_OBJECT && !STATUS_FIELD_NAME.equals(name);
    }

    /**
     * Parses the HTTP response body into a {@link GetAliasesResponse}.
     *
     * @param parser the content parser for the response body
     * @return the parsed get aliases response
     * @throws IOException if parsing fails
     */
    protected GetAliasesResponse getGetAliasesResponse(final XContentParser parser) throws IOException {
        final Map<String, List<AliasMetadata>> aliases = new HashMap<>();

        XContentParserUtils.ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.nextToken(), parser);
        XContentParser.Token token;
        String index = null;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                index = parser.currentName();
            } else if (token == XContentParser.Token.START_OBJECT) {
                while (parser.nextToken() == XContentParser.Token.FIELD_NAME) {
                    final String currentFieldName = parser.currentName();
                    if (ALIASES_FIELD.match(currentFieldName, LoggingDeprecationHandler.INSTANCE)) {
                        aliases.put(index, getAliases(parser));
                    } else {
                        parser.skipChildren();
                    }
                }
            }
        }

        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            out.writeVInt(aliases.size());
            for (final Map.Entry<String, List<AliasMetadata>> entry : aliases.entrySet()) {
                out.writeString(entry.getKey());
                out.writeVInt(entry.getValue().size());
                for (final AliasMetadata aliasMetaData : entry.getValue()) {
                    aliasMetaData.writeTo(out);
                }
            }
            return action.getResponseReader().read(out.toStreamInput());
        }
    }

    /**
     * Parses a list of alias metadata entries from the parser.
     *
     * @param parser the content parser positioned at an aliases object
     * @return the list of parsed alias metadata
     * @throws IOException if parsing fails
     */
    public static List<AliasMetadata> getAliases(final XContentParser parser) throws IOException {
        final List<AliasMetadata> aliases = new ArrayList<>();
        XContentParser.Token token = parser.nextToken();
        if (token == null) {
            return aliases;
        }
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                aliases.add(AliasMetadata.Builder.fromXContent(parser));
            }
        }
        return aliases;
    }
}
