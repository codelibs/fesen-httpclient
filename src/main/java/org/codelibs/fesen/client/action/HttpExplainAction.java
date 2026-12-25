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
import java.util.Collection;

import org.apache.lucene.search.Explanation;
import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.EngineInfo.EngineType;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.explain.ExplainAction;
import org.codelibs.fesen.opensearch.action.explain.ExplainRequest;
import org.codelibs.fesen.opensearch.action.explain.ExplainResponse;
import org.codelibs.fesen.opensearch.common.xcontent.XContentFactory;
import org.codelibs.fesen.opensearch.core.ParseField;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesReference;
import org.codelibs.fesen.opensearch.core.xcontent.ConstructingObjectParser;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.index.get.GetResult;
import org.codelibs.fesen.opensearch.search.fetch.subphase.FetchSourceContext;

/**
 * Handles the explain API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpExplainAction extends HttpAction {

    /** The explain action definition. */
    protected final ExplainAction action;

    /**
     * Creates a new HttpExplainAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the explain action definition
     */
    public HttpExplainAction(final HttpClient client, final ExplainAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the explain request asynchronously and notifies the listener with the result.
     *
     * @param request the explain request
     * @param listener the listener to notify with the explain response or a failure
     */
    public void execute(final ExplainRequest request, final ActionListener<ExplainResponse> listener) {
        String source = null;
        try (final XContentBuilder builder =
                XContentFactory.jsonBuilder().startObject().field(QUERY_FIELD.getPreferredName(), request.query()).endObject()) {
            builder.flush();
            source = BytesReference.bytes(builder).utf8ToString();
        } catch (final IOException e) {
            throw new OpenSearchException("Failed to parse a request.", e);
        }
        getCurlRequest(request).body(source).execute(response -> {
            try (final XContentParser parser = createParser(response, ACCEPT_NOT_FOUND)) {
                final ExplainResponse explainResponse = fromXContent(parser, true);
                listener.onResponse(explainResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    // ExplainResponse.fromXContent(parser, true)
    /**
     * Parses an explain response from the given XContent parser, using an engine-specific
     * parser for Elasticsearch 8 and OpenSearch 2 backends.
     *
     * @param parser the parser positioned at the response body
     * @param exists whether the document exists
     * @return the parsed explain response
     */
    protected ExplainResponse fromXContent(final XContentParser parser, final boolean exists) {
        final EngineType engineType = client.getEngineInfo().getType();
        if (engineType == EngineType.ELASTICSEARCH8 || engineType == EngineType.ELASTICSEARCH9 || engineType == EngineType.OPENSEARCH2) {
            return getResponseParser().apply(parser, exists);
        }
        return ExplainResponse.fromXContent(parser, exists);
    }

    /**
     * Creates a response parser for explain responses that do not contain the _type field.
     *
     * @return the explain response parser
     */
    protected ConstructingObjectParser<ExplainResponse, Boolean> getResponseParser() {
        // remove _type
        final ConstructingObjectParser<ExplainResponse, Boolean> parser = new ConstructingObjectParser<>("explain", true,
                (arg, exists) -> new ExplainResponse((String) arg[0], (String) arg[1], exists, (Explanation) arg[2], (GetResult) arg[3]));
        parser.declareString(ConstructingObjectParser.constructorArg(), new ParseField("_index"));
        parser.declareString(ConstructingObjectParser.constructorArg(), new ParseField("_id"));
        final ConstructingObjectParser<Explanation, Boolean> explanationParser =
                new ConstructingObjectParser<>("explanation", true, arg -> {
                    if ((float) arg[0] > 0) {
                        return Explanation.match((float) arg[0], (String) arg[1], (Collection<Explanation>) arg[2]);
                    }
                    return Explanation.noMatch((String) arg[1], (Collection<Explanation>) arg[2]);
                });
        explanationParser.declareFloat(ConstructingObjectParser.constructorArg(), new ParseField("value"));
        explanationParser.declareString(ConstructingObjectParser.constructorArg(), new ParseField("description"));
        explanationParser.declareObjectArray(ConstructingObjectParser.constructorArg(), explanationParser, new ParseField("details"));
        parser.declareObject(ConstructingObjectParser.optionalConstructorArg(), explanationParser, new ParseField("explanation"));
        parser.declareObject(ConstructingObjectParser.optionalConstructorArg(), (p, c) -> GetResult.fromXContentEmbedded(p),
                new ParseField("get"));
        return parser;
    }

    /**
     * Builds the HTTP request for the explain request.
     *
     * @param request the explain request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final ExplainRequest request) {
        // RestExplainAction
        final CurlRequest curlRequest = client.getCurlRequest(POST, "/_explain/" + UrlUtils.encode(request.id()), request.index());
        if (request.routing() != null) {
            curlRequest.param("routing", request.routing());
        }
        if (request.preference() != null) {
            curlRequest.param("preference", request.preference());
        }
        if (request.storedFields() != null) {
            curlRequest.param("stored_fields", String.join(",", request.storedFields()));
        }
        final FetchSourceContext fetchSourceContext = request.fetchSourceContext();
        if (fetchSourceContext != null) {
            if (!fetchSourceContext.fetchSource()) {
                curlRequest.param("_source", "false");
            } else {
                if (fetchSourceContext.includes().length > 0) {
                    curlRequest.param("_source_includes", String.join(",", fetchSourceContext.includes()));
                }
                if (fetchSourceContext.excludes().length > 0) {
                    curlRequest.param("_source_excludes", String.join(",", fetchSourceContext.excludes()));
                }
            }
        }
        return curlRequest;
    }

}
