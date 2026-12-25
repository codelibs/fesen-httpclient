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
import java.util.LinkedHashMap;
import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.client.util.XContentUtils;
import org.codelibs.fesen.opensearch.action.admin.indices.template.get.GetComposableIndexTemplateAction;
import org.codelibs.fesen.opensearch.cluster.metadata.ComposableIndexTemplate;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the get composable index template API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpGetComposableIndexTemplateAction extends HttpAction {

    /** The get composable index template action definition. */
    protected final GetComposableIndexTemplateAction action;

    /**
     * Creates a new HttpGetComposableIndexTemplateAction.
     *
     * @param client the HTTP client to send requests with
     * @param action the get composable index template action definition
     */
    public HttpGetComposableIndexTemplateAction(final HttpClient client, final GetComposableIndexTemplateAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the get composable index template request asynchronously and notifies the listener with the result.
     *
     * @param request the get composable index template request
     * @param listener the listener to notify with the response or a failure
     */
    public void execute(final GetComposableIndexTemplateAction.Request request,
            final ActionListener<GetComposableIndexTemplateAction.Response> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response, ACCEPT_NOT_FOUND)) {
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
    protected GetComposableIndexTemplateAction.Response fromXContent(final XContentParser parser) throws IOException {
        final Map<String, ComposableIndexTemplate> templates = new LinkedHashMap<>();
        XContentUtils.parseArray(parser, "index_templates", p -> {
            String name = null;
            ComposableIndexTemplate template = null;
            while (p.nextToken() == XContentParser.Token.FIELD_NAME) {
                final String field = p.currentName();
                p.nextToken();
                if ("name".equals(field)) {
                    name = p.text();
                } else if ("index_template".equals(field)) {
                    template = ComposableIndexTemplate.parse(p);
                } else {
                    p.skipChildren();
                }
            }
            return templates.put(name, template);
        });
        return new GetComposableIndexTemplateAction.Response(templates);
    }

    /**
     * Builds the HTTP request for the get composable index template request.
     *
     * @param request the get composable index template request
     * @return the configured curl request
     */
    protected CurlRequest getCurlRequest(final GetComposableIndexTemplateAction.Request request) {
        final CurlRequest curlRequest = client.getCurlRequest(GET,
                "/_index_template" + (Strings.isNullOrEmpty(request.name()) ? "" : "/" + UrlUtils.encode(request.name())));
        if (request.local()) {
            curlRequest.param("local", "true");
        }
        if (request.clusterManagerNodeTimeout() != null) {
            setClusterManagerTimeout(curlRequest, request.clusterManagerNodeTimeout());
        }
        return curlRequest;
    }
}
