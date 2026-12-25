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
import java.io.InputStream;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.Alias;
import org.codelibs.fesen.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.rollover.Condition;
import org.codelibs.fesen.opensearch.action.admin.indices.rollover.RolloverAction;
import org.codelibs.fesen.opensearch.action.admin.indices.rollover.RolloverRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.rollover.RolloverResponse;
import org.codelibs.fesen.opensearch.action.support.ActiveShardCount;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.common.xcontent.json.JsonXContent;
import org.codelibs.fesen.opensearch.core.ParseField;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesArray;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesReference;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent.Params;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the index rollover API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpRolloverAction extends HttpAction {

    /** The rollover action. */
    protected final RolloverAction action;

    /**
     * Creates a new instance.
     *
     * @param client the HTTP client
     * @param action the rollover action
     */
    public HttpRolloverAction(final HttpClient client, final RolloverAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the rollover request and notifies the listener with the response.
     *
     * @param request the rollover request
     * @param listener the listener to be notified with the rollover response or a failure
     */
    public void execute(final RolloverRequest request, final ActionListener<RolloverResponse> listener) {
        String source = null;
        try (final XContentBuilder builder = toXContent(request, JsonXContent.contentBuilder(), ToXContent.EMPTY_PARAMS)) {
            builder.flush();
            source = BytesReference.bytes(builder).utf8ToString();
        } catch (final IOException e) {
            throw new OpenSearchException("Failed to parse a request.", e);
        }
        getCurlRequest(request).body(source).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final RolloverResponse rolloverResponse = RolloverResponse.fromXContent(parser);
                listener.onResponse(rolloverResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Builds a curl request for the rollover request.
     *
     * @param request the rollover request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final RolloverRequest request) {
        // RestRolloverIndexAction
        final CurlRequest curlRequest = client.getCurlRequest(POST,
                "/_rollover" + (request.getNewIndexName() != null ? "/" + UrlUtils.encode(request.getNewIndexName()) : ""),
                request.getRolloverTarget());
        if (request.isDryRun()) {
            curlRequest.param("dry_run", "");
        }
        if (request.timeout() != null) {
            curlRequest.param("timeout", request.timeout().toString());
        }
        if (request.masterNodeTimeout() != null) {
            setClusterManagerTimeout(curlRequest, request.masterNodeTimeout());
        }
        if (!ActiveShardCount.DEFAULT.equals(request.getCreateIndexRequest().waitForActiveShards())) {
            curlRequest.param("wait_for_active_shards", getActiveShardsCountString(request.getCreateIndexRequest().waitForActiveShards()));
        }
        return curlRequest;
    }

    private static final ParseField CONDITIONS = new ParseField("conditions");

    /**
     * Serializes the rollover request, including its create index request and conditions, to XContent.
     *
     * @param request the rollover request
     * @param builder the content builder to write to
     * @param params the serialization parameters
     * @return the content builder
     * @throws IOException if serialization fails
     */
    protected XContentBuilder toXContent(final RolloverRequest request, final XContentBuilder builder, final Params params)
            throws IOException {
        builder.startObject();

        final CreateIndexRequest createIndexRequest = request.getCreateIndexRequest();
        innerToXContent(createIndexRequest, builder, params);

        builder.startObject(CONDITIONS.getPreferredName());
        for (final Condition<?> condition : request.getConditions().values()) {
            condition.toXContent(builder, params);
        }
        builder.endObject();

        builder.endObject();
        return builder;
    }

    /**
     * Serializes the settings, mappings, and aliases of the create index request to XContent. The empty ones are left out,
     * because the servers reject them when a data stream is rolled over.
     *
     * @param createIndexRequest the create index request
     * @param builder the content builder to write to
     * @param params the serialization parameters
     * @return the content builder
     * @throws IOException if serialization fails
     */
    protected XContentBuilder innerToXContent(final CreateIndexRequest createIndexRequest, final XContentBuilder builder,
            final Params params) throws IOException {
        if (!createIndexRequest.settings().isEmpty()) {
            builder.startObject(CreateIndexRequest.SETTINGS.getPreferredName());
            createIndexRequest.settings().toXContent(builder, params);
            builder.endObject();
        }

        if (!"{}".equals(createIndexRequest.mappings())) {
            try (InputStream stream = new BytesArray(createIndexRequest.mappings()).streamInput()) {
                builder.rawField(CreateIndexRequest.MAPPINGS.getPreferredName(), stream, XContentType.JSON);
            }
        }

        if (!createIndexRequest.aliases().isEmpty()) {
            builder.startObject(CreateIndexRequest.ALIASES.getPreferredName());
            for (final Alias alias : createIndexRequest.aliases()) {
                alias.toXContent(builder, params);
            }
            builder.endObject();
        }
        return builder;
    }
}
