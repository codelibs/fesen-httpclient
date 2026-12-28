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
import java.util.Locale;
import java.util.function.Function;
import java.util.function.IntPredicate;

import org.codelibs.curl.Curl;
import org.codelibs.curl.CurlRequest;
import org.codelibs.curl.CurlResponse;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.OpenSearchStatusException;
import org.codelibs.fesen.opensearch.action.support.ActiveShardCount;
import org.codelibs.fesen.opensearch.action.support.IndicesOptions;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.LoggingDeprecationHandler;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.ParseField;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.rest.RestStatus;
import org.codelibs.fesen.opensearch.core.xcontent.MediaType;
import org.codelibs.fesen.opensearch.core.xcontent.XContent;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

import static org.codelibs.fesen.opensearch.core.xcontent.XContentParserUtils.ensureExpectedToken;

/**
 * Base class for HTTP-based action implementations that invoke OpenSearch/Elasticsearch
 * REST APIs. Provides shared parse fields, HTTP method factories, and helper methods for
 * parsing responses and converting errors to exceptions.
 */
public class HttpAction {

    /** Name of the "status" property carrying the HTTP status code of an error body. */
    protected static final String STATUS_FIELD_NAME = "status";

    /** Parse field for the "shard" response property. */
    protected static final ParseField SHARD_FIELD = new ParseField("shard");

    /** Parse field for the "index" response property. */
    protected static final ParseField INDEX_FIELD = new ParseField("index");

    /** Parse field for the "query" response property. */
    protected static final ParseField QUERY_FIELD = new ParseField("query");

    /** Parse field for the "reason" response property. */
    protected static final ParseField REASON_FIELD = new ParseField("reason");

    /** Parse field for the "aliases" response property. */
    protected static final ParseField ALIASES_FIELD = new ParseField("aliases");

    /** Parse field for the "mappings" response property. */
    protected static final ParseField MAPPINGS_FIELD = new ParseField("mappings");

    /** Parse field for the "type" response property. */
    protected static final ParseField TYPE_FIELD = new ParseField("type");

    /** Parse field for the "details" response property. */
    protected static final ParseField DETAILS_FIELD = new ParseField("details");

    /** Parse field for the "_shards" response property. */
    protected static final ParseField _SHARDS_FIELD = new ParseField("_shards");

    /** Parse field for the "tasks" response property. */
    protected static final ParseField TASKS_FIELD = new ParseField("tasks");

    /** Parse field for the "insert_order" response property. */
    protected static final ParseField INSERT_ORDER_FIELD = new ParseField("insert_order");

    /** Parse field for the "priority" response property. */
    protected static final ParseField PRIORITY_FIELD = new ParseField("priority");

    /** Parse field for the "source" response property. */
    protected static final ParseField SOURCE_FIELD = new ParseField("source");

    /** Parse field for the "time_in_queue_millis" response property. */
    protected static final ParseField TIME_IN_QUEUE_MILLIS_FIELD = new ParseField("time_in_queue_millis");

    /** Parse field for the "time_in_execution_millis" response property. */
    protected static final ParseField TIME_IN_EXECUTION_MILLIS_FIELD = new ParseField("time_in_execution_millis");

    /** Parse field for the "executing" response property. */
    protected static final ParseField EXECUTING_FIELD = new ParseField("executing");

    /** Parse field for the "total" response property. */
    protected static final ParseField TOTAL_FIELD = new ParseField("total");

    /** Parse field for the "successful" response property. */
    protected static final ParseField SUCCESSFUL_FIELD = new ParseField("successful");

    /** Parse field for the "failed" response property. */
    protected static final ParseField FAILED_FIELD = new ParseField("failed");

    /** Parse field for the "failures" response property. */
    protected static final ParseField FAILURES_FIELD = new ParseField("failures");

    /** Parse field for the "state" response property. */
    protected static final ParseField STATE_FIELD = new ParseField("state");

    /** Parse field for the "primary" response property. */
    protected static final ParseField PRIMARY_FIELD = new ParseField("primary");

    /** Parse field for the "node" response property. */
    protected static final ParseField NODE_FIELD = new ParseField("node");

    /** Parse field for the "relocating_node" response property. */
    protected static final ParseField RELOCATING_NODE_FIELD = new ParseField("relocating_node");

    /** Parse field for the "expected_shard_size_in_bytes" response property. */
    protected static final ParseField EXPECTED_SHARD_SIZE_IN_BYTES_FIELD = new ParseField("expected_shard_size_in_bytes");

    /** Parse field for the "routing" response property. */
    protected static final ParseField ROUTING_FIELD = new ParseField("routing");

    /** Parse field for the "full_name" response property. */
    protected static final ParseField FULL_NAME_FIELD = new ParseField("full_name");

    /** Parse field for the "mapping" response property. */
    protected static final ParseField MAPPING_FIELD = new ParseField("mapping");

    /** Parse field for the "unassigned_info" response property. */
    protected static final ParseField UNASSIGNED_INFO_FIELD = new ParseField("unassigned_info");

    /** Parse field for the "allocation_id" response property. */
    protected static final ParseField ALLOCATION_ID_FIELD = new ParseField("allocation_id");

    /** Parse field for the "recovery_source" response property. */
    protected static final ParseField RECOVERY_SOURCE_FIELD = new ParseField("recovery_source");

    /** Parse field for the "at" response property. */
    protected static final ParseField AT_FIELD = new ParseField("at");

    /** Parse field for the "failed_attempts" response property. */
    protected static final ParseField FAILED_ATTEMPTS_FIELD = new ParseField("failed_attempts");

    /** Parse field for the "allocation_status" response property. */
    protected static final ParseField ALLOCATION_STATUS_FIELD = new ParseField("allocation_status");

    /** Parse field for the "delayed" response property. */
    protected static final ParseField DELAYED_FIELD = new ParseField("delayed");

    /** Factory that creates a GET request for a URL. */
    protected static final Function<String, CurlRequest> GET = Curl::get;

    /** Factory that creates a POST request for a URL. */
    protected static final Function<String, CurlRequest> POST = Curl::post;

    /** Factory that creates a PUT request for a URL. */
    protected static final Function<String, CurlRequest> PUT = Curl::put;

    /** Factory that creates a DELETE request for a URL. */
    protected static final Function<String, CurlRequest> DELETE = Curl::delete;

    /** Factory that creates a HEAD request for a URL. */
    protected static final Function<String, CurlRequest> HEAD = Curl::head;

    /** Accepts HTTP 404, for APIs that answer it with a regular body when the target does not exist. */
    protected static final IntPredicate ACCEPT_NOT_FOUND = status -> status == 404;

    /** Accepts HTTP 408, for APIs that answer it with a regular body when a wait timed out. */
    protected static final IntPredicate ACCEPT_REQUEST_TIMEOUT = status -> status == 408;

    /** Accepts every HTTP status, for APIs whose status reflects the shard or document failures listed in a regular body. */
    protected static final IntPredicate ACCEPT_ANY = status -> true;

    /** Name of the top-level property that marks a body as an error. */
    protected static final String ERROR_FIELD_NAME = "error";

    /** The HTTP client used to send requests. */
    protected final HttpClient client;

    /**
     * Creates a new action bound to the given HTTP client.
     *
     * @param client the HTTP client used to send requests
     */
    public HttpAction(final HttpClient client) {
        this.client = client;
    }

    /**
     * Creates an XContent parser for the body of a successful HTTP response. A response with an
     * HTTP status of 400 or higher is rejected, so that an error body is never read as a result.
     *
     * @param response the HTTP response to parse
     * @return a parser over the response body
     * @throws IOException if the response is an error or the parser cannot be created
     */
    protected XContentParser createParser(final CurlResponse response) throws IOException {
        return createParser(response, status -> false);
    }

    /**
     * Creates an XContent parser for the body of the given HTTP response. A response with an HTTP
     * status of 400 or higher is rejected unless the status is accepted and the body is not an error.
     *
     * @param response the HTTP response to parse
     * @param acceptedErrorStatus tells which statuses of 400 or higher may carry a regular body
     * @return a parser over the response body
     * @throws IOException if the response is an error or the parser cannot be created
     */
    protected XContentParser createParser(final CurlResponse response, final IntPredicate acceptedErrorStatus) throws IOException {
        return createParser(response, acceptedErrorStatus, null);
    }

    /**
     * Creates an XContent parser for the body of the given HTTP response. A response with an HTTP
     * status of 400 or higher is rejected unless the status is accepted, the body is not an error and
     * the body has the given property.
     *
     * @param response the HTTP response to parse
     * @param acceptedErrorStatus tells which statuses of 400 or higher may carry a regular body
     * @param requiredField the top-level property that every regular body has, or null not to check it
     * @return a parser over the response body
     * @throws IOException if the response is an error or the parser cannot be created
     */
    protected XContentParser createParser(final CurlResponse response, final IntPredicate acceptedErrorStatus, final String requiredField)
            throws IOException {
        ensureNotError(response, acceptedErrorStatus, requiredField);
        return createContentParser(response);
    }

    /**
     * Rejects an HTTP response with a status of 400 or higher, unless the status is accepted and the
     * body is not an error.
     *
     * @param response the HTTP response to check
     * @param acceptedErrorStatus tells which statuses of 400 or higher may carry a regular body
     * @param requiredField the top-level property that every regular body has, or null not to check it
     * @throws IOException if the response is an error
     */
    protected void ensureNotError(final CurlResponse response, final IntPredicate acceptedErrorStatus, final String requiredField)
            throws IOException {
        final int status = response.getHttpStatusCode();
        if (status >= 400 && (!acceptedErrorStatus.test(status) || isErrorBody(response, requiredField))) {
            throw new IOException("Unexpected HTTP status: " + status);
        }
    }

    /**
     * Returns whether the body of the given HTTP response is an error rather than a regular result.
     *
     * @param response the HTTP response to check
     * @param requiredField the top-level property that every regular body has, or null not to check it
     * @return true if the body is not an object, has an error property or does not have the required property
     */
    protected boolean isErrorBody(final CurlResponse response, final String requiredField) {
        try (final XContentParser parser = createContentParser(response)) {
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                return true;
            }
            boolean found = requiredField == null;
            while (parser.nextToken() == XContentParser.Token.FIELD_NAME) {
                final String name = parser.currentName();
                if (isErrorProperty(name, parser.nextToken())) {
                    return true;
                }
                found |= name.equals(requiredField);
                parser.skipChildren();
            }
            return !found;
        } catch (final Exception e) {
            return true;
        }
    }

    /**
     * Returns whether a top-level property marks the body as an error.
     *
     * @param name the name of the property
     * @param token the first token of the value
     * @return true if the body is an error
     */
    protected boolean isErrorProperty(final String name, final XContentParser.Token token) {
        return ERROR_FIELD_NAME.equals(name);
    }

    private XContentParser createContentParser(final CurlResponse response) throws IOException {
        final String contentType = response.getHeaderValue("Content-Type");
        final MediaType mediaType = fromMediaTypeOrFormat(contentType);
        final XContent xContent = mediaType.xContent();
        return xContent.createParser(client.getNamedXContentRegistry(), LoggingDeprecationHandler.INSTANCE, response.getContentAsStream());
    }

    /**
     * Parses an OpenSearch error body (an {@code {"error": {...}, "status": 404}} object) into the
     * exception it describes.
     *
     * <p>This is the client-side copy of {@code org.opensearch.rest.BytesRestResponse#errorFromXContent}:
     * decoding an error response is the only part of the REST layer a pure HTTP client needs.</p>
     *
     * @param parser a parser positioned before the error object
     * @return the exception described by the body
     * @throws IOException if parsing fails
     */
    protected static OpenSearchStatusException errorFromXContent(final XContentParser parser) throws IOException {
        XContentParser.Token token = parser.nextToken();
        ensureExpectedToken(XContentParser.Token.START_OBJECT, token, parser);

        OpenSearchException exception = null;
        RestStatus status = null;

        String currentFieldName = null;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            }
            if (STATUS_FIELD_NAME.equals(currentFieldName)) {
                if (token != XContentParser.Token.FIELD_NAME) {
                    ensureExpectedToken(XContentParser.Token.VALUE_NUMBER, token, parser);
                    status = RestStatus.fromCode(parser.intValue());
                }
            } else {
                exception = OpenSearchException.failureFromXContent(parser);
            }
        }

        if (exception == null) {
            throw new IllegalStateException("Failed to parse opensearch status exception: no exception was found");
        }

        final OpenSearchStatusException result = new OpenSearchStatusException(exception.getMessage(), status, exception.getCause());
        for (final String header : exception.getHeaderKeys()) {
            result.addHeader(header, exception.getHeader(header));
        }
        for (final String metadata : exception.getMetadataKeys()) {
            result.addMetadata(metadata, exception.getMetadata(metadata));
        }
        return result;
    }

    /**
     * Converts an error HTTP response into an {@link OpenSearchStatusException}, parsing the
     * error body if possible and falling back to the raw content and HTTP status code.
     *
     * @param response the HTTP response containing the error
     * @param t the original throwable to attach as a suppressed exception
     * @return the exception describing the error response
     */
    protected OpenSearchStatusException toOpenSearchException(final CurlResponse response, final Throwable t) {
        OpenSearchStatusException fesenException;
        try (final XContentParser parser = createContentParser(response)) {
            fesenException = errorFromXContent(parser);
            if (fesenException.status() == null) {
                fesenException = withStatus(fesenException, getRestStatus(response));
            }
            fesenException.addSuppressed(t);
            fesenException.addSuppressed(new CurlResponseException(response.getContentAsString()));
        } catch (final Exception ex) {
            final String content = response.getContentAsString();
            final String message = content == null || content.isBlank() ? "HTTP status: " + response.getHttpStatusCode() : content;
            fesenException = new OpenSearchStatusException(message, getRestStatus(response), t);
            fesenException.addSuppressed(t);
            fesenException.addSuppressed(ex);
        }
        return fesenException;
    }

    private static OpenSearchStatusException withStatus(final OpenSearchStatusException e, final RestStatus status) {
        final OpenSearchStatusException result = new OpenSearchStatusException(e.getMessage(), status, e.getCause());
        e.getHeaderKeys().forEach(key -> result.addHeader(key, e.getHeader(key)));
        e.getMetadataKeys().forEach(key -> result.addMetadata(key, e.getMetadata(key)));
        return result;
    }

    private static RestStatus getRestStatus(final CurlResponse response) {
        final RestStatus status = RestStatus.fromCode(response.getHttpStatusCode());
        return status != null ? status : RestStatus.INTERNAL_SERVER_ERROR;
    }

    /**
     * Notifies the listener of a failure, unwrapping the cause if it is an
     * {@link OpenSearchException}.
     *
     * @param <T> the response type of the listener
     * @param listener the listener to notify
     * @param e the exception that occurred
     */
    protected <T> void unwrapOpenSearchException(final ActionListener<T> listener, final Exception e) {
        if (e.getCause() instanceof OpenSearchException) {
            listener.onFailure((OpenSearchException) e.getCause());
        } else {
            listener.onFailure(e);
        }
    }

    /**
     * Extracts the numeric value from an {@link ActiveShardCount} via its serialized form.
     *
     * @param activeShardCount the active shard count to convert
     * @return the numeric active shard count value
     */
    protected int getActiveShardsCountValue(final ActiveShardCount activeShardCount) {
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            activeShardCount.writeTo(out);
            return out.toStreamInput().readInt();
        } catch (final IOException e) {
            throw new OpenSearchException("Failed to parse a request.", e);
        }
    }

    /**
     * Sets the timeout for waiting on the cluster manager. OpenSearch 2.0 renamed the {@code master_timeout} parameter to
     * {@code cluster_manager_timeout} and logs a deprecation for the old name on every version since, so OpenSearch 2.0 and
     * later get the new name. Elasticsearch and OpenSearch 1.x know only {@code master_timeout}, which is also sent when
     * the engine refuses to identify itself: the request still goes out, so that the caller gets its own failure, such as
     * an HTTP 401, and a user who may not read the root endpoint can still send it. A connection or TLS failure is thrown
     * as it is.
     *
     * @param curlRequest the request to set the parameter on
     * @param timeout the timeout of the request
     */
    protected void setClusterManagerTimeout(final CurlRequest curlRequest, final TimeValue timeout) {
        curlRequest.param(usesClusterManagerTimeout() ? "cluster_manager_timeout" : "master_timeout", timeout.toString());
    }

    private boolean usesClusterManagerTimeout() {
        try {
            return client.getEngineInfo().isOpenSearchAtLeast(2, 0);
        } catch (final OpenSearchStatusException e) {
            return false;
        }
    }

    /**
     * Fails the listener with an {@link UnsupportedOperationException} when the backend is OpenSearch 3.10 or later,
     * which removed the Views APIs.
     *
     * @param listener the listener to fail
     * @return true if the listener was failed and the caller must not send the request
     */
    protected boolean rejectRemovedViews(final ActionListener<?> listener) {
        if (client.getEngineInfo().isOpenSearchAtLeast(3, 10)) {
            listener.onFailure(new UnsupportedOperationException("The Views API was removed in OpenSearch 3.10.0"));
            return true;
        }
        return false;
    }

    /**
     * Serializes an {@link ActiveShardCount} to its {@code wait_for_active_shards} query-parameter form:
     * {@code "all"} for {@link ActiveShardCount#ALL}, otherwise the numeric value (e.g. {@code "0"} for NONE, {@code "2"} for a count).
     *
     * @param activeShardCount the active shard count to serialize
     * @return the query-parameter string representation
     */
    protected String getActiveShardsCountString(final ActiveShardCount activeShardCount) {
        if (ActiveShardCount.ALL.equals(activeShardCount)) {
            return "all";
        }
        return Integer.toString(getActiveShardsCountValue(activeShardCount));
    }

    /**
     * Appends the standard indices options query parameters ({@code ignore_unavailable},
     * {@code allow_no_indices}, and {@code expand_wildcards}) to the given curl request.
     *
     * @param curlRequest the curl request to append the parameters to
     * @param indicesOptions the indices options to serialize
     */
    protected void appendIndicesOptions(final CurlRequest curlRequest, final IndicesOptions indicesOptions) {
        curlRequest.param("ignore_unavailable", Boolean.toString(indicesOptions.ignoreUnavailable()));
        curlRequest.param("allow_no_indices", Boolean.toString(indicesOptions.allowNoIndices()));
        curlRequest.param("expand_wildcards", expandWildcards(indicesOptions));
    }

    /**
     * Appends the indices options to the request if the caller changed them. The defaults of a request
     * class and of its REST API differ for some APIs, so they are left to the server.
     *
     * @param curlRequest the request to append the parameters to
     * @param indicesOptions the indices options of the request
     * @param defaultOptions the indices options of a new request of the same class
     */
    protected void appendIndicesOptions(final CurlRequest curlRequest, final IndicesOptions indicesOptions,
            final IndicesOptions defaultOptions) {
        if (indicesOptions != null && !indicesOptions.equals(defaultOptions)) {
            appendIndicesOptions(curlRequest, indicesOptions);
        }
    }

    /**
     * Serializes the wildcard expansion flags of the given indices options into the
     * comma-separated {@code expand_wildcards} query parameter value.
     *
     * @param indicesOptions the indices options to serialize
     * @return the {@code expand_wildcards} value ({@code none} when no wildcard state is enabled)
     */
    protected static String expandWildcards(final IndicesOptions indicesOptions) {
        final StringBuilder buf = new StringBuilder();
        if (indicesOptions.expandWildcardsOpen()) {
            buf.append("open");
        }
        if (indicesOptions.expandWildcardsClosed()) {
            if (buf.length() > 0) {
                buf.append(',');
            }
            buf.append("closed");
        }
        if (indicesOptions.expandWildcardsHidden()) {
            if (buf.length() > 0) {
                buf.append(',');
            }
            buf.append("hidden");
        }
        if (buf.length() == 0) {
            buf.append("none");
        }
        return buf.toString();
    }

    /**
     * Exception that carries the raw content of an HTTP response, attached as a suppressed
     * exception for diagnostic purposes.
     */
    protected static class CurlResponseException extends Exception {
        private static final long serialVersionUID = 1L;

        CurlResponseException(final String msg) {
            super(msg, null, false, false);
        }
    }

    /**
     * Resolves a media type string (such as a Content-Type header value) to a known
     * {@link XContentType}, defaulting to JSON if no match is found.
     *
     * @param mediaType the media type string, may be {@code null}
     * @return the matching media type, or JSON if none matches
     */
    protected static MediaType fromMediaTypeOrFormat(final String mediaType) {
        if (mediaType != null) {
            for (final XContentType type : XContentType.values()) {
                if (isSameMediaTypeOrFormatAs(mediaType, type)) {
                    return type;
                }
            }
        }
        return XContentType.JSON;
    }

    private static boolean isSameMediaTypeOrFormatAs(final String stringType, final XContentType type) {
        return type.mediaTypeWithoutParameters().equalsIgnoreCase(stringType)
                || stringType.toLowerCase(Locale.ROOT).startsWith(type.mediaTypeWithoutParameters().toLowerCase(Locale.ROOT) + ";")
                || type.subtype().equalsIgnoreCase(stringType);
    }

}
