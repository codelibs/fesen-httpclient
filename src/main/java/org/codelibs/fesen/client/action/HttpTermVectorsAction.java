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
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import org.apache.lucene.search.BoostAttribute;
import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsItemResponse;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsResponse;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsAction;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsFields;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsRequest;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsResponse;
import org.codelibs.fesen.opensearch.common.io.stream.BytesStreamOutput;
import org.codelibs.fesen.opensearch.common.xcontent.json.JsonXContent;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesReference;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.xcontent.DeprecationHandler;
import org.codelibs.fesen.opensearch.core.xcontent.NamedXContentRegistry;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Handles the term vectors API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpTermVectorsAction extends HttpAction {

    /** The term vectors action definition. */
    protected final TermVectorsAction action;

    /**
     * Creates a new HTTP term vectors action.
     *
     * @param client the HTTP client used to send requests
     * @param action the term vectors action definition
     */
    public HttpTermVectorsAction(final HttpClient client, final TermVectorsAction action) {
        super(client);
        this.action = action;
    }

    /**
     * Executes the term vectors request and notifies the listener with the response.
     *
     * @param request the term vectors request
     * @param listener the listener notified with the response or a failure
     */
    public void execute(final TermVectorsRequest request, final ActionListener<TermVectorsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final TermVectorsResponse termVectorsResponse = fromXContent(parser);
                listener.onResponse(termVectorsResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses a term vectors response. See {@link #parseItem(XContentParser)} for the values that the body does not have.
     *
     * @param parser the parser positioned at the response content
     * @return the parsed term vectors response
     * @throws IOException if parsing fails
     */
    protected TermVectorsResponse fromXContent(final XContentParser parser) throws IOException {
        final XContentParser.Token token = parser.nextToken();
        if (token != XContentParser.Token.START_OBJECT) {
            throw new IOException("Expected START_OBJECT but got " + token);
        }
        final MultiTermVectorsItemResponse item = parseItem(parser);
        if (item.isFailed()) {
            throw new IOException("Unexpected error in the response", item.getFailure().getCause());
        }
        return item.getResponse();
    }

    /**
     * Parses the term vectors of a document, which are the body of the term vectors API and an item of the multi term
     * vectors API.
     *
     * <p>The body of an artificial document (one sent in the request) has no id, so the id of the response is empty.
     * Statistics that the body does not have are -1, as if they were not requested: OpenSearch 3 answers 0 for a term that
     * is not in the index, but the other engines leave its statistics out. Payloads are reported as absent for a field if
     * none of its tokens has one.
     *
     * <p>The cause of a failure is read from a stream as well, which puts {@code exception: } in front of its message.
     *
     * @param parser the parser positioned at the START_OBJECT of the document
     * @return the term vectors of the document, or the failure if the body has an error
     * @throws IOException if parsing fails
     */
    protected static MultiTermVectorsItemResponse parseItem(final XContentParser parser) throws IOException {
        String index = "";
        String id = null;
        long version = 0;
        boolean found = false;
        long took = 0;
        Map<String, Object> termVectors = null;
        OpenSearchException error = null;

        while (parser.nextToken() == XContentParser.Token.FIELD_NAME) {
            final String fieldName = parser.currentName();
            if (ERROR_FIELD_NAME.equals(fieldName)) {
                error = OpenSearchException.failureFromXContent(parser);
                continue;
            }
            parser.nextToken();
            switch (fieldName) {
            case "_index" -> index = parser.text();
            case "_id" -> id = parser.text();
            case "_version" -> version = parser.longValue();
            case "found" -> found = parser.booleanValue();
            case "took" -> took = parser.longValue();
            case "term_vectors" -> termVectors = parser.mapOrdered();
            default -> parser.skipChildren();
            }
        }

        // the constructors that set these values read them from a stream
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            out.writeString(index);
            out.writeString(id != null ? id : "");
            if (error != null) {
                out.writeException(error);
                return new MultiTermVectorsItemResponse(null, new MultiTermVectorsResponse.Failure(out.toStreamInput()));
            }
            out.writeVLong(version);
            out.writeBoolean(found);
            out.writeBoolean(id == null); // artificial
            out.writeVLong(took);
            out.writeBoolean(termVectors != null);
            if (termVectors != null) {
                writeTermVectors(termVectors, out);
            }
            return new MultiTermVectorsItemResponse(TermVectorsAction.INSTANCE.getResponseReader().read(out.toStreamInput()), null);
        }
    }

    /**
     * Writes the {@code term_vectors} object as the header and the term vectors that {@link TermVectorsFields} reads.
     * The terms keep the order of the body, which is the order of the index.
     *
     * @param termVectors the {@code term_vectors} object, with the fields as keys
     * @param out the output to write to
     * @throws IOException if writing fails
     */
    @SuppressWarnings("unchecked")
    private static void writeTermVectors(final Map<String, Object> termVectors, final StreamOutput out) throws IOException {
        final Map<String, Map<String, Object>> fields = (Map<String, Map<String, Object>>) (Map<?, ?>) termVectors;
        final boolean hasScores =
                fields.values().stream().flatMap(field -> getTerms(field).values().stream()).anyMatch(term -> term.containsKey("score"));

        try (final BytesStreamOutput header = new BytesStreamOutput(); final BytesStreamOutput vectors = new BytesStreamOutput()) {
            header.writeString("TV");
            header.writeInt(-1); // format version
            header.writeBoolean(true); // term statistics, -1 if missing
            header.writeBoolean(true); // field statistics, -1 if missing
            header.writeBoolean(hasScores);
            header.writeVInt(fields.size());
            for (final Map.Entry<String, Map<String, Object>> field : fields.entrySet()) {
                header.writeString(field.getKey());
                header.writeVLong(vectors.position());
                writeField(field.getValue(), hasScores, vectors);
            }
            out.writeBytesReference(header.bytes());
            out.writeBytesReference(vectors.bytes());
        }
    }

    /**
     * Writes the statistics and the terms of a field in the format that {@link TermVectorsFields} reads.
     *
     * @param field the field
     * @param hasScores true to write the score of each term
     * @param out the output to write to
     * @throws IOException if writing fails
     */
    @SuppressWarnings("unchecked")
    private static void writeField(final Map<String, Object> field, final boolean hasScores, final StreamOutput out) throws IOException {
        final Map<String, Object> statistics = (Map<String, Object>) field.getOrDefault("field_statistics", Map.of());
        final Map<String, Map<String, Object>> terms = getTerms(field);
        // the format needs as many tokens as the frequency of the term
        final boolean hasTokens = terms.values().stream().allMatch(term -> getTokens(term).size() == getNumber(term, "term_freq"));
        final List<Map<String, Object>> allTokens = terms.values().stream().flatMap(term -> getTokens(term).stream()).toList();
        final boolean hasPositions = hasTokens && allTokens.stream().anyMatch(token -> token.containsKey("position"));
        final boolean hasOffsets = hasTokens && allTokens.stream().anyMatch(token -> token.containsKey("start_offset"));
        final boolean hasPayloads = hasTokens && allTokens.stream().anyMatch(token -> token.containsKey("payload"));

        out.writeVLong(terms.size());
        out.writeBoolean(hasPositions);
        out.writeBoolean(hasOffsets);
        out.writeBoolean(hasPayloads);
        // the format adds 1 to the values that can be -1
        out.writeVLong(getNumber(statistics, "sum_ttf") + 1);
        out.writeVLong(getNumber(statistics, "sum_doc_freq") + 1);
        out.writeVInt((int) getNumber(statistics, "doc_count") + 1);
        for (final Map.Entry<String, Map<String, Object>> entry : terms.entrySet()) {
            final Map<String, Object> term = entry.getValue();
            writeBytes(entry.getKey().getBytes(StandardCharsets.UTF_8), out);
            out.writeVInt((int) getNumber(term, "doc_freq") + 1);
            out.writeVLong(getNumber(term, "ttf") + 1);
            out.writeVInt((int) getNumber(term, "term_freq") + 1);
            for (final Map<String, Object> token : getTokens(term)) {
                if (hasPositions) {
                    out.writeVInt((int) getNumber(token, "position"));
                }
                if (hasOffsets) {
                    out.writeVInt((int) getNumber(token, "start_offset"));
                    out.writeVInt((int) getNumber(token, "end_offset"));
                }
                if (hasPayloads) {
                    writeBytes(Base64.getDecoder().decode((String) token.getOrDefault("payload", "")), out);
                }
            }
            if (hasScores) {
                out.writeFloat(((Number) term.getOrDefault("score", BoostAttribute.DEFAULT_BOOST)).floatValue());
            }
        }
    }

    /**
     * Writes the length of the bytes and the bytes.
     *
     * @param bytes the bytes to write
     * @param out the output to write to
     * @throws IOException if writing fails
     */
    private static void writeBytes(final byte[] bytes, final StreamOutput out) throws IOException {
        out.writeVInt(bytes.length);
        out.writeBytes(bytes);
    }

    /**
     * Returns the terms of a field.
     *
     * @param field the field
     * @return the terms in the order of the body
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Map<String, Object>> getTerms(final Map<String, Object> field) {
        return (Map<String, Map<String, Object>>) field.getOrDefault("terms", Map.of());
    }

    /**
     * Returns the tokens of a term.
     *
     * @param term the term
     * @return the tokens, empty if neither positions, offsets nor payloads were requested
     */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> getTokens(final Map<String, Object> term) {
        return (List<Map<String, Object>>) term.getOrDefault("tokens", List.of());
    }

    /**
     * Returns a number of an object.
     *
     * @param object the object
     * @param name the name of the number
     * @return the number, or -1 if the object does not have it
     */
    private static long getNumber(final Map<String, Object> object, final String name) {
        return ((Number) object.getOrDefault(name, -1)).longValue();
    }

    /**
     * Builds the curl request for the term vectors API.
     *
     * @param request the term vectors request
     * @return the curl request for the term vectors endpoint
     */
    protected CurlRequest getCurlRequest(final TermVectorsRequest request) {
        final StringBuilder buf = new StringBuilder();
        buf.append('/').append(UrlUtils.encode(request.index())).append("/_termvectors");
        final boolean hasDoc = request.doc() != null;
        // the request generates an id for a document that it carries, but the API rejects a request with both
        if (!hasDoc && request.id() != null && !request.id().isEmpty()) {
            buf.append('/').append(UrlUtils.encode(request.id()));
        }
        final CurlRequest curlRequest = client.getCurlRequest(hasDoc ? POST : GET, buf.toString());
        if (hasDoc) {
            try (final XContentBuilder builder = JsonXContent.contentBuilder()) {
                builder.startObject();
                final BytesReference docBytes = request.doc();
                try (final XContentParser docParser = JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY,
                        DeprecationHandler.THROW_UNSUPPORTED_OPERATION, BytesReference.toBytes(docBytes))) {
                    builder.field("doc");
                    builder.copyCurrentStructure(docParser);
                }
                builder.endObject();
                curlRequest.body(builder.toString());
            } catch (final IOException e) {
                throw new RuntimeException("Failed to build request body", e);
            }
        }
        if (request.selectedFields() != null && request.selectedFields().size() > 0) {
            curlRequest.param("fields", String.join(",", request.selectedFields()));
        }
        if (!request.offsets()) {
            curlRequest.param("offsets", "false");
        }
        if (!request.positions()) {
            curlRequest.param("positions", "false");
        }
        if (!request.payloads()) {
            curlRequest.param("payloads", "false");
        }
        if (!request.fieldStatistics()) {
            curlRequest.param("field_statistics", "false");
        }
        if (request.termStatistics()) {
            curlRequest.param("term_statistics", "true");
        }
        if (request.routing() != null) {
            curlRequest.param("routing", request.routing());
        }
        if (request.preference() != null) {
            curlRequest.param("preference", request.preference());
        }
        if (!request.realtime()) {
            curlRequest.param("realtime", "false");
        }
        return curlRequest;
    }
}
