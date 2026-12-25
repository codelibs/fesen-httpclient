/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.storage.action.tiering.status.model;

import org.codelibs.fesen.opensearch.core.action.ActionResponse;
import java.util.Map;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentObject;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

import java.io.IOException;

/**
 * Response for a get tiering status request.
 */
public class GetTieringStatusResponse extends ActionResponse implements ToXContentObject {

    /**
     * Returns the tiering status.
     *
     * @return the tiering status
     */
    public TieringStatus getTieringStatus() {
        return tieringStatus;
    }

    private TieringStatus tieringStatus;

    /**
     * Constructs a response with the given tiering status.
     * @param tieringStatus the tiering status
     */
    public GetTieringStatusResponse(TieringStatus tieringStatus) {
        this.tieringStatus = tieringStatus;
    }

    /**
     * Constructs a response from a stream.
     * @param in the stream input
     * @throws IOException if an I/O error occurs
     */
    public GetTieringStatusResponse(StreamInput in) throws IOException {
        tieringStatus = TieringStatus.readFrom(in);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        tieringStatus.toXContent(builder, params);
        builder.endObject();
        return builder;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        tieringStatus.writeTo(out);
    }

    /**
     * Parses the response of the API.
     *
     * @param parser the parser of the response
     * @return the response
     * @throws IOException if the response cannot be parsed
     */
    public static GetTieringStatusResponse fromXContent(final XContentParser parser) throws IOException {
        return new GetTieringStatusResponse(TieringStatus.fromMap((Map<?, ?>) parser.map().get(TieringStatus.TIERING_STATUS)));
    }
}
