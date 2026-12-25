/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.storage.action.tiering.status.model;

import org.codelibs.fesen.opensearch.core.action.ActionResponse;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/** Response containing tiering status for all indices. */
public class ListTieringStatusResponse extends ActionResponse {

    private List<TieringStatus> tieringStatusList;

    /**
     * Returns the list of tiering statuses.
     *
     * @return the tiering status list
     */
    public List<TieringStatus> getTieringStatusList() {
        return tieringStatusList;
    }

    /**
     * Constructs with status list.
     * @param tieringStatusList the status list
     */
    public ListTieringStatusResponse(List<TieringStatus> tieringStatusList) {
        this.tieringStatusList = tieringStatusList;
    }

    /**
     * Constructs from stream.
     * @param in the stream input
     * @throws IOException if error
     */
    public ListTieringStatusResponse(StreamInput in) throws IOException {

        int size = in.readVInt();
        List<TieringStatus> builder = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            builder.add(TieringStatus.readFrom(in));
        }
        tieringStatusList = Collections.unmodifiableList(builder);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVInt(tieringStatusList.size());
        for (TieringStatus tieringStatus : tieringStatusList) {
            tieringStatus.writeTo(out);
        }
    }

    /**
     * Parses the response of the API.
     *
     * @param parser the parser of the response
     * @return the response
     * @throws IOException if the response cannot be parsed
     */
    public static ListTieringStatusResponse fromXContent(final XContentParser parser) throws IOException {
        final List<TieringStatus> list = new ArrayList<>();
        for (final Object item : parser.list()) {
            list.add(TieringStatus.fromMap((Map<?, ?>) item));
        }
        return new ListTieringStatusResponse(list);
    }
}
