/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.metadata;

import org.codelibs.fesen.opensearch.action.support.broadcast.BroadcastRequest;
import org.codelibs.fesen.opensearch.common.annotation.ExperimentalApi;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;

import java.io.IOException;

/**
 * Request object for fetching remote store metadata of shards across one or more indices.
 *
 * @opensearch.internal
 */
@ExperimentalApi
public class RemoteStoreMetadataRequest extends BroadcastRequest<RemoteStoreMetadataRequest> {
    private String[] shards;

    /**
     * Creates a new RemoteStoreMetadataRequest.
     */
    public RemoteStoreMetadataRequest() {
        super((String[]) null);
        shards = new String[0];
    }

    /**
     * Sets the shards.
     *
     * @param shards the shards
     * @return the value
     */
    public RemoteStoreMetadataRequest shards(String... shards) {
        this.shards = shards;
        return this;
    }


    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeStringArray(shards);
    }

    /**
     * Returns the shards.
     *
     * @return the shards
     */
    public String[] shards() {
        return this.shards;
    }
}
