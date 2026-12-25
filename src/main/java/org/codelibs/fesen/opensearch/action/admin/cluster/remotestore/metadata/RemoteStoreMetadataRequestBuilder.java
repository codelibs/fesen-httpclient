/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.metadata;

import org.codelibs.fesen.opensearch.action.support.broadcast.BroadcastOperationRequestBuilder;
import org.codelibs.fesen.opensearch.common.annotation.ExperimentalApi;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.transport.client.OpenSearchClient;

/**
 * Builder for RemoteStoreMetadataRequest
 *
 * @opensearch.api
 */
@ExperimentalApi
public class RemoteStoreMetadataRequestBuilder extends BroadcastOperationRequestBuilder<
    RemoteStoreMetadataRequest,
    RemoteStoreMetadataResponse,
    RemoteStoreMetadataRequestBuilder> {

    /**
     * Creates a new RemoteStoreMetadataRequestBuilder.
     *
     * @param client the client
     * @param action the action
     */
    public RemoteStoreMetadataRequestBuilder(OpenSearchClient client, RemoteStoreMetadataAction action) {
        super(client, action, new RemoteStoreMetadataRequest());
    }

    /**
     * Sets timeout of request.
     *
     * @param timeout the timeout
     * @return this instance
     */
    public final RemoteStoreMetadataRequestBuilder setTimeout(TimeValue timeout) {
        request.timeout(timeout);
        return this;
    }

    /**
     * Sets shards preference of request.
     *
     * @param shards the shards
     * @return this instance
     */
    public final RemoteStoreMetadataRequestBuilder setShards(String... shards) {
        request.shards(shards);
        return this;
    }
}
