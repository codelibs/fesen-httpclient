/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.indices.replication;

import org.codelibs.fesen.opensearch.action.support.broadcast.BroadcastOperationRequestBuilder;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.transport.client.OpenSearchClient;

/**
 * Segment Replication stats information request builder.
 *
  * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class SegmentReplicationStatsRequestBuilder extends BroadcastOperationRequestBuilder<
    SegmentReplicationStatsRequest,
    SegmentReplicationStatsResponse,
    SegmentReplicationStatsRequestBuilder> {

    /**
     * Creates a new SegmentReplicationStatsRequestBuilder.
     *
     * @param client the client
     * @param action the action
     */
    public SegmentReplicationStatsRequestBuilder(OpenSearchClient client, SegmentReplicationStatsAction action) {
        super(client, action, new SegmentReplicationStatsRequest());
    }


    /**
     * Sets the detailed.
     *
     * @param detailed the detailed
     * @return the value
     */
    public SegmentReplicationStatsRequestBuilder setDetailed(boolean detailed) {
        request.detailed(detailed);
        return this;
    }

    /**
     * Sets the active only.
     *
     * @param activeOnly the active only
     * @return the value
     */
    public SegmentReplicationStatsRequestBuilder setActiveOnly(boolean activeOnly) {
        request.activeOnly(activeOnly);
        return this;
    }

    /**
     * Sets the shards.
     *
     * @param indices the indices
     * @return the value
     */
    public SegmentReplicationStatsRequestBuilder shards(String... indices) {
        request.shards(indices);
        return this;
    }
}
