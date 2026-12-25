/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.put;

import org.codelibs.fesen.opensearch.action.ActionType;

/**
 * Action to update weights for weighted round-robin shard routing policy.
 *
 * @opensearch.internal
 */
public final class ClusterAddWeightedRoutingAction extends ActionType<ClusterPutWeightedRoutingResponse> {

    /**
     * Creates a new ClusterAddWeightedRoutingAction.
     */
    public static final ClusterAddWeightedRoutingAction INSTANCE = new ClusterAddWeightedRoutingAction();
    /**
     * The NAME constant.
     */
    public static final String NAME = "cluster:admin/routing/awareness/weights/put";

    private ClusterAddWeightedRoutingAction() {
        super(NAME, ClusterPutWeightedRoutingResponse::new);
    }
}
