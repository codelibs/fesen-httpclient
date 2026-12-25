/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.delete;

import org.codelibs.fesen.opensearch.action.ActionType;

/**
 * Action to delete weights for weighted round-robin shard routing policy.
 *
 * @opensearch.internal
 */
public class ClusterDeleteWeightedRoutingAction extends ActionType<ClusterDeleteWeightedRoutingResponse> {
    /**
     * Creates a new ClusterDeleteWeightedRoutingAction.
     */
    public static final ClusterDeleteWeightedRoutingAction INSTANCE = new ClusterDeleteWeightedRoutingAction();
    /**
     * The NAME constant.
     */
    public static final String NAME = "cluster:admin/routing/awareness/weights/delete";

    private ClusterDeleteWeightedRoutingAction() {
        super(NAME, ClusterDeleteWeightedRoutingResponse::new);
    }
}
