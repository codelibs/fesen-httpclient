/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.get;

import org.codelibs.fesen.opensearch.action.ActionType;

/**
 * Get decommission action
 *
 * @opensearch.internal
 */
public class GetDecommissionStateAction extends ActionType<GetDecommissionStateResponse> {

    /**
     * Creates a new GetDecommissionStateAction.
     */
    public static final GetDecommissionStateAction INSTANCE = new GetDecommissionStateAction();
    /**
     * The NAME constant.
     */
    public static final String NAME = "cluster:admin/decommission/awareness/get";

    private GetDecommissionStateAction() {
        super(NAME, GetDecommissionStateResponse::new);
    }
}
