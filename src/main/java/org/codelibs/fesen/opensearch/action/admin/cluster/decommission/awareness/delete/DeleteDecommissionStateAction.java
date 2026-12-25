/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.delete;

import org.codelibs.fesen.opensearch.action.ActionType;

/**
 *  Delete decommission state action.
 *
 * @opensearch.internal
 */
public class DeleteDecommissionStateAction extends ActionType<DeleteDecommissionStateResponse> {
    /**
     * Creates a new DeleteDecommissionStateAction.
     */
    public static final DeleteDecommissionStateAction INSTANCE = new DeleteDecommissionStateAction();
    /**
     * The NAME constant.
     */
    public static final String NAME = "cluster:admin/decommission/awareness/delete";

    private DeleteDecommissionStateAction() {
        super(NAME, DeleteDecommissionStateResponse::new);
    }
}
