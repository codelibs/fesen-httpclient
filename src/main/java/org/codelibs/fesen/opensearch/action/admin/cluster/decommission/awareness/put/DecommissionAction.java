/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.put;

import org.codelibs.fesen.opensearch.action.ActionType;

/**
 * Register decommission action
 *
 * @opensearch.internal
 */
public final class DecommissionAction extends ActionType<DecommissionResponse> {
    /**
     * Creates a new DecommissionAction.
     */
    public static final DecommissionAction INSTANCE = new DecommissionAction();
    /**
     * The NAME constant.
     */
    public static final String NAME = "cluster:admin/decommission/awareness/put";

    private DecommissionAction() {
        super(NAME, DecommissionResponse::new);
    }
}
