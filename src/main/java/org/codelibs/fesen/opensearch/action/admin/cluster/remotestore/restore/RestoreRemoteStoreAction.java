/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.restore;

import org.codelibs.fesen.opensearch.action.ActionType;

/**
 * Restore remote store action
 *
 * @opensearch.internal
 */
public final class RestoreRemoteStoreAction extends ActionType<RestoreRemoteStoreResponse> {

    /**
     * Creates a new RestoreRemoteStoreAction.
     */
    public static final RestoreRemoteStoreAction INSTANCE = new RestoreRemoteStoreAction();
    /**
     * The NAME constant.
     */
    public static final String NAME = "cluster:admin/remotestore/restore";

    private RestoreRemoteStoreAction() {
        super(NAME, RestoreRemoteStoreResponse::new);
    }
}
