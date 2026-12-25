/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.filecache;

import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.action.support.nodes.BaseNodesRequest;


/**
 * Request for pruning remote file cache across multiple nodes.
 * Supports node targeting for efficient cache management.
 *
 * @opensearch.internal
 */
public class PruneFileCacheRequest extends BaseNodesRequest<PruneFileCacheRequest> {

    /**
     * Creates a new PruneFileCacheRequest.
     */
    public PruneFileCacheRequest() {
        super((String[]) null);
    }

    /**
     * Creates a new PruneFileCacheRequest.
     *
     * @param nodesIds the nodes ids
     */
    public PruneFileCacheRequest(String... nodesIds) {
        super(nodesIds);
    }



    @Override
    public ActionRequestValidationException validate() {
        return null;
    }
}
