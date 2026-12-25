/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.codelibs.fesen.opensearch.action.admin.indices.dangling.list;

import org.codelibs.fesen.opensearch.action.admin.indices.dangling.DanglingIndexInfo;
import org.codelibs.fesen.opensearch.action.support.nodes.BaseNodeResponse;
import org.codelibs.fesen.opensearch.cluster.node.DiscoveryNode;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;

import java.io.IOException;
import java.util.List;

/**
 * Used when querying every node in the cluster for dangling indices, in response to a list request.
 *
 * @opensearch.internal
 */
public class NodeListDanglingIndicesResponse extends BaseNodeResponse {
    private final List<DanglingIndexInfo> indexMetaData;

    /**
     * Returns the dangling indices.
     *
     * @return the dangling indices
     */
    public List<DanglingIndexInfo> getDanglingIndices() {
        return this.indexMetaData;
    }

    /**
     * Creates a new NodeListDanglingIndicesResponse.
     *
     * @param node the node
     * @param indexMetaData the index meta data
     */
    public NodeListDanglingIndicesResponse(DiscoveryNode node, List<DanglingIndexInfo> indexMetaData) {
        super(node);
        this.indexMetaData = indexMetaData;
    }

    /**
     * Creates a new NodeListDanglingIndicesResponse.
     *
     * @param in the in
     * @throws IOException if an I/O error occurs
     */
    protected NodeListDanglingIndicesResponse(StreamInput in) throws IOException {
        super(in);
        this.indexMetaData = in.readList(DanglingIndexInfo::new);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeList(this.indexMetaData);
    }
}
