/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.blockcache;

import org.codelibs.fesen.opensearch.action.support.nodes.BaseNodeResponse;
import org.codelibs.fesen.opensearch.cluster.node.DiscoveryNode;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentFragment;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;

import java.io.IOException;

/**
 * Per-node response for a block cache prune operation.
 *
 * @opensearch.internal
 */
public class NodePruneBlockCacheResponse extends BaseNodeResponse implements ToXContentFragment {

    private final boolean cleared;

    /**
     * Creates a new NodePruneBlockCacheResponse.
     *
     * @param in the in
     * @throws IOException if an I/O error occurs
     */
    public NodePruneBlockCacheResponse(StreamInput in) throws IOException {
        super(in);
        this.cleared = in.readBoolean();
    }

    /**
     * Creates a new NodePruneBlockCacheResponse.
     *
     * @param node the node
     * @param cleared the cleared
     */
    public NodePruneBlockCacheResponse(DiscoveryNode node, boolean cleared) {
        super(node);
        this.cleared = cleared;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeBoolean(cleared);
    }

    /**
     * Returns whether cleared is set.
     *
     * @return the value
     */
    public boolean isCleared() {
        return cleared;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof NodePruneBlockCacheResponse)) return false;
        NodePruneBlockCacheResponse other = (NodePruneBlockCacheResponse) o;
        return cleared == other.cleared && getNode().getId().equals(other.getNode().getId());
    }

    @Override
    public int hashCode() {
        return java.util.Objects.hash(getNode().getId(), cleared);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.field("name", getNode().getName());
        builder.field("transport_address", getNode().getAddress().toString());
        builder.field("host", getNode().getHostName());
        builder.field("ip", getNode().getHostAddress());
        builder.field("cleared", cleared);
        return builder;
    }
}
