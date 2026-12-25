/*
 * Copyright 2012-2025 CodeLibs Project and the Others.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language
 * governing permissions and limitations under the License.
 */
package org.codelibs.fesen.client.util;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.action.FailedNodeException;
import org.codelibs.fesen.opensearch.cluster.ClusterName;
import org.codelibs.fesen.opensearch.cluster.node.DiscoveryNode;
import org.codelibs.fesen.opensearch.core.common.transport.TransportAddress;

/**
 * Utility methods for the responses of the APIs that run on each node.
 */
public final class NodesResponseUtils {

    private NodesResponseUtils() {
        // utility class
    }

    /**
     * Returns the name of the cluster.
     *
     * @param response the response
     * @return the name, or the default name if the response does not have it
     */
    public static ClusterName clusterName(final Map<String, Object> response) {
        return response.get("cluster_name") instanceof final String name ? new ClusterName(name) : ClusterName.DEFAULT;
    }

    /**
     * Creates a node. The address is unknown.
     *
     * @param id the node ID
     * @param name the node name, or null to use the ID
     * @return the node
     */
    public static DiscoveryNode node(final String id, final Object name) {
        return new DiscoveryNode(name == null ? id : name.toString(), id, new TransportAddress(TransportAddress.META_ADDRESS, 0),
                Collections.emptyMap(), Collections.emptySet(), Version.CURRENT);
    }

    /**
     * Returns the result of each node.
     *
     * @param <T> the type of the results
     * @param response the response
     * @param factory creates a result from the node and its properties
     * @return the results
     */
    @SuppressWarnings("unchecked")
    public static <T> List<T> nodes(final Map<String, Object> response, final BiFunction<DiscoveryNode, Map<String, Object>, T> factory) {
        final List<T> results = new ArrayList<>();
        if (response.get("nodes") instanceof final Map<?, ?> nodes) {
            nodes.forEach((id, value) -> {
                final Map<String, Object> properties = (Map<String, Object>) value;
                results.add(factory.apply(node(id.toString(), properties.get("name")), properties));
            });
        }
        return results;
    }

    /**
     * Returns the nodes that failed.
     *
     * @param response the response
     * @return the failures
     */
    public static List<FailedNodeException> failures(final Map<String, Object> response) {
        final List<FailedNodeException> results = new ArrayList<>();
        final Object header = response.get("_nodes") instanceof final Map<?, ?> nodes ? nodes.get("failures") : null;
        for (final Object failures : new Object[] { header, response.get("failures") }) {
            if (failures instanceof final List<?> list) {
                for (final Object item : list) {
                    final Map<?, ?> failure = (Map<?, ?>) item;
                    results.add(new FailedNodeException(String.valueOf(failure.get("node_id")), String.valueOf(failure.get("reason")),
                            cause(failure.get("caused_by"))));
                }
            }
        }
        return results;
    }

    /**
     * Creates an exception from its properties in a response, which may be in an error property.
     *
     * @param error the properties or the name of the exception
     * @return the exception, or null if there is none
     */
    public static Exception cause(final Object error) {
        if (error == null) {
            return null;
        }
        if (error instanceof final Map<?, ?> map) {
            if (map.get("error") != null) {
                return cause(map.get("error"));
            }
            return new OpenSearchException("OpenSearch exception [type={}, reason={}]", cause(map.get("caused_by")), map.get("type"),
                    map.get("reason"));
        }
        return new OpenSearchException(error.toString());
    }
}
