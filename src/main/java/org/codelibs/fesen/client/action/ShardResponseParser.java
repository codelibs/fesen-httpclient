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
package org.codelibs.fesen.client.action;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.cluster.node.DiscoveryNode;
import org.codelibs.fesen.opensearch.cluster.node.DiscoveryNodeRole;
import org.codelibs.fesen.opensearch.cluster.routing.RecoverySource;
import org.codelibs.fesen.opensearch.cluster.routing.ShardRouting;
import org.codelibs.fesen.opensearch.cluster.routing.ShardRoutingState;
import org.codelibs.fesen.opensearch.cluster.routing.UnassignedInfo;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.transport.TransportAddress;
import org.codelibs.fesen.opensearch.core.index.shard.ShardId;
import org.codelibs.fesen.opensearch.repositories.IndexId;
import org.codelibs.fesen.opensearch.snapshots.Snapshot;
import org.codelibs.fesen.opensearch.snapshots.SnapshotId;

/**
 * Parses the nodes and the shard copies that the responses of the cluster state, search shards, shard stores
 * and recovery APIs have in common.
 */
final class ShardResponseParser {

    private static final Logger logger = LogManager.getLogger(ShardResponseParser.class);

    private ShardResponseParser() {
        // utility class
    }

    /**
     * Returns an object of a response.
     *
     * @param parent the parent object
     * @param key the name of the property
     * @return the object, or an empty map if the property is missing or is not an object
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> object(final Map<String, Object> parent, final String key) {
        return parent.get(key) instanceof final Map<?, ?> map ? (Map<String, Object>) map : Collections.emptyMap();
    }

    /**
     * Returns an array of objects of a response.
     *
     * @param array the array
     * @return the objects, or an empty list if the value is not an array
     */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> objects(final Object array) {
        return array instanceof final List<?> list ? (List<Map<String, Object>>) list : Collections.emptyList();
    }

    /**
     * Returns an array of strings of a response.
     *
     * @param array the array
     * @return the strings, or an empty list if the value is not an array
     */
    static List<String> strings(final Object array) {
        final List<String> strings = new ArrayList<>();
        if (array instanceof final List<?> list) {
            list.forEach(value -> strings.add(String.valueOf(value)));
        }
        return strings;
    }

    /**
     * Returns a string of a response.
     *
     * @param parent the parent object
     * @param key the name of the property
     * @param defaultValue the value to return if the property is missing or null
     * @return the string
     */
    static String text(final Map<String, Object> parent, final String key, final String defaultValue) {
        final Object value = parent.get(key);
        return value == null ? defaultValue : value.toString();
    }

    /**
     * Returns a number of a response.
     *
     * @param parent the parent object
     * @param key the name of the property
     * @param defaultValue the value to return if the property is missing or is not a number
     * @return the number
     */
    static long number(final Map<String, Object> parent, final String key, final long defaultValue) {
        return parent.get(key) instanceof final Number number ? number.longValue() : defaultValue;
    }

    /**
     * Creates a node from its properties. OpenSearch does not return the roles and the version: the roles are
     * empty and the version is {@link Version#CURRENT} then. The recovery API does not return the ephemeral ID:
     * it is the node ID then.
     *
     * @param id the node ID
     * @param node the properties of the node
     * @return the node
     */
    static DiscoveryNode parseNode(final String id, final Map<String, Object> node) {
        final TransportAddress address = HttpNodesStatsAction.parseTransportAddress(text(node, "transport_address", ""));
        final Map<String, String> attributes = new HashMap<>();
        object(node, "attributes").forEach((key, value) -> attributes.put(key, String.valueOf(value)));
        final Set<DiscoveryNodeRole> roles = new HashSet<>();
        strings(node.get("roles")).forEach(role -> roles.add(DiscoveryNode.getRoleFromRoleName(role)));
        return new DiscoveryNode(text(node, "name", ""), id, text(node, "ephemeral_id", id),
                text(node, "host", address.address().getHostString()), text(node, "ip", address.getAddress()), address, attributes, roles,
                node.get("version") == null ? null : parseVersion(node.get("version").toString()));
    }

    /**
     * Parses a version number.
     *
     * @param version the version number
     * @return the version, or {@link Version#V_EMPTY} if it is not the number of a single version
     */
    static Version parseVersion(final String version) {
        try {
            return Version.fromString(version);
        } catch (final IllegalArgumentException e) {
            // Elasticsearch may return a range such as 9.5.6-9.5.9
            logger.debug("Unknown version: {}", version, e);
            return Version.V_EMPTY;
        }
    }

    /**
     * Parses the copies of a shard. A copy in a state or with a type of recovery that this library does not know
     * is left out.
     *
     * @param shardId the shard
     * @param copies the copies in the response
     * @return the copies
     */
    static List<ShardRouting> parseShardRoutings(final ShardId shardId, final List<Map<String, Object>> copies) {
        final List<ShardRouting> shardRoutings = new ArrayList<>();
        for (final Map<String, Object> copy : copies) {
            try {
                shardRoutings.add(parseShardRouting(shardId, copy));
            } catch (final IOException | RuntimeException e) {
                logger.debug("Failed to parse a copy of {}: {}", shardId, copy, e);
            }
        }
        return shardRoutings;
    }

    /**
     * Parses a copy of a shard.
     *
     * @param shardId the shard
     * @param copy the copy in the response
     * @return the copy
     * @throws IOException if the copy cannot be created
     */
    private static ShardRouting parseShardRouting(final ShardId shardId, final Map<String, Object> copy) throws IOException {
        final ShardRoutingState state = ShardRoutingState.valueOf(text(copy, "state", ""));
        final Map<String, Object> allocationId = object(copy, "allocation_id");
        // the constructors are not accessible, so it is read from the format of the transport protocol
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            out.writeOptionalString(text(copy, "node", null));
            out.writeOptionalString(text(copy, "relocating_node", null));
            out.writeBoolean(Boolean.TRUE.equals(copy.get("primary")));
            out.writeBoolean(Boolean.TRUE.equals(copy.get("searchOnly")));
            out.writeByte(state.value());
            if (state == ShardRoutingState.UNASSIGNED || state == ShardRoutingState.INITIALIZING) {
                final Map<String, Object> recoverySource = object(copy, "recovery_source");
                writeRecoverySource(out, text(recoverySource, "type", ""), recoverySource);
            }
            out.writeOptionalWriteable(parseUnassignedInfo(object(copy, "unassigned_info")));
            out.writeBoolean(!allocationId.isEmpty());
            if (!allocationId.isEmpty()) {
                out.writeString(text(allocationId, "id", ""));
                out.writeOptionalString(text(allocationId, "relocation_id", null));
                out.writeOptionalStringCollection(
                        allocationId.containsKey("split_child_allocation_ids") ? strings(allocationId.get("split_child_allocation_ids"))
                                : null);
                out.writeOptionalString(text(allocationId, "parent_allocation_id", null));
            }
            if (state == ShardRoutingState.RELOCATING || state == ShardRoutingState.INITIALIZING || state == ShardRoutingState.SPLITTING) {
                out.writeLong(number(copy, "expected_shard_size_in_bytes", ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE));
            }
            return new ShardRouting(shardId, out.toStreamInput());
        }
    }

    /**
     * Parses the reason why a shard copy is or was unassigned. The failure is a part of the details, so
     * the details contain it but it is not available as an exception.
     *
     * @param info the reason in the response
     * @return the reason, or null if it is missing or this library does not know it
     */
    private static UnassignedInfo parseUnassignedInfo(final Map<String, Object> info) {
        if (info.isEmpty()) {
            return null;
        }
        final UnassignedInfo.Reason reason;
        final UnassignedInfo.AllocationStatus status;
        try {
            reason = UnassignedInfo.Reason.valueOf(text(info, "reason", ""));
            status = UnassignedInfo.AllocationStatus.valueOf(text(info, "allocation_status", "").toUpperCase(Locale.ROOT));
        } catch (final IllegalArgumentException e) {
            // Elasticsearch has more reasons
            logger.debug("Unknown reason: {}", info, e);
            return null;
        }
        return new UnassignedInfo(reason, text(info, "details", null), null, (int) number(info, "failed_attempts", 0), System.nanoTime(),
                Instant.parse(text(info, "at", "")).toEpochMilli(), Boolean.TRUE.equals(info.get("delayed")), status,
                new HashSet<>(strings(info.get("failed_nodes"))));
    }

    /**
     * Writes a recovery source in the format of the transport protocol. The responses have the names of the
     * snapshot and the index to restore but not their IDs, which are "_na_".
     *
     * @param out the output
     * @param type the type of the recovery source
     * @param source the properties of the recovery source
     * @throws IOException if the recovery source cannot be written
     */
    static void writeRecoverySource(final StreamOutput out, final String type, final Map<String, Object> source) throws IOException {
        final RecoverySource.Type sourceType = RecoverySource.Type.valueOf(type);
        final String restoreUuid = text(source, "restoreUUID", Strings.UNKNOWN_UUID_VALUE);
        final Version version = parseVersion(text(source, "version", "0.0.0"));
        final IndexId indexId = new IndexId(text(source, "index", ""), Strings.UNKNOWN_UUID_VALUE, 0);
        if (sourceType == RecoverySource.Type.SNAPSHOT) {
            new RecoverySource.SnapshotRecoverySource(restoreUuid,
                    new Snapshot(text(source, "repository", ""), new SnapshotId(text(source, "snapshot", ""), Strings.UNKNOWN_UUID_VALUE)),
                    version, indexId, Boolean.TRUE.equals(source.get("isSearchableSnapshot")),
                    Boolean.TRUE.equals(source.get("remoteStoreIndexShallowCopy")), text(source, "sourceRemoteStoreRepository", null),
                    text(source, "sourceRemoteTranslogRepository", null), 0L).writeTo(out);
            return;
        }
        out.writeByte((byte) sourceType.ordinal());
        if (sourceType == RecoverySource.Type.EXISTING_STORE) {
            out.writeBoolean(Boolean.TRUE.equals(source.get("bootstrap_new_history_uuid")));
        } else if (sourceType == RecoverySource.Type.REMOTE_STORE) {
            out.writeString(restoreUuid);
            out.writeVersion(version);
            indexId.writeTo(out);
        }
    }
}
