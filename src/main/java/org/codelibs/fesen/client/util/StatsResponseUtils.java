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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.cluster.routing.RecoverySource;
import org.codelibs.fesen.opensearch.cluster.routing.ShardRouting;
import org.codelibs.fesen.opensearch.cluster.routing.ShardRoutingState;
import org.codelibs.fesen.opensearch.core.action.support.DefaultShardOperationFailedException;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.index.shard.ShardId;

/**
 * Utility methods for the responses of the APIs that return statistics.
 */
public final class StatsResponseUtils {

    private StatsResponseUtils() {
        // utility class
    }

    /**
     * Returns an object in an object.
     *
     * @param map the object
     * @param key the name of the property
     * @return the object, or an empty one if the property is missing
     */
    @SuppressWarnings("unchecked")
    public static Map<String, Object> mapValue(final Map<String, Object> map, final String key) {
        return map.get(key) instanceof final Map<?, ?> value ? (Map<String, Object>) value : Collections.emptyMap();
    }

    /**
     * Returns the objects of an array in an object.
     *
     * @param map the object
     * @param key the name of the property
     * @return the objects, which are none if the property is missing
     */
    @SuppressWarnings("unchecked")
    public static List<Map<String, Object>> listValue(final Map<String, Object> map, final String key) {
        final List<Map<String, Object>> results = new ArrayList<>();
        if (map.get(key) instanceof final List<?> list) {
            list.forEach(item -> results.add((Map<String, Object>) item));
        }
        return results;
    }

    /**
     * Returns a long integer in an object.
     *
     * @param map the object
     * @param key the name of the property
     * @return the number, or 0 if the property is missing
     */
    public static long longValue(final Map<String, Object> map, final String key) {
        return map.get(key) instanceof final Number value ? value.longValue() : 0L;
    }

    /**
     * Returns an integer in an object.
     *
     * @param map the object
     * @param key the name of the property
     * @return the number, or 0 if the property is missing
     */
    public static int intValue(final Map<String, Object> map, final String key) {
        return (int) longValue(map, key);
    }

    /**
     * Returns a floating point number in an object.
     *
     * @param map the object
     * @param key the name of the property
     * @return the number, or 0 if the property is missing
     */
    public static double doubleValue(final Map<String, Object> map, final String key) {
        return map.get(key) instanceof final Number value ? value.doubleValue() : 0.0;
    }

    /**
     * Returns the shards that failed.
     *
     * @param shards the {@code _shards} property of a response
     * @return the failures
     */
    public static List<DefaultShardOperationFailedException> shardFailures(final Map<String, Object> shards) {
        final List<DefaultShardOperationFailedException> results = new ArrayList<>();
        listValue(shards, "failures").forEach(failure -> results.add(new DefaultShardOperationFailedException((String) failure.get("index"),
                intValue(failure, "shard"), NodesResponseUtils.cause(Objects.requireNonNullElse(failure.get("reason"), "unknown")))));
        return results;
    }

    /**
     * Creates the routing of a shard that is assigned to a node, which is any shard that has statistics.
     *
     * <p>A response has only the state, whether the shard is the primary, and the nodes. The reason why the shard was unassigned
     * and the allocation ID are null, except that a relocating shard needs an allocation ID, which is {@code _na_}. So is the node
     * a shard is relocated to if the response does not have it. The recovery source of an initializing primary is unknown too, and
     * is always the empty store.
     *
     * @param shardId the shard ID
     * @param routing the {@code routing} property of the shard
     * @return the routing of the shard
     * @throws IOException if the routing cannot be created
     */
    public static ShardRouting shardRouting(final ShardId shardId, final Map<String, Object> routing) throws IOException {
        final boolean primary = Boolean.TRUE.equals(routing.get("primary"));
        final ShardRoutingState state = ShardRoutingState.valueOf((String) routing.get("state"));
        final boolean relocating = state == ShardRoutingState.RELOCATING;
        String relocatingNode = (String) routing.get("relocating_node");
        if (relocating && relocatingNode == null) {
            relocatingNode = Strings.UNKNOWN_UUID_VALUE;
        }
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            // the format of ShardRouting#writeToThin
            out.writeOptionalString((String) routing.get("node"));
            out.writeOptionalString(relocatingNode);
            out.writeBoolean(primary);
            out.writeBoolean(false); // search only
            out.writeByte(state.value());
            if (state == ShardRoutingState.INITIALIZING) {
                (primary ? RecoverySource.EmptyStoreRecoverySource.INSTANCE : RecoverySource.PeerRecoverySource.INSTANCE).writeTo(out);
            }
            out.writeOptionalWriteable(null); // unassigned info
            out.writeBoolean(relocating); // allocation ID
            if (relocating) {
                out.writeString(Strings.UNKNOWN_UUID_VALUE);
                out.writeOptionalString(Strings.UNKNOWN_UUID_VALUE); // relocation ID
                out.writeOptionalStringCollection(null); // IDs of the children of a split shard
                out.writeOptionalString(null); // ID of the parent of a split shard
            }
            if (relocating || state == ShardRoutingState.INITIALIZING || state == ShardRoutingState.SPLITTING) {
                out.writeLong(ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE);
            }
            return new ShardRouting(shardId, out.toStreamInput());
        }
    }

    /**
     * Parses the version of an engine.
     *
     * @param version the version
     * @return the version, or the empty version if it is unknown, such as the one of a custom build
     */
    public static Version version(final String version) {
        try {
            return Version.fromString(version);
        } catch (final IllegalArgumentException e) {
            return Version.V_EMPTY;
        }
    }
}
