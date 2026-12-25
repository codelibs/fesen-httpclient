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

package org.codelibs.fesen.opensearch.cluster.metadata;

import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.action.admin.indices.rollover.RolloverInfo;
import org.codelibs.fesen.opensearch.action.support.ActiveShardCount;
import org.codelibs.fesen.opensearch.cluster.Diff;
import org.codelibs.fesen.opensearch.cluster.Diffable;
import org.codelibs.fesen.opensearch.cluster.DiffableUtils;
import org.codelibs.fesen.opensearch.cluster.block.ClusterBlock;
import org.codelibs.fesen.opensearch.cluster.block.ClusterBlockLevel;
import org.codelibs.fesen.opensearch.cluster.node.DiscoveryNodeFilters;
import org.codelibs.fesen.opensearch.common.Nullable;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.common.collect.MapBuilder;
import org.codelibs.fesen.opensearch.common.compress.CompressedXContent;
import org.codelibs.fesen.opensearch.common.settings.Setting;
import org.codelibs.fesen.opensearch.common.settings.Setting.Property;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentHelper;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.common.io.stream.BufferedChecksumStreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.VerifiableWriteable;
import org.codelibs.fesen.opensearch.core.common.io.stream.Writeable;
import org.codelibs.fesen.opensearch.core.index.Index;
import org.codelibs.fesen.opensearch.core.index.shard.ShardId;
import org.codelibs.fesen.opensearch.core.rest.RestStatus;
import org.codelibs.fesen.opensearch.core.xcontent.MediaTypeRegistry;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentFragment;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.index.IndexModule;
import org.codelibs.fesen.opensearch.index.mapper.MapperService;
import org.codelibs.fesen.opensearch.index.seqno.SequenceNumbers;
import org.codelibs.fesen.opensearch.indices.pollingingest.IngestionErrorStrategy;
import org.codelibs.fesen.opensearch.indices.pollingingest.StreamPoller;
import org.codelibs.fesen.opensearch.indices.pollingingest.mappers.IngestionMessageMapper;
import org.codelibs.fesen.opensearch.indices.replication.common.ReplicationType;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.codelibs.fesen.opensearch.cluster.metadata.Metadata.CONTEXT_MODE_PARAM;
import static org.codelibs.fesen.opensearch.cluster.node.DiscoveryNodeFilters.IP_VALIDATOR;
import static org.codelibs.fesen.opensearch.cluster.node.DiscoveryNodeFilters.OpType.AND;
import static org.codelibs.fesen.opensearch.cluster.node.DiscoveryNodeFilters.OpType.OR;
import static org.codelibs.fesen.opensearch.common.settings.Settings.readSettingsFromStream;
import static org.codelibs.fesen.opensearch.common.settings.Settings.writeSettingsToStream;

/**
 * Index metadata information
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class IndexMetadata implements Diffable<IndexMetadata>, ToXContentFragment, VerifiableWriteable {

    /**
     * The INDEX_READ_ONLY_BLOCK constant.
     */
    public static final ClusterBlock INDEX_READ_ONLY_BLOCK = new ClusterBlock(
        5,
        "index read-only (api)",
        false,
        false,
        false,
        RestStatus.FORBIDDEN,
        EnumSet.of(ClusterBlockLevel.WRITE, ClusterBlockLevel.METADATA_WRITE)
    );
    /**
     * The INDEX_READ_BLOCK constant.
     */
    public static final ClusterBlock INDEX_READ_BLOCK = new ClusterBlock(
        7,
        "index read (api)",
        false,
        false,
        false,
        RestStatus.FORBIDDEN,
        EnumSet.of(ClusterBlockLevel.READ)
    );
    /**
     * The INDEX_WRITE_BLOCK constant.
     */
    public static final ClusterBlock INDEX_WRITE_BLOCK = new ClusterBlock(
        8,
        "index write (api)",
        false,
        false,
        false,
        RestStatus.FORBIDDEN,
        EnumSet.of(ClusterBlockLevel.WRITE)
    );
    /**
     * The INDEX_METADATA_BLOCK constant.
     */
    public static final ClusterBlock INDEX_METADATA_BLOCK = new ClusterBlock(
        9,
        "index metadata (api)",
        false,
        false,
        false,
        RestStatus.FORBIDDEN,
        EnumSet.of(ClusterBlockLevel.METADATA_WRITE, ClusterBlockLevel.METADATA_READ)
    );
    /**
     * The INDEX_READ_ONLY_ALLOW_DELETE_BLOCK constant.
     */
    public static final ClusterBlock INDEX_READ_ONLY_ALLOW_DELETE_BLOCK = new ClusterBlock(
        12,
        "disk usage exceeded flood-stage watermark, index has read-only-allow-delete block",
        false,
        false,
        true,
        RestStatus.TOO_MANY_REQUESTS,
        EnumSet.of(ClusterBlockLevel.METADATA_WRITE, ClusterBlockLevel.WRITE)
    );

    /**
     * The REMOTE_READ_ONLY_ALLOW_DELETE constant.
     */
    public static final ClusterBlock REMOTE_READ_ONLY_ALLOW_DELETE = new ClusterBlock(
        13,
        "remote index is read-only",
        false,
        false,
        true,
        RestStatus.FORBIDDEN,
        EnumSet.of(ClusterBlockLevel.METADATA_WRITE, ClusterBlockLevel.WRITE)
    );

    // Block ID and block for scale operations (IDs 20-29 reserved for scaling)
    /**
     * The INDEX_SEARCH_ONLY_BLOCK_ID constant.
     */
    public static final int INDEX_SEARCH_ONLY_BLOCK_ID = 20;

    /**
     * Permanent cluster block applied to indices in search-only mode.
     * <p>
     * This block prevents write operations to the index while allowing read operations.
     */
    public static final ClusterBlock INDEX_SEARCH_ONLY_BLOCK = new ClusterBlock(
        INDEX_SEARCH_ONLY_BLOCK_ID,
        "index scaled down",
        false,
        false,
        false,
        RestStatus.FORBIDDEN,
        EnumSet.of(ClusterBlockLevel.WRITE)
    );

    /**
     * The state of the index.
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public enum State {
        /**
         * The OPEN value.
         */
        OPEN((byte) 0),
        /**
         * The CLOSE value.
         */
        CLOSE((byte) 1);

        private final byte id;

        State(byte id) {
            this.id = id;
        }

        /**
         * Returns the identifier.
         *
         * @return the identifier
         */
        public byte id() {
            return this.id;
        }

        /**
         * Creates an instance from identifier.
         *
         * @param id the identifier
         * @return the new identifier
         */
        public static State fromId(byte id) {
            if (id == 0) {
                return OPEN;
            } else if (id == 1) {
                return CLOSE;
            }
            throw new IllegalStateException("No state match for id [" + id + "]");
        }
    }

    static Setting<Integer> buildNumberOfShardsSetting() {
        /* This is a safety limit that should only be exceeded in very rare and special cases. The assumption is that
         * 99% of the users have less than 1024 shards per index. We also make it a hard check that requires restart of nodes
         * if a cluster should allow to create more than 1024 shards per index. NOTE: this does not limit the number of shards
         * per cluster. this also prevents creating stuff like a new index with millions of shards by accident which essentially
         * kills the entire cluster with OOM on the spot.*/
        final int maxNumShards = Integer.parseInt(System.getProperty(MAX_NUMBER_OF_SHARDS, "1024"));
        if (maxNumShards < 1) {
            throw new IllegalArgumentException(MAX_NUMBER_OF_SHARDS + " must be > 0");
        }
        /* This property should be provided if the default number of shards for any new index has to be changed to a value
         * other than 1. This value is applicable only if the index.number_of_shards setting is not provided as part of the
         * index creation request. */
        final int defaultNumShards = Integer.parseInt(System.getProperty(DEFAULT_NUMBER_OF_SHARDS, "1"));
        if (defaultNumShards < 1 || defaultNumShards > maxNumShards) {
            throw new IllegalArgumentException(
                DEFAULT_NUMBER_OF_SHARDS
                    + " value ["
                    + defaultNumShards
                    + "] must between "
                    + "1 and "
                    + MAX_NUMBER_OF_SHARDS
                    + " ["
                    + maxNumShards
                    + "]"
            );
        }
        return Setting.intSetting(
            SETTING_NUMBER_OF_SHARDS,
            defaultNumShards,
            1,
            maxNumShards,
            Property.IndexScope,
            Property.Final,
            Property.UnmodifiableOnRestore
        );
    }

    /**
     * The INDEX_SETTING_PREFIX constant.
     */
    public static final String INDEX_SETTING_PREFIX = "index.";
    /**
     * The SETTING_NUMBER_OF_SHARDS constant.
     */
    public static final String SETTING_NUMBER_OF_SHARDS = "index.number_of_shards";
    /**
     * The SETTING_NUMBER_OF_VIRTUAL_SHARDS constant.
     */
    public static final String SETTING_NUMBER_OF_VIRTUAL_SHARDS = "index.number_of_virtual_shards";
    static final String DEFAULT_NUMBER_OF_SHARDS = "opensearch.index.default_number_of_shards";
    static final String MAX_NUMBER_OF_SHARDS = "opensearch.index.max_number_of_shards";
    /**
     * The INDEX_NUMBER_OF_SHARDS_SETTING constant.
     */
    public static final Setting<Integer> INDEX_NUMBER_OF_SHARDS_SETTING = buildNumberOfShardsSetting();
    /**
     * Settings for configuring the number of virtual shards on an index.
     * <p>
     * Note: Virtual Shards uses range-based mapping (e.g., {@code vShardId / (V / P)}) to route to
     * physical shards instead of default modulo hashing. This ensures contiguous bucket mapping
     * and safe physical shard merging operations later in the lifecycle. The number of virtual shards
     * must be a multiple of the number of physical shards {@code (V % P == 0)}.
     */
    public static final Setting<Integer> INDEX_NUMBER_OF_VIRTUAL_SHARDS_SETTING = Setting.intSetting(
        SETTING_NUMBER_OF_VIRTUAL_SHARDS,
        -1,
        -1,
        Property.IndexScope,
        Property.Final
    );

    /**
     * The SETTING_NUMBER_OF_REPLICAS constant.
     */
    public static final String SETTING_NUMBER_OF_REPLICAS = "index.number_of_replicas";
    /**
     * The INDEX_NUMBER_OF_REPLICAS_SETTING constant.
     */
    public static final Setting<Integer> INDEX_NUMBER_OF_REPLICAS_SETTING = Setting.intSetting(
        SETTING_NUMBER_OF_REPLICAS,
        1,
        0,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Setting to control the number of search only replicas for an index.
     * A search only replica exists solely to perform read operations for a shard and are designed to achieve
     * isolation from writers (primary shards).  This means they are not primary eligible and do not have any direct communication
     * with their primary.  Search replicas require the use of Segment Replication on the index and poll their segment replication source for
     * updates.  //TODO: Once physical isolation is introduced, reference the setting here.
     */
    public static final String SETTING_NUMBER_OF_SEARCH_REPLICAS = "index.number_of_search_replicas";
    /**
     * The INDEX_NUMBER_OF_SEARCH_REPLICAS_SETTING constant.
     */
    public static final Setting<Integer> INDEX_NUMBER_OF_SEARCH_REPLICAS_SETTING = Setting.intSetting(
        SETTING_NUMBER_OF_SEARCH_REPLICAS,
        0,
        0,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * The SETTING_ROUTING_PARTITION_SIZE constant.
     */
    public static final String SETTING_ROUTING_PARTITION_SIZE = "index.routing_partition_size";
    /**
     * The INDEX_ROUTING_PARTITION_SIZE_SETTING constant.
     */
    public static final Setting<Integer> INDEX_ROUTING_PARTITION_SIZE_SETTING = Setting.intSetting(
        SETTING_ROUTING_PARTITION_SIZE,
        1,
        1,
        Property.IndexScope
    );

    /**
     * The INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING constant.
     */
    public static final Setting<Integer> INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING = Setting.intSetting(
        "index.number_of_routing_shards",
        INDEX_NUMBER_OF_SHARDS_SETTING,
        1,
        new Setting.Validator<Integer>() {

            @Override
            public void validate(final Integer value) {

            }

            @Override
            public void validate(final Integer numRoutingShards, final Map<Setting<?>, Object> settings) {
                int numShards = (int) settings.get(INDEX_NUMBER_OF_SHARDS_SETTING);
                if (numRoutingShards < numShards) {
                    throw new IllegalArgumentException(
                        "index.number_of_routing_shards [" + numRoutingShards + "] must be >= index.number_of_shards [" + numShards + "]"
                    );
                }
                getRoutingFactor(numShards, numRoutingShards);
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = Collections.singletonList(INDEX_NUMBER_OF_SHARDS_SETTING);
                return settings.iterator();
            }

        },
        Property.IndexScope,
        Property.NotCopyableOnResize
    );

    /**
     * Used to specify the replication type for the index. By default, document replication is used.
     */
    public static final String SETTING_REPLICATION_TYPE = "index.replication.type";
    /**
     * The INDEX_REPLICATION_TYPE_SETTING constant.
     */
    public static final Setting<ReplicationType> INDEX_REPLICATION_TYPE_SETTING = new Setting<>(
        SETTING_REPLICATION_TYPE,
        ReplicationType.DOCUMENT.toString(),
        ReplicationType::parseString,
        new Setting.Validator<>() {

            @Override
            public void validate(final ReplicationType value) {}

            @Override
            public void validate(final ReplicationType value, final Map<Setting<?>, Object> settings) {
                final Object remoteStoreEnabled = settings.get(INDEX_REMOTE_STORE_ENABLED_SETTING);
                if (ReplicationType.SEGMENT.equals(value) == false && Objects.equals(remoteStoreEnabled, true)) {
                    throw new IllegalArgumentException(
                        "To enable "
                            + INDEX_REMOTE_STORE_ENABLED_SETTING.getKey()
                            + ", "
                            + INDEX_REPLICATION_TYPE_SETTING.getKey()
                            + " should be set to "
                            + ReplicationType.SEGMENT
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = List.of(INDEX_REMOTE_STORE_ENABLED_SETTING);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Property.Final
    );

    /**
     * The SETTING_REMOTE_STORE_ENABLED constant.
     */
    public static final String SETTING_REMOTE_STORE_ENABLED = "index.remote_store.enabled";
    /**
     * The SETTING_INDEX_APPEND_ONLY_ENABLED constant.
     */
    public static final String SETTING_INDEX_APPEND_ONLY_ENABLED = "index.append_only.enabled";
    /**
     * The SETTING_BULK_ADAPTIVE_SHARD_SELECTION_ENABLED constant.
     */
    public static final String SETTING_BULK_ADAPTIVE_SHARD_SELECTION_ENABLED = "index.bulk.adaptive_shard_selection.enabled";

    /**
     * The SETTING_REMOTE_SEGMENT_STORE_REPOSITORY constant.
     */
    public static final String SETTING_REMOTE_SEGMENT_STORE_REPOSITORY = "index.remote_store.segment.repository";

    /**
     * The SETTING_REMOTE_TRANSLOG_STORE_REPOSITORY constant.
     */
    public static final String SETTING_REMOTE_TRANSLOG_STORE_REPOSITORY = "index.remote_store.translog.repository";

    /**
     * Used to specify if the index data should be persisted in the remote store.
     */
    public static final Setting<Boolean> INDEX_REMOTE_STORE_ENABLED_SETTING = Setting.boolSetting(
        SETTING_REMOTE_STORE_ENABLED,
        false,
        new Setting.Validator<>() {

            @Override
            public void validate(final Boolean value) {}

            @Override
            public void validate(final Boolean value, final Map<Setting<?>, Object> settings) {
                final Object replicationType = settings.get(INDEX_REPLICATION_TYPE_SETTING);
                if (ReplicationType.SEGMENT.equals(replicationType) == false && value) {
                    throw new IllegalArgumentException(
                        "To enable "
                            + INDEX_REMOTE_STORE_ENABLED_SETTING.getKey()
                            + ", "
                            + INDEX_REPLICATION_TYPE_SETTING.getKey()
                            + " should be set to "
                            + ReplicationType.SEGMENT
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = List.of(INDEX_REPLICATION_TYPE_SETTING);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Property.PrivateIndex,
        Property.Dynamic
    );

    /**
     * Used to specify if the index data should be persisted in the remote store.
     */
    public static final Setting<Boolean> INDEX_APPEND_ONLY_ENABLED_SETTING = Setting.boolSetting(
        SETTING_INDEX_APPEND_ONLY_ENABLED,
        false,
        Property.IndexScope,
        Property.Final
    );

    /**
     * The SETTING_REMOTE_STORE_FENCING_ENABLED constant.
     */
    public static final String SETTING_REMOTE_STORE_FENCING_ENABLED = "index.remote_store.fencing.enabled";

    /**
     * Used to enable object-store-backed primary fencing for remote-store-backed indices. When enabled, every
     * translog upload on the acknowledgement path performs a compare-and-swap on a per-shard fence blob in the
     * translog repository, so a stale primary fails itself instead of acknowledging writes that would be lost on
     * failover. Requires the translog repository to support conditional writes.
     * <p>
     * Must not be enabled for an index migrating between document replication and remote store: fencing assumes
     * every writer acknowledges through the remote translog upload path, and a docrep-backed writer during
     * migration never touches the fence, so it could not be fenced by it. Enable only on indices that are
     * remote-store-backed end to end.
     * <p>
     * Not expressible as a validator: the translog repository is derived from node attributes after validation runs,
     * so {@code MetadataCreateIndexService#updateRemoteStoreFencingSetting} enforces it instead.
     */
    public static final Setting<Boolean> INDEX_REMOTE_STORE_FENCING_ENABLED_SETTING = Setting.boolSetting(
        SETTING_REMOTE_STORE_FENCING_ENABLED,
        false,
        Property.IndexScope,
        Property.Final
    );

    /**
     * The SETTING_REMOTE_STORE_AUTO_RESTORE_ENABLED constant.
     */
    public static final String SETTING_REMOTE_STORE_AUTO_RESTORE_ENABLED = "index.remote_store.auto_restore.enabled";

    /**
     * Used to enable automatic restore of a remote-store-backed primary whose last copy was lost with the node that
     * held it. When enabled, the allocator converts a primary it has proven unrecoverable from any live node's local
     * store (the state that otherwise parks at {@code NO_VALID_SHARD_COPY}, RED) into a remote-store recovery on a
     * live node, so the shard goes unassigned &rarr; recovering &rarr; started with no operator action.
     * <p>
     * Requires {@link #INDEX_REMOTE_STORE_FENCING_ENABLED_SETTING}: the trigger fires on the cluster manager's
     * membership view, and the departed primary is typically still alive behind a partition, still able to reach the
     * object store. The fence's strictly-greater-term takeover is what makes acknowledging past the restored copy's
     * restore point impossible; without it the trigger loses acknowledged writes
     * ({@code FenceAutoRestore.tla} refutes the ungated design).
     */
    public static final Setting<Boolean> INDEX_REMOTE_STORE_AUTO_RESTORE_ENABLED_SETTING = Setting.boolSetting(
        SETTING_REMOTE_STORE_AUTO_RESTORE_ENABLED,
        false,
        new Setting.Validator<>() {

            @Override
            public void validate(final Boolean value) {}

            @Override
            public void validate(final Boolean value, final Map<Setting<?>, Object> settings) {
                if (value) {
                    final Boolean fencingEnabled = (Boolean) settings.get(INDEX_REMOTE_STORE_FENCING_ENABLED_SETTING);
                    if (fencingEnabled == null || fencingEnabled == false) {
                        throw new IllegalArgumentException(
                            "Setting "
                                + SETTING_REMOTE_STORE_AUTO_RESTORE_ENABLED
                                + " can only be enabled when "
                                + SETTING_REMOTE_STORE_FENCING_ENABLED
                                + " is enabled: the auto-restore trigger fires on the cluster manager's view of node"
                                + " membership while the departed primary may still be alive, and only the fence"
                                + " prevents it from acknowledging writes the restored copy will never see"
                        );
                    }
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = Collections.singletonList(INDEX_REMOTE_STORE_FENCING_ENABLED_SETTING);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Property.Final
    );

    /**
     * Used to specify if the bulk should use adaptive shard selection to select one shard.
     */
    public static final Setting<Boolean> INDEX_BULK_ADAPTIVE_SHARD_SELECTION_ENABLED = Setting.boolSetting(
        SETTING_BULK_ADAPTIVE_SHARD_SELECTION_ENABLED,
        false,
        Setting.Property.Dynamic,
        Setting.Property.IndexScope
    );

    /**
     * Used to specify remote store repository to use for this index.
     */
    public static final Setting<String> INDEX_REMOTE_SEGMENT_STORE_REPOSITORY_SETTING = Setting.simpleString(
        SETTING_REMOTE_SEGMENT_STORE_REPOSITORY,
        new Setting.Validator<>() {

            @Override
            public void validate(final String value) {}

            @Override
            public void validate(final String value, final Map<Setting<?>, Object> settings) {
                if (value == null || value.isEmpty()) {
                    throw new IllegalArgumentException(
                        "Setting "
                            + INDEX_REMOTE_SEGMENT_STORE_REPOSITORY_SETTING.getKey()
                            + " should be provided with non-empty repository ID"
                    );
                } else {
                    validateRemoteStoreSettingEnabled(settings, INDEX_REMOTE_SEGMENT_STORE_REPOSITORY_SETTING);
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = Collections.singletonList(INDEX_REMOTE_STORE_ENABLED_SETTING);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Property.PrivateIndex,
        Property.Dynamic
    );

    /**
     * Used to specify a custom path prefix for remote store segments. This allows injecting a unique identifier
     * (e.g., writer node ID) into the remote store path to support clusterless configurations where multiple
     * writers may write to the same shard.
     */
    public static final Setting<String> INDEX_REMOTE_STORE_SEGMENT_PATH_PREFIX = Setting.simpleString(
        "index.remote_store.segment.path_prefix",
        "",
        new Setting.Validator<>() {

            @Override
            public void validate(final String value) {}

            @Override
            public void validate(final String value, final Map<Setting<?>, Object> settings) {
                // Only validate if the value is not null and not empty
                if (value != null && !value.trim().isEmpty()) {
                    // Validate that remote store is enabled when this setting is used
                    final Boolean isRemoteSegmentStoreEnabled = (Boolean) settings.get(INDEX_REMOTE_STORE_ENABLED_SETTING);
                    if (isRemoteSegmentStoreEnabled == null || isRemoteSegmentStoreEnabled == false) {
                        throw new IllegalArgumentException(
                            "Setting "
                                + INDEX_REMOTE_STORE_SEGMENT_PATH_PREFIX.getKey()
                                + " can only be set when "
                                + INDEX_REMOTE_STORE_ENABLED_SETTING.getKey()
                                + " is set to true"
                        );
                    }

                    // Validate that the path prefix doesn't contain invalid characters for file paths
                    if (value.contains("/") || value.contains("\\") || value.contains(":")) {
                        throw new IllegalArgumentException(
                            "Setting "
                                + INDEX_REMOTE_STORE_SEGMENT_PATH_PREFIX.getKey()
                                + " cannot contain path separators (/ or \\) or drive specifiers (:)"
                        );
                    }
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = Collections.singletonList(INDEX_REMOTE_STORE_ENABLED_SETTING);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Property.PrivateIndex,
        Property.Dynamic
    );

    private static void validateRemoteStoreSettingEnabled(final Map<Setting<?>, Object> settings, Setting<?> setting) {
        final Boolean isRemoteSegmentStoreEnabled = (Boolean) settings.get(INDEX_REMOTE_STORE_ENABLED_SETTING);
        if (isRemoteSegmentStoreEnabled == false) {
            throw new IllegalArgumentException(
                "Settings "
                    + setting.getKey()
                    + " can only be set/enabled when "
                    + INDEX_REMOTE_STORE_ENABLED_SETTING.getKey()
                    + " is set to true"
            );
        }
    }

    /**
     * The INDEX_REMOTE_TRANSLOG_REPOSITORY_SETTING constant.
     */
    public static final Setting<String> INDEX_REMOTE_TRANSLOG_REPOSITORY_SETTING = Setting.simpleString(
        SETTING_REMOTE_TRANSLOG_STORE_REPOSITORY,
        new Setting.Validator<>() {

            @Override
            public void validate(final String value) {}

            @Override
            public void validate(final String value, final Map<Setting<?>, Object> settings) {
                if (value == null || value.isEmpty()) {
                    throw new IllegalArgumentException(
                        "Setting " + INDEX_REMOTE_TRANSLOG_REPOSITORY_SETTING.getKey() + " should be provided with non-empty repository ID"
                    );
                } else {
                    final Boolean isRemoteTranslogStoreEnabled = (Boolean) settings.get(INDEX_REMOTE_STORE_ENABLED_SETTING);
                    if (isRemoteTranslogStoreEnabled == null || isRemoteTranslogStoreEnabled == false) {
                        throw new IllegalArgumentException(
                            "Settings "
                                + INDEX_REMOTE_TRANSLOG_REPOSITORY_SETTING.getKey()
                                + " can only be set/enabled when "
                                + INDEX_REMOTE_STORE_ENABLED_SETTING.getKey()
                                + " is set to true"
                        );
                    }
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = Collections.singletonList(INDEX_REMOTE_STORE_ENABLED_SETTING);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Property.PrivateIndex,
        Property.Dynamic
    );

    /**
     * The SETTING_AUTO_EXPAND_REPLICAS constant.
     */
    public static final String SETTING_AUTO_EXPAND_REPLICAS = "index.auto_expand_replicas";
    /**
     * The SETTING_AUTO_EXPAND_SEARCH_REPLICAS constant.
     */
    public static final String SETTING_AUTO_EXPAND_SEARCH_REPLICAS = "index.auto_expand_search_replicas";
    /**
     * The INDEX_AUTO_EXPAND_REPLICAS_SETTING constant.
     */
    public static final Setting<AutoExpandReplicas> INDEX_AUTO_EXPAND_REPLICAS_SETTING = AutoExpandReplicas.SETTING;
    /**
     * The INDEX_AUTO_EXPAND_SEARCH_REPLICAS_SETTING constant.
     */
    public static final Setting<AutoExpandSearchReplicas> INDEX_AUTO_EXPAND_SEARCH_REPLICAS_SETTING = AutoExpandSearchReplicas.SETTING;

    /**
     * Blocks the API.
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public enum APIBlock implements Writeable {
        /**
         * The READ_ONLY value.
         */
        READ_ONLY("read_only"),
        /**
         * The READ value.
         */
        READ("read"),
        /**
         * The WRITE value.
         */
        WRITE("write"),
        /**
         * The METADATA value.
         */
        METADATA("metadata"),
        /**
         * The READ_ONLY_ALLOW_DELETE value.
         */
        READ_ONLY_ALLOW_DELETE("read_only_allow_delete"),
        /**
         * The SEARCH_ONLY value.
         */
        SEARCH_ONLY("search_only");

        final String name;
        final String settingName;
        final Setting<Boolean> setting;

        APIBlock(String name) {
            this.name = name;
            this.settingName = "index.blocks." + name;
            this.setting = Setting.boolSetting(settingName, false, Property.Dynamic, Property.IndexScope);
        }

        /**
         * Returns the setting name.
         *
         * @return the setting name
         */
        public String settingName() {
            return settingName;
        }

        /**
         * Returns the setting.
         *
         * @return the setting
         */
        public Setting<Boolean> setting() {
            return setting;
        }

        /**
         * Returns the block.
         *
         * @return the block
         */
        public ClusterBlock getBlock() {
            // not a field: IndexMetadata reads the settings of this enum while it is being initialized
            return switch (this) {
                case READ_ONLY -> INDEX_READ_ONLY_BLOCK;
                case READ -> INDEX_READ_BLOCK;
                case WRITE -> INDEX_WRITE_BLOCK;
                case METADATA -> INDEX_METADATA_BLOCK;
                case READ_ONLY_ALLOW_DELETE -> INDEX_READ_ONLY_ALLOW_DELETE_BLOCK;
                case SEARCH_ONLY -> INDEX_SEARCH_ONLY_BLOCK;
            };
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVInt(ordinal());
        }
    }

    /**
     * The SETTING_READ_ONLY constant.
     */
    public static final String SETTING_READ_ONLY = APIBlock.READ_ONLY.settingName();
    /**
     * The INDEX_READ_ONLY_SETTING constant.
     */
    public static final Setting<Boolean> INDEX_READ_ONLY_SETTING = APIBlock.READ_ONLY.setting();

    /**
     * The SETTING_BLOCKS_READ constant.
     */
    public static final String SETTING_BLOCKS_READ = APIBlock.READ.settingName();
    /**
     * The INDEX_BLOCKS_READ_SETTING constant.
     */
    public static final Setting<Boolean> INDEX_BLOCKS_READ_SETTING = APIBlock.READ.setting();

    /**
     * The SETTING_BLOCKS_WRITE constant.
     */
    public static final String SETTING_BLOCKS_WRITE = APIBlock.WRITE.settingName();
    /**
     * The INDEX_BLOCKS_WRITE_SETTING constant.
     */
    public static final Setting<Boolean> INDEX_BLOCKS_WRITE_SETTING = APIBlock.WRITE.setting();

    /**
     * The SETTING_BLOCKS_METADATA constant.
     */
    public static final String SETTING_BLOCKS_METADATA = APIBlock.METADATA.settingName();
    /**
     * The INDEX_BLOCKS_METADATA_SETTING constant.
     */
    public static final Setting<Boolean> INDEX_BLOCKS_METADATA_SETTING = APIBlock.METADATA.setting();

    /**
     * The SETTING_READ_ONLY_ALLOW_DELETE constant.
     */
    public static final String SETTING_READ_ONLY_ALLOW_DELETE = APIBlock.READ_ONLY_ALLOW_DELETE.settingName();
    /**
     * The INDEX_BLOCKS_READ_ONLY_ALLOW_DELETE_SETTING constant.
     */
    public static final Setting<Boolean> INDEX_BLOCKS_READ_ONLY_ALLOW_DELETE_SETTING = APIBlock.READ_ONLY_ALLOW_DELETE.setting();

    /**
     * The INDEX_BLOCKS_SEARCH_ONLY_SETTING constant.
     */
    public static final Setting<Boolean> INDEX_BLOCKS_SEARCH_ONLY_SETTING = APIBlock.SEARCH_ONLY.setting();

    /**
     * The SETTING_VERSION_CREATED constant.
     */
    public static final String SETTING_VERSION_CREATED = "index.version.created";

    /**
     * The SETTING_INDEX_VERSION_CREATED constant.
     */
    public static final Setting<Version> SETTING_INDEX_VERSION_CREATED = Setting.versionSetting(
        SETTING_VERSION_CREATED,
        Version.V_EMPTY,
        Property.IndexScope,
        Property.PrivateIndex,
        Property.UnmodifiableOnRestore
    );

    /**
     * The SETTING_VERSION_UPGRADED constant.
     */
    public static final String SETTING_VERSION_UPGRADED = "index.version.upgraded";
    /**
     * The SETTING_CREATION_DATE constant.
     */
    public static final String SETTING_CREATION_DATE = "index.creation_date";

    /**
     * The SETTING_INDEX_CREATION_DATE constant.
     */
    public static final Setting<Long> SETTING_INDEX_CREATION_DATE = Setting.longSetting(
        SETTING_CREATION_DATE,
        -1,
        -1,
        Property.IndexScope,
        Property.Final
    );

    /**
     * The INDEX_PRIORITY_SETTING constant.
     */
    public static final Setting<Integer> INDEX_PRIORITY_SETTING = Setting.intSetting(
        "index.priority",
        1,
        0,
        Property.Dynamic,
        Property.IndexScope
    );
    /**
     * The SETTING_INDEX_UUID constant.
     */
    public static final String SETTING_INDEX_UUID = "index.uuid";
    /**
     * The SETTING_HISTORY_UUID constant.
     */
    public static final String SETTING_HISTORY_UUID = "index.history.uuid";
    /**
     * The SETTING_DATA_PATH constant.
     */
    public static final String SETTING_DATA_PATH = "index.data_path";
    /**
     * The INDEX_DATA_PATH_SETTING constant.
     */
    public static final Setting<String> INDEX_DATA_PATH_SETTING = new Setting<>(
        SETTING_DATA_PATH,
        "",
        Function.identity(),
        Property.IndexScope
    );

    /**
     * The INDEX_UUID_NA_VALUE constant.
     */
    public static final String INDEX_UUID_NA_VALUE = Strings.UNKNOWN_UUID_VALUE;

    /**
     * The INDEX_UUID_SETTING constant.
     */
    public static final Setting<String> INDEX_UUID_SETTING = Setting.simpleString(
        SETTING_INDEX_UUID,
        INDEX_UUID_NA_VALUE,
        Property.IndexScope,
        Property.PrivateIndex,
        Property.UnmodifiableOnRestore
    );

    /**
     * The SETTING_INDEX_HISTORY_UUID constant.
     */
    public static final Setting<String> SETTING_INDEX_HISTORY_UUID = Setting.simpleString(
        SETTING_HISTORY_UUID,
        INDEX_UUID_NA_VALUE,
        Property.IndexScope,
        Property.PrivateIndex,
        Property.UnmodifiableOnRestore
    );

    /**
     * The INDEX_ROUTING_REQUIRE_GROUP_PREFIX constant.
     */
    public static final String INDEX_ROUTING_REQUIRE_GROUP_PREFIX = "index.routing.allocation.require";
    /**
     * The INDEX_ROUTING_INCLUDE_GROUP_PREFIX constant.
     */
    public static final String INDEX_ROUTING_INCLUDE_GROUP_PREFIX = "index.routing.allocation.include";
    /**
     * The INDEX_ROUTING_EXCLUDE_GROUP_PREFIX constant.
     */
    public static final String INDEX_ROUTING_EXCLUDE_GROUP_PREFIX = "index.routing.allocation.exclude";
    /**
     * The INDEX_ROUTING_REQUIRE_GROUP_SETTING constant.
     */
    public static final Setting.AffixSetting<String> INDEX_ROUTING_REQUIRE_GROUP_SETTING = Setting.prefixKeySetting(
        INDEX_ROUTING_REQUIRE_GROUP_PREFIX + ".",
        key -> Setting.simpleString(key, value -> IP_VALIDATOR.accept(key, value), Property.Dynamic, Property.IndexScope)
    );
    /**
     * The INDEX_ROUTING_INCLUDE_GROUP_SETTING constant.
     */
    public static final Setting.AffixSetting<String> INDEX_ROUTING_INCLUDE_GROUP_SETTING = Setting.prefixKeySetting(
        INDEX_ROUTING_INCLUDE_GROUP_PREFIX + ".",
        key -> Setting.simpleString(key, value -> IP_VALIDATOR.accept(key, value), Property.Dynamic, Property.IndexScope)
    );
    /**
     * The INDEX_ROUTING_EXCLUDE_GROUP_SETTING constant.
     */
    public static final Setting.AffixSetting<String> INDEX_ROUTING_EXCLUDE_GROUP_SETTING = Setting.prefixKeySetting(
        INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + ".",
        key -> Setting.simpleString(key, value -> IP_VALIDATOR.accept(key, value), Property.Dynamic, Property.IndexScope)
    );
    /**
     * The INDEX_ROUTING_INITIAL_RECOVERY_GROUP_SETTING constant.
     */
    public static final Setting.AffixSetting<String> INDEX_ROUTING_INITIAL_RECOVERY_GROUP_SETTING = Setting.prefixKeySetting(
        "index.routing.allocation.initial_recovery.",
        key -> Setting.simpleString(key)
    );

    /**
     * The number of active shard copies to check for before proceeding with a write operation.
     */
    public static final Setting<ActiveShardCount> SETTING_WAIT_FOR_ACTIVE_SHARDS = new Setting<>(
        "index.write.wait_for_active_shards",
        "1",
        ActiveShardCount::parseString,
        Setting.Property.Dynamic,
        Setting.Property.IndexScope
    );

    /**
     * The SETTING_INDEX_HIDDEN constant.
     */
    public static final String SETTING_INDEX_HIDDEN = "index.hidden";
    /**
     * Whether the index is considered hidden or not. A hidden index will not be resolved in
     * normal wildcard searches unless explicitly allowed
     */
    public static final Setting<Boolean> INDEX_HIDDEN_SETTING = Setting.boolSetting(
        SETTING_INDEX_HIDDEN,
        false,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Used to specify the type for the ingestion index. If not specified, the ingestion source not enabled
     */
    public static final String SETTING_INGESTION_SOURCE_TYPE = "index.ingestion_source.type";
    /**
     * The NONE_INGESTION_SOURCE_TYPE constant.
     */
    public static final String NONE_INGESTION_SOURCE_TYPE = "none";
    /**
     * The INGESTION_SOURCE_TYPE_SETTING constant.
     */
    public static final Setting<String> INGESTION_SOURCE_TYPE_SETTING = Setting.simpleString(
        SETTING_INGESTION_SOURCE_TYPE,
        NONE_INGESTION_SOURCE_TYPE,
        new Setting.Validator<>() {

            @Override
            public void validate(final String value) {
                // TODO: validate this with the registered types in the ingestion source plugin
            }

            @Override
            public void validate(final String value, final Map<Setting<?>, Object> settings) {
                // TODO: validate this with the ingestion source params
            }
        },
        Property.IndexScope
    );

    /**
     * Used to specify initial reset policy for the ingestion pointer. If not specified, default to the latest
     */
    public static final String SETTING_INGESTION_SOURCE_POINTER_INIT_RESET = "index.ingestion_source.pointer.init.reset";
    /**
     * The INGESTION_SOURCE_POINTER_INIT_RESET_SETTING constant.
     */
    public static final Setting<String> INGESTION_SOURCE_POINTER_INIT_RESET_SETTING = Setting.simpleString(
        SETTING_INGESTION_SOURCE_POINTER_INIT_RESET,
        StreamPoller.ResetState.LATEST.name(),
        new Setting.Validator<>() {

            @Override
            public void validate(final String value) {
                if (!isValidResetState(value)) {
                    throw new IllegalArgumentException(
                        "Invalid value for " + SETTING_INGESTION_SOURCE_POINTER_INIT_RESET + " [" + value + "]"
                    );
                }
            }

            @Override
            public void validate(final String value, final Map<Setting<?>, Object> settings) {
                if (isResetState(value)) {
                    // Ensure the reset value setting is provided when resetting consumer position.
                    final String resetValue = (String) settings.get(INGESTION_SOURCE_POINTER_INIT_RESET_VALUE_SETTING);
                    if (resetValue == null || resetValue.isEmpty()) {
                        throw new IllegalArgumentException(
                            "Setting "
                                + INGESTION_SOURCE_POINTER_INIT_RESET_VALUE_SETTING.getKey()
                                + " should be set when resetting consumer position"
                        );
                    }
                }
            }

            private boolean isValidResetState(String value) {
                return StreamPoller.ResetState.LATEST.name().equalsIgnoreCase(value)
                    || StreamPoller.ResetState.EARLIEST.name().equalsIgnoreCase(value)
                    || isResetState(value);
            }

            private boolean isResetState(String value) {
                return StreamPoller.ResetState.RESET_BY_OFFSET.name().equalsIgnoreCase(value)
                    || StreamPoller.ResetState.RESET_BY_TIMESTAMP.name().equalsIgnoreCase(value);
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = Collections.singletonList(INGESTION_SOURCE_POINTER_INIT_RESET_VALUE_SETTING);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Property.Final
    );

    /**
     * Defines the setting for the value to be used when resetting by offset or timestamp.
     */
    public static final String SETTING_INGESTION_SOURCE_POINTER_INIT_RESET_VALUE = "index.ingestion_source.pointer.init.reset.value";
    /**
     * The INGESTION_SOURCE_POINTER_INIT_RESET_VALUE_SETTING constant.
     */
    public static final Setting<String> INGESTION_SOURCE_POINTER_INIT_RESET_VALUE_SETTING = Setting.simpleString(
        SETTING_INGESTION_SOURCE_POINTER_INIT_RESET_VALUE,
        "",
        Property.IndexScope,
        Property.Final
    );

    /**
     * Defines the error strategy for pull-based ingestion.
     */
    public static final String SETTING_INGESTION_SOURCE_ERROR_STRATEGY = "index.ingestion_source.error_strategy";
    /**
     * The INGESTION_SOURCE_ERROR_STRATEGY_SETTING constant.
     */
    public static final Setting<IngestionErrorStrategy.ErrorStrategy> INGESTION_SOURCE_ERROR_STRATEGY_SETTING = new Setting<>(
        SETTING_INGESTION_SOURCE_ERROR_STRATEGY,
        IngestionErrorStrategy.ErrorStrategy.DROP.name(),
        IngestionErrorStrategy.ErrorStrategy::parseFromString,
        (errorStrategy) -> {},
        Property.IndexScope,
        Property.Dynamic
    );

    /**
     * Defines the max poll size per batch for pull-based ingestion.
     */
    public static final String SETTING_INGESTION_SOURCE_MAX_POLL_SIZE = "index.ingestion_source.poll.max_batch_size";
    /**
     * The INGESTION_SOURCE_MAX_POLL_SIZE constant.
     */
    public static final Setting<Long> INGESTION_SOURCE_MAX_POLL_SIZE = Setting.longSetting(
        SETTING_INGESTION_SOURCE_MAX_POLL_SIZE,
        1000,
        0,
        Property.IndexScope,
        Property.Dynamic
    );

    /**
     * Defines the poll timeout for pull-based ingestion in milliseconds.
     */
    public static final String SETTING_INGESTION_SOURCE_POLL_TIMEOUT = "index.ingestion_source.poll.timeout";
    /**
     * The INGESTION_SOURCE_POLL_TIMEOUT constant.
     */
    public static final Setting<Integer> INGESTION_SOURCE_POLL_TIMEOUT = Setting.intSetting(
        SETTING_INGESTION_SOURCE_POLL_TIMEOUT,
        1000,
        0,
        Property.IndexScope,
        Property.Dynamic
    );

    /**
     * Defines the number of processor threads that will write to the lucene index.
     */
    public static final String SETTING_INGESTION_SOURCE_NUM_PROCESSOR_THREADS = "index.ingestion_source.num_processor_threads";
    /**
     * The INGESTION_SOURCE_NUM_PROCESSOR_THREADS_SETTING constant.
     */
    public static final Setting<Integer> INGESTION_SOURCE_NUM_PROCESSOR_THREADS_SETTING = Setting.intSetting(
        SETTING_INGESTION_SOURCE_NUM_PROCESSOR_THREADS,
        1,
        1,
        Setting.Property.IndexScope,
        Setting.Property.Final
    );

    /**
     * Defines the internal blocking queue size that is used to decouple poller and processor in pull-based ingestion.
     */
    public static final String SETTING_INGESTION_SOURCE_INTERNAL_QUEUE_SIZE = "index.ingestion_source.internal_queue_size";
    /**
     * The INGESTION_SOURCE_INTERNAL_QUEUE_SIZE_SETTING constant.
     */
    public static final Setting<Integer> INGESTION_SOURCE_INTERNAL_QUEUE_SIZE_SETTING = Setting.intSetting(
        SETTING_INGESTION_SOURCE_INTERNAL_QUEUE_SIZE,
        100,
        1,
        100000,
        Property.IndexScope,
        Setting.Property.Final
    );

    /**
     * Defines the pointer-based lag update interval for pull-based ingestion.
     * This controls how frequently the lag between the latest available message and the last consumed message is calculated.
     * Setting this to 0 disables pointer-based lag calculation entirely.
     */
    public static final String SETTING_INGESTION_SOURCE_POINTER_BASED_LAG_UPDATE_INTERVAL =
        "index.ingestion_source.pointer_based_lag_update_interval";
    /**
     * The INGESTION_SOURCE_POINTER_BASED_LAG_UPDATE_INTERVAL_SETTING constant.
     */
    public static final Setting<TimeValue> INGESTION_SOURCE_POINTER_BASED_LAG_UPDATE_INTERVAL_SETTING = Setting.positiveTimeSetting(
        SETTING_INGESTION_SOURCE_POINTER_BASED_LAG_UPDATE_INTERVAL,
        new TimeValue(10, TimeUnit.SECONDS),
        Property.IndexScope,
        Property.Final
    );

    /**
     * Defines how the incoming ingestion message payload is mapped to the internal message format.
     */
    public static final String SETTING_INGESTION_SOURCE_MAPPER_TYPE = "index.ingestion_source.mapper_type";
    /**
     * The INGESTION_SOURCE_MAPPER_TYPE_SETTING constant.
     */
    public static final Setting<IngestionMessageMapper.MapperType> INGESTION_SOURCE_MAPPER_TYPE_SETTING = new Setting<>(
        SETTING_INGESTION_SOURCE_MAPPER_TYPE,
        IngestionMessageMapper.MapperType.DEFAULT.getName(),
        IngestionMessageMapper.MapperType::fromString,
        Property.IndexScope,
        Property.Final
    );

    /**
     * Defines the strategy for mapping source stream partitions to OpenSearch shards.
     * "simple" (default): 1:1 mapping where shard N consumes partition N.
     * "modulo": each shard consumes all partitions where partition % numShards == shardId.
     */
    public static final String SETTING_INGESTION_SOURCE_PARTITION_STRATEGY = "index.ingestion_source.source_partition_strategy";
    /**
     * The INGESTION_SOURCE_PARTITION_STRATEGY_SETTING constant.
     */
    public static final Setting<IngestionSource.SourcePartitionStrategy> INGESTION_SOURCE_PARTITION_STRATEGY_SETTING = new Setting<>(
        SETTING_INGESTION_SOURCE_PARTITION_STRATEGY,
        IngestionSource.SourcePartitionStrategy.SIMPLE.getName(),
        IngestionSource.SourcePartitionStrategy::fromString,
        Property.IndexScope,
        Property.Final
    );

    /**
     * Defines if all-active pull-based ingestion is enabled. In this mode, replicas will directly consume from the
     * streaming source and process the updates. In the default document replication mode, this setting must be enabled.
     * This mode is currently not supported with segment replication.
     */
    public static final String SETTING_INGESTION_SOURCE_ALL_ACTIVE_INGESTION = "index.ingestion_source.all_active";
    /**
     * The INGESTION_SOURCE_ALL_ACTIVE_INGESTION_SETTING constant.
     */
    public static final Setting<Boolean> INGESTION_SOURCE_ALL_ACTIVE_INGESTION_SETTING = Setting.boolSetting(
        SETTING_INGESTION_SOURCE_ALL_ACTIVE_INGESTION,
        false,
        new Setting.Validator<>() {

            @Override
            public void validate(final Boolean value) {}

            @Override
            public void validate(final Boolean value, final Map<Setting<?>, Object> settings) {
                final Object replicationType = settings.get(INDEX_REPLICATION_TYPE_SETTING);
                final Object ingestionSourceType = settings.get(INGESTION_SOURCE_TYPE_SETTING);
                boolean isPullBasedIngestionEnabled = NONE_INGESTION_SOURCE_TYPE.equals(ingestionSourceType) == false;

                if (isPullBasedIngestionEnabled && ReplicationType.SEGMENT.equals(replicationType) && value) {
                    throw new IllegalArgumentException(
                        "Replication type "
                            + ReplicationType.SEGMENT
                            + " is not supported in pull-based ingestion when "
                            + INGESTION_SOURCE_ALL_ACTIVE_INGESTION_SETTING.getKey()
                            + " is enabled"
                    );
                }

                if (isPullBasedIngestionEnabled && ReplicationType.DOCUMENT.equals(replicationType) && value == false) {
                    throw new IllegalArgumentException(
                        "Replication type "
                            + ReplicationType.DOCUMENT
                            + " is not supported in pull-based ingestion when "
                            + INGESTION_SOURCE_ALL_ACTIVE_INGESTION_SETTING.getKey()
                            + " is not enabled"
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = List.of(INDEX_REPLICATION_TYPE_SETTING, INGESTION_SOURCE_TYPE_SETTING);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Setting.Property.Final
    );

    /**
     * The INGESTION_SOURCE_PARAMS_SETTING constant.
     */
    public static final Setting.AffixSetting<Object> INGESTION_SOURCE_PARAMS_SETTING = Setting.prefixKeySetting(
        "index.ingestion_source.param.",
        key -> new Setting<>(key, "", (value) -> {
            // TODO: add ingestion source params validation
            return value;
        }, Property.IndexScope, Property.Dynamic)
    );

    /**
     * Prefix setting for mapper-specific options. These settings are passed to the configured mapper type.
     * For example, the {@code field_mapping} mapper type uses {@code id_field}, {@code version_field},
     * and {@code op_type_field} settings.
     */
    public static final Setting.AffixSetting<Object> INGESTION_SOURCE_MAPPER_SETTINGS = Setting.prefixKeySetting(
        "index.ingestion_source.mapper_settings.",
        key -> new Setting<>(key, "", (value) -> {
            return value;
        }, Property.IndexScope, Property.Final)
    );

    /**
     * Setting for the payload decoder type.
     * The built-in decoder is {@code xcontent} (JSON). Plugins may register
     * additional decoder names (e.g. {@code avro}).
     */
    public static final String SETTING_INGESTION_SOURCE_DECODER_TYPE = "index.ingestion_source.decoder_type";
    /**
     * The INGESTION_SOURCE_DECODER_TYPE_SETTING constant.
     */
    public static final Setting<String> INGESTION_SOURCE_DECODER_TYPE_SETTING = Setting.simpleString(
        SETTING_INGESTION_SOURCE_DECODER_TYPE,
        "xcontent", // the built-in decoder's name; the decoder itself is node-side and not carried over
        Property.IndexScope,
        Property.Final
    );

    /**
     * Prefix setting for decoder-specific options. Each decoder factory validates
     * supported and required keys. Example:
     * {@code index.ingestion_source.decoder_settings.schema_registry_url: https://...}
     */
    public static final Setting.AffixSetting<Object> INGESTION_SOURCE_DECODER_SETTINGS = Setting.prefixKeySetting(
        "index.ingestion_source.decoder_settings.",
        key -> new Setting<>(key, "", (value) -> value, Property.IndexScope, Property.Final)
    );

    /**
     * Defines the maximum time to wait for lag to catch up during warmup phase.
     * A value of -1 means warmup is disabled (the default). A value >= 0 enables warmup with that timeout.
     */
    public static final String SETTING_INGESTION_SOURCE_WARMUP_TIMEOUT = "index.ingestion_source.warmup.timeout";
    /**
     * The INGESTION_SOURCE_WARMUP_TIMEOUT_SETTING constant.
     */
    public static final Setting<TimeValue> INGESTION_SOURCE_WARMUP_TIMEOUT_SETTING = Setting.timeSetting(
        SETTING_INGESTION_SOURCE_WARMUP_TIMEOUT,
        TimeValue.timeValueMillis(-1),
        TimeValue.timeValueMillis(-1),
        Property.IndexScope,
        Property.Dynamic
    );

    /**
     * Defines the acceptable pointer-based lag threshold. Warmup completes when lag is at or below this value.
     * A value of 0 means fully caught up (no lag).
     */
    public static final String SETTING_INGESTION_SOURCE_WARMUP_LAG_THRESHOLD = "index.ingestion_source.warmup.lag_threshold";
    /**
     * The INGESTION_SOURCE_WARMUP_LAG_THRESHOLD_SETTING constant.
     */
    public static final Setting<Long> INGESTION_SOURCE_WARMUP_LAG_THRESHOLD_SETTING = Setting.longSetting(
        SETTING_INGESTION_SOURCE_WARMUP_LAG_THRESHOLD,
        100L,
        0L,
        Property.IndexScope,
        Property.Dynamic
    );

    /**
     * an internal index format description, allowing us to find out if this index is upgraded or needs upgrading
     */
    private static final String INDEX_FORMAT = "index.format";
    /**
     * The INDEX_FORMAT_SETTING constant.
     */
    public static final Setting<Integer> INDEX_FORMAT_SETTING = Setting.intSetting(
        INDEX_FORMAT,
        0,
        Setting.Property.IndexScope,
        Setting.Property.Final
    );

    /**
     * The KEY_IN_SYNC_ALLOCATIONS constant.
     */
    public static final String KEY_IN_SYNC_ALLOCATIONS = "in_sync_allocations";
    static final String KEY_VERSION = "version";
    static final String KEY_MAPPING_VERSION = "mapping_version";
    static final String KEY_SETTINGS_VERSION = "settings_version";
    static final String KEY_ALIASES_VERSION = "aliases_version";
    static final String KEY_ROUTING_NUM_SHARDS = "routing_num_shards";
    static final String KEY_SETTINGS = "settings";
    static final String KEY_STATE = "state";
    static final String KEY_MAPPINGS = "mappings";
    static final String KEY_ALIASES = "aliases";
    static final String KEY_ROLLOVER_INFOS = "rollover_info";
    static final String KEY_SYSTEM = "system";
    static final String KEY_SPLIT_SHARDS_METADATA = "split_shards_metadata";
    /**
     * The KEY_PRIMARY_TERMS constant.
     */
    public static final String KEY_PRIMARY_TERMS = "primary_terms";
    /**
     * The KEY_PRIMARY_TERMS_MAP constant.
     */
    public static final String KEY_PRIMARY_TERMS_MAP = "primary_terms_map";
    /**
     * The CONTEXT_KEY constant.
     */
    public static final String CONTEXT_KEY = "context";
    /**
     * The INGESTION_STATUS_KEY constant.
     */
    public static final String INGESTION_STATUS_KEY = "ingestion_status";

    /**
     * Whether the index stores its data through a pluggable data format. Declared here because the
     * node-side index settings class is not carried over.
     */
    /** The maximum number of shards of this index one node may hold. */
    public static final Setting<Integer> INDEX_TOTAL_SHARDS_PER_NODE_SETTING = Setting.intSetting(
        "index.routing.allocation.total_shards_per_node",
        -1,
        -1,
        Property.Dynamic,
        Property.IndexScope
    );

    /** The maximum number of primary shards of this index one node may hold. */
    public static final Setting<Integer> INDEX_TOTAL_PRIMARY_SHARDS_PER_NODE_SETTING = Setting.intSetting(
        "index.routing.allocation.total_primary_shards_per_node",
        -1,
        -1,
        Property.Dynamic,
        Property.IndexScope
    );

    /** The maximum number of shards of this index one remote-capable node may hold. */
    public static final Setting<Integer> INDEX_TOTAL_REMOTE_CAPABLE_SHARDS_PER_NODE_SETTING = Setting.intSetting(
        "index.routing.allocation.total_remote_capable_shards_per_node",
        -1,
        -1,
        Property.Dynamic,
        Property.IndexScope
    );

    /** The maximum number of primary shards of this index one remote-capable node may hold. */
    public static final Setting<Integer> INDEX_TOTAL_REMOTE_CAPABLE_PRIMARY_SHARDS_PER_NODE_SETTING = Setting.intSetting(
        "index.routing.allocation.total_remote_capable_primary_shards_per_node",
        -1,
        -1,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * The PLUGGABLE_DATAFORMAT_ENABLED_SETTING constant.
     */
    public static final Setting<Boolean> PLUGGABLE_DATAFORMAT_ENABLED_SETTING = Setting.boolSetting(
        "index.pluggable.dataformat.enabled",
        false,
        Property.IndexScope,
        Property.Final
    );

    private final int routingNumShards;
    private final int routingFactor;
    private final int routingPartitionSize;

    private final int numberOfShards;
    private final int numberOfReplicas;
    private final int numberOfSearchOnlyReplicas;

    private final Index index;
    private final long version;

    private final long mappingVersion;

    private final long settingsVersion;

    private final long aliasesVersion;

    private final Map<Integer, Long> primaryTermsMap;

    private final State state;

    private final Map<String, AliasMetadata> aliases;

    private final Settings settings;

    private final Map<String, MappingMetadata> mappings;

    private final Map<String, DiffableStringMap> customData;

    private final Map<Integer, Set<String>> inSyncAllocationIds;

    private final transient int totalNumberOfShards;

    private final DiscoveryNodeFilters requireFilters;
    private final DiscoveryNodeFilters includeFilters;
    private final DiscoveryNodeFilters excludeFilters;
    private final DiscoveryNodeFilters initialRecoveryFilters;

    private final Version indexCreatedVersion;
    private final Version indexUpgradedVersion;

    private final ActiveShardCount waitForActiveShards;
    private final Map<String, RolloverInfo> rolloverInfos;
    private final boolean isSystem;
    private final boolean isRemoteSnapshot;

    private final int indexTotalShardsPerNodeLimit;
    private final int indexTotalPrimaryShardsPerNodeLimit;
    private final int indexTotalRemoteCapableShardsPerNodeLimit;
    private final int indexTotalRemoteCapablePrimaryShardsPerNodeLimit;
    private final boolean isAppendOnlyIndex;
    private final boolean bulkAdaptiveShardSelectionEnabled;

    private final Context context;
    private final IngestionStatus ingestionStatus;

    private final SplitShardsMetadata splitShardsMetadata;

    private IndexMetadata(
        final Index index,
        final long version,
        final long mappingVersion,
        final long settingsVersion,
        final long aliasesVersion,
        final State state,
        final int numberOfShards,
        final int numberOfReplicas,
        final int numberOfSearchOnlyReplicas,
        final Settings settings,
        final Map<String, MappingMetadata> mappings,
        final Map<String, AliasMetadata> aliases,
        final Map<String, DiffableStringMap> customData,
        final Map<Integer, Set<String>> inSyncAllocationIds,
        final DiscoveryNodeFilters requireFilters,
        final DiscoveryNodeFilters initialRecoveryFilters,
        final DiscoveryNodeFilters includeFilters,
        final DiscoveryNodeFilters excludeFilters,
        final Version indexCreatedVersion,
        final Version indexUpgradedVersion,
        final int routingNumShards,
        final int routingPartitionSize,
        final ActiveShardCount waitForActiveShards,
        final Map<String, RolloverInfo> rolloverInfos,
        final boolean isSystem,
        final int indexTotalShardsPerNodeLimit,
        final int indexTotalPrimaryShardsPerNodeLimit,
        final int indexTotalRemoteCapableShardsPerNodeLimit,
        final int indexTotalRemoteCapablePrimaryShardsPerNodeLimit,
        boolean isAppendOnlyIndex,
        final Context context,
        final IngestionStatus ingestionStatus,
        final SplitShardsMetadata splitShardsMetadata,
        final Map<Integer, Long> primaryTermsMap
    ) {

        this.index = index;
        this.version = version;
        assert mappingVersion >= 0 : mappingVersion;
        this.mappingVersion = mappingVersion;
        assert settingsVersion >= 0 : settingsVersion;
        this.settingsVersion = settingsVersion;
        assert aliasesVersion >= 0 : aliasesVersion;
        this.aliasesVersion = aliasesVersion;
        assert primaryTermsMap.size() == numberOfShards;
        this.primaryTermsMap = Collections.unmodifiableMap(primaryTermsMap);
        this.state = state;
        this.numberOfShards = numberOfShards;
        this.numberOfReplicas = numberOfReplicas;
        this.numberOfSearchOnlyReplicas = numberOfSearchOnlyReplicas;
        this.totalNumberOfShards = numberOfShards * (numberOfReplicas + numberOfSearchOnlyReplicas + 1);
        this.settings = settings;
        this.mappings = Collections.unmodifiableMap(mappings);
        this.customData = Collections.unmodifiableMap(customData);
        this.aliases = Collections.unmodifiableMap(aliases);
        this.inSyncAllocationIds = Collections.unmodifiableMap(inSyncAllocationIds);
        this.requireFilters = requireFilters;
        this.includeFilters = includeFilters;
        this.excludeFilters = excludeFilters;
        this.initialRecoveryFilters = initialRecoveryFilters;
        this.indexCreatedVersion = indexCreatedVersion;
        this.indexUpgradedVersion = indexUpgradedVersion;
        this.routingNumShards = routingNumShards;
        this.routingFactor = routingNumShards / numberOfShards;
        this.routingPartitionSize = routingPartitionSize;
        this.waitForActiveShards = waitForActiveShards;
        this.rolloverInfos = Collections.unmodifiableMap(rolloverInfos);
        this.isSystem = isSystem;
        this.isRemoteSnapshot = IndexModule.Type.REMOTE_SNAPSHOT.match(this.settings);
        this.indexTotalShardsPerNodeLimit = indexTotalShardsPerNodeLimit;
        this.indexTotalPrimaryShardsPerNodeLimit = indexTotalPrimaryShardsPerNodeLimit;
        this.indexTotalRemoteCapableShardsPerNodeLimit = indexTotalRemoteCapableShardsPerNodeLimit;
        this.indexTotalRemoteCapablePrimaryShardsPerNodeLimit = indexTotalRemoteCapablePrimaryShardsPerNodeLimit;
        this.isAppendOnlyIndex = isAppendOnlyIndex;
        this.bulkAdaptiveShardSelectionEnabled = INDEX_BULK_ADAPTIVE_SHARD_SELECTION_ENABLED.get(settings);
        if (isAppendOnlyIndex == false && bulkAdaptiveShardSelectionEnabled) {
            throw new IllegalArgumentException(
                "index ["
                    + index.getName()
                    + "] is not append-only index, "
                    + "bulk adaptive shard selection is enabled, "
                    + "which is not supported. Please disable bulk adaptive shard selection or set index to append-only index."
            );
        }
        this.context = context;
        this.ingestionStatus = ingestionStatus;
        this.splitShardsMetadata = splitShardsMetadata;
        assert numberOfShards * routingFactor == routingNumShards : routingNumShards + " must be a multiple of " + numberOfShards;
    }

    /**
     * Returns the index.
     *
     * @return the index
     */
    public Index getIndex() {
        return index;
    }

    /**
     * Returns the index UUID.
     *
     * @return the index UUID
     */
    public String getIndexUUID() {
        return index.getUUID();
    }

    /**
     * Returns the version.
     *
     * @return the version
     */
    public long getVersion() {
        return this.version;
    }

    /**
     * Returns the mapping version.
     *
     * @return the mapping version
     */
    public long getMappingVersion() {
        return mappingVersion;
    }

    /**
     * Returns the settings version.
     *
     * @return the settings version
     */
    public long getSettingsVersion() {
        return settingsVersion;
    }

    /**
     * Returns the aliases version.
     *
     * @return the aliases version
     */
    public long getAliasesVersion() {
        return aliasesVersion;
    }

    /**
     * The term of the current selected primary. This is a non-negative number incremented when
     * a primary shard is assigned after a full cluster restart or a replica shard is promoted to a primary.
     * <p>
     * Note: since we increment the term every time a shard is assigned, the term for any operational shard (i.e., a shard
     * that can be indexed into) is larger than 0. See how the cluster-manager applies routing changes.
     *
     * @param shardId the shard identifier
     * @return the primary term
      */
    public long primaryTerm(int shardId) {
        Long pTerm = this.primaryTermsMap.get(shardId);
        if (pTerm == null) {
            throw new IllegalArgumentException("No primary term available for shard " + shardId);
        }
        return pTerm;
    }

    /**
     * Return the {@link Version} on which this index has been created. This
     * information is typically useful for backward compatibility.
     *
     * @return the creation version
     */
    public Version getCreationVersion() {
        return indexCreatedVersion;
    }

    /**
     * Returns the state.
     *
     * @return the state
     */
    public State getState() {
        return this.state;
    }

    /**
     * Returns the number of shards.
     *
     * @return the number of shards
     */
    public int getNumberOfShards() {
        return numberOfShards;
    }

    /**
     * Returns the number of replicas.
     *
     * @return the number of replicas
     */
    public int getNumberOfReplicas() {
        return numberOfReplicas;
    }

    /**
     * Returns the total number of shards.
     *
     * @return the total number of shards
     */
    public int getTotalNumberOfShards() {
        return totalNumberOfShards;
    }

    /**
     * Returns the settings.
     *
     * @return the settings
     */
    public Settings getSettings() {
        return settings;
    }

    /**
     * Returns the aliases.
     *
     * @return the aliases
     */
    public Map<String, AliasMetadata> getAliases() {
        return this.aliases;
    }

    /**
     * Return the concrete mapping for this index or {@code null} if this index has no mappings at all.
     *
     * @return the mapping
     */
    @Nullable
    public MappingMetadata mapping() {
        for (final MappingMetadata cursor : mappings.values()) {
            return cursor;
        }
        return null;
    }

    /**
     * The INDEX_RESIZE_SOURCE_UUID_KEY constant.
     */
    public static final String INDEX_RESIZE_SOURCE_UUID_KEY = "index.resize.source.uuid";
    /**
     * The INDEX_RESIZE_SOURCE_NAME_KEY constant.
     */
    public static final String INDEX_RESIZE_SOURCE_NAME_KEY = "index.resize.source.name";
    /**
     * The INDEX_RESIZE_SOURCE_UUID constant.
     */
    public static final Setting<String> INDEX_RESIZE_SOURCE_UUID = Setting.simpleString(INDEX_RESIZE_SOURCE_UUID_KEY);
    /**
     * The INDEX_RESIZE_SOURCE_NAME constant.
     */
    public static final Setting<String> INDEX_RESIZE_SOURCE_NAME = Setting.simpleString(INDEX_RESIZE_SOURCE_NAME_KEY);

    /**
     * Returns the rollover infos.
     *
     * @return the rollover infos
     */
    public Map<String, RolloverInfo> getRolloverInfos() {
        return rolloverInfos;
    }

    /**
     * Returns the in sync allocation identifiers.
     *
     * @param shardId the shard identifier
     * @return the in sync allocation identifiers
     */
    public Set<String> inSyncAllocationIds(int shardId) {
        assert shardId >= 0 && shardId < numberOfShards;
        return inSyncAllocationIds.get(shardId);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        IndexMetadata that = (IndexMetadata) o;

        if (version != that.version) {
            return false;
        }

        if (!aliases.equals(that.aliases)) {
            return false;
        }
        if (!index.equals(that.index)) {
            return false;
        }
        if (!mappings.equals(that.mappings)) {
            return false;
        }
        if (!settings.equals(that.settings)) {
            return false;
        }
        if (state != that.state) {
            return false;
        }
        if (!customData.equals(that.customData)) {
            return false;
        }
        if (routingNumShards != that.routingNumShards) {
            return false;
        }
        if (routingFactor != that.routingFactor) {
            return false;
        }
        if (!primaryTermsMap.equals(that.primaryTermsMap)) {
            return false;
        }
        if (!inSyncAllocationIds.equals(that.inSyncAllocationIds)) {
            return false;
        }
        if (rolloverInfos.equals(that.rolloverInfos) == false) {
            return false;
        }
        if (isSystem != that.isSystem) {
            return false;
        }
        if (!Objects.equals(context, that.context)) {
            return false;
        }
        if (Objects.equals(ingestionStatus, that.ingestionStatus) == false) {
            return false;
        }
        if (!Objects.equals(splitShardsMetadata, that.splitShardsMetadata)) {
            return false;
        }
        return true;
    }

    @Override
    public int hashCode() {
        int result = index.hashCode();
        result = 31 * result + Long.hashCode(version);
        result = 31 * result + state.hashCode();
        result = 31 * result + aliases.hashCode();
        result = 31 * result + settings.hashCode();
        result = 31 * result + mappings.hashCode();
        result = 31 * result + customData.hashCode();
        result = 31 * result + Long.hashCode(routingFactor);
        result = 31 * result + Long.hashCode(routingNumShards);
        result = 31 * result + primaryTermsMap.hashCode();
        result = 31 * result + inSyncAllocationIds.hashCode();
        result = 31 * result + rolloverInfos.hashCode();
        result = 31 * result + Boolean.hashCode(isSystem);
        result = 31 * result + Objects.hashCode(context);
        result = 31 * result + Objects.hashCode(ingestionStatus);
        result = 31 * result + Objects.hashCode(splitShardsMetadata);
        return result;
    }

    @Override
    public Diff<IndexMetadata> diff(IndexMetadata previousState) {
        return new IndexMetadataDiff(previousState, this);
    }

    /**
     * Reads the diff from.
     *
     * @param in the input to read from
     * @return the diff from
     * @throws IOException if an I/O error occurs
     */
    public static Diff<IndexMetadata> readDiffFrom(StreamInput in) throws IOException {
        return new IndexMetadataDiff(in);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        Builder.toXContent(this, builder, params);
        return builder;
    }

    /**
     * A diff of index metadata.
     *
     * @opensearch.internal
     */
    static class IndexMetadataDiff implements Diff<IndexMetadata> {

        private final String index;
        private final int routingNumShards;
        private final long version;
        private final long mappingVersion;
        private final long settingsVersion;
        private final long aliasesVersion;
        private final State state;
        private final Settings settings;
        private final Diff<Map<String, MappingMetadata>> mappings;
        private final Diff<Map<String, AliasMetadata>> aliases;
        private final Diff<Map<String, DiffableStringMap>> customData;
        private final Diff<Map<Integer, Set<String>>> inSyncAllocationIds;
        private final Diff<Map<String, RolloverInfo>> rolloverInfos;
        private final boolean isSystem;
        private final Context context;
        private final IngestionStatus ingestionStatus;
        private final Diff<SplitShardsMetadata> splitMetadata;
        private final Map<Integer, Long> primaryTermsMap;

        IndexMetadataDiff(IndexMetadata before, IndexMetadata after) {
            index = after.index.getName();
            version = after.version;
            mappingVersion = after.mappingVersion;
            settingsVersion = after.settingsVersion;
            aliasesVersion = after.aliasesVersion;
            routingNumShards = after.routingNumShards;
            state = after.state;
            settings = after.settings;
            mappings = DiffableUtils.diff(before.mappings, after.mappings, DiffableUtils.getStringKeySerializer());
            aliases = DiffableUtils.diff(before.aliases, after.aliases, DiffableUtils.getStringKeySerializer());
            customData = DiffableUtils.diff(before.customData, after.customData, DiffableUtils.getStringKeySerializer());
            inSyncAllocationIds = DiffableUtils.diff(
                before.inSyncAllocationIds,
                after.inSyncAllocationIds,
                DiffableUtils.getVIntKeySerializer(),
                DiffableUtils.StringSetValueSerializer.getInstance()
            );
            rolloverInfos = DiffableUtils.diff(before.rolloverInfos, after.rolloverInfos, DiffableUtils.getStringKeySerializer());
            isSystem = after.isSystem;
            context = after.context;
            ingestionStatus = after.ingestionStatus;
            splitMetadata = after.splitShardsMetadata.diff(before.splitShardsMetadata);
            primaryTermsMap = after.primaryTermsMap;
        }

        private static final DiffableUtils.DiffableValueReader<String, AliasMetadata> ALIAS_METADATA_DIFF_VALUE_READER =
            new DiffableUtils.DiffableValueReader<>(AliasMetadata::new, AliasMetadata::readDiffFrom);
        private static final DiffableUtils.DiffableValueReader<String, MappingMetadata> MAPPING_DIFF_VALUE_READER =
            new DiffableUtils.DiffableValueReader<>(MappingMetadata::new, MappingMetadata::readDiffFrom);
        private static final DiffableUtils.DiffableValueReader<String, DiffableStringMap> CUSTOM_DIFF_VALUE_READER =
            new DiffableUtils.DiffableValueReader<>(DiffableStringMap::readFrom, DiffableStringMap::readDiffFrom);
        private static final DiffableUtils.DiffableValueReader<String, RolloverInfo> ROLLOVER_INFO_DIFF_VALUE_READER =
            new DiffableUtils.DiffableValueReader<>(RolloverInfo::new, RolloverInfo::readDiffFrom);

        IndexMetadataDiff(StreamInput in) throws IOException {
            index = in.readString();
            routingNumShards = in.readInt();
            version = in.readLong();
            mappingVersion = in.readVLong();
            settingsVersion = in.readVLong();
            aliasesVersion = in.readVLong();
            state = State.fromId(in.readByte());
            settings = Settings.readSettingsFromStream(in);
            long[] primaryTerms = null;
            if (in.getVersion().before(Version.V_3_6_0)) {
                primaryTerms = in.readVLongArray();
            }
            mappings = DiffableUtils.readJdkMapDiff(in, DiffableUtils.getStringKeySerializer(), MAPPING_DIFF_VALUE_READER);
            aliases = DiffableUtils.readJdkMapDiff(in, DiffableUtils.getStringKeySerializer(), ALIAS_METADATA_DIFF_VALUE_READER);
            customData = DiffableUtils.readJdkMapDiff(in, DiffableUtils.getStringKeySerializer(), CUSTOM_DIFF_VALUE_READER);
            inSyncAllocationIds = DiffableUtils.readJdkMapDiff(
                in,
                DiffableUtils.getVIntKeySerializer(),
                DiffableUtils.StringSetValueSerializer.getInstance()
            );
            rolloverInfos = DiffableUtils.readJdkMapDiff(in, DiffableUtils.getStringKeySerializer(), ROLLOVER_INFO_DIFF_VALUE_READER);
            isSystem = in.readBoolean();
            if (in.getVersion().onOrAfter(Version.V_2_17_0)) {
                context = in.readOptionalWriteable(Context::new);
            } else {
                context = null;
            }
            if (in.getVersion().onOrAfter(Version.V_3_0_0)) {
                ingestionStatus = in.readOptionalWriteable(IngestionStatus::new);
            } else {
                ingestionStatus = null;
            }

            if (in.getVersion().onOrAfter(Version.V_3_6_0)) {
                splitMetadata = SplitShardsMetadata.readDiffFrom(in);
                primaryTermsMap = in.readMap(StreamInput::readInt, StreamInput::readLong);
            } else {
                assert primaryTerms != null;
                splitMetadata = null;
                Map<Integer, Long> primaryTermsMap = new HashMap<>();
                for (int shardId = 0; shardId < primaryTerms.length; shardId++) {
                    primaryTermsMap.put(shardId, primaryTerms[shardId]);
                }
                this.primaryTermsMap = primaryTermsMap;
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(index);
            out.writeInt(routingNumShards);
            out.writeLong(version);
            out.writeVLong(mappingVersion);
            out.writeVLong(settingsVersion);
            out.writeVLong(aliasesVersion);
            out.writeByte(state.id);
            Settings.writeSettingsToStream(settings, out);
            if (out.getVersion().before(Version.V_3_6_0)) {
                int numShards = INDEX_NUMBER_OF_SHARDS_SETTING.get(settings);
                long[] primaryTermsArray = new long[numShards];
                for (Map.Entry<Integer, Long> entry : primaryTermsMap.entrySet()) {
                    if (entry.getKey() < numShards) {
                        primaryTermsArray[entry.getKey()] = entry.getValue();
                    }
                }
                out.writeVLongArray(primaryTermsArray);
            }
            mappings.writeTo(out);
            aliases.writeTo(out);
            customData.writeTo(out);
            inSyncAllocationIds.writeTo(out);
            rolloverInfos.writeTo(out);
            out.writeBoolean(isSystem);
            if (out.getVersion().onOrAfter(Version.V_2_17_0)) {
                out.writeOptionalWriteable(context);
            }
            if (out.getVersion().onOrAfter(Version.V_3_0_0)) {
                out.writeOptionalWriteable(ingestionStatus);
            }

            if (out.getVersion().onOrAfter(Version.V_3_6_0)) {
                splitMetadata.writeTo(out);
                out.writeMap(primaryTermsMap, StreamOutput::writeInt, StreamOutput::writeLong);
            }
        }

        @Override
        public IndexMetadata apply(IndexMetadata part) {
            Builder builder = builder(index);
            builder.version(version);
            builder.mappingVersion(mappingVersion);
            builder.settingsVersion(settingsVersion);
            builder.aliasesVersion(aliasesVersion);
            builder.setRoutingNumShards(routingNumShards);
            builder.state(state);
            builder.settings(settings);
            builder.primaryTermsMap(primaryTermsMap);
            builder.mappings.putAll(mappings.apply(part.mappings));
            builder.aliases.putAll(aliases.apply(part.aliases));
            builder.customMetadata.putAll(customData.apply(part.customData));
            builder.inSyncAllocationIds.putAll(inSyncAllocationIds.apply(part.inSyncAllocationIds));
            builder.rolloverInfos.putAll(rolloverInfos.apply(part.rolloverInfos));
            builder.system(isSystem);
            builder.context(context);
            builder.ingestionStatus(ingestionStatus);
            if (splitMetadata != null) {
                builder.splitShardsMetadata(splitMetadata.apply(part.splitShardsMetadata));
            }
            // TODO: support ingestion source
            return builder.build();
        }
    }

    /**
     * Reads this instance from the given input.
     *
     * @param in the input to read from
     * @return the from
     * @throws IOException if an I/O error occurs
     */
    public static IndexMetadata readFrom(StreamInput in) throws IOException {
        Builder builder = new Builder(in.readString());
        builder.version(in.readLong());
        builder.mappingVersion(in.readVLong());
        builder.settingsVersion(in.readVLong());
        builder.aliasesVersion(in.readVLong());
        builder.setRoutingNumShards(in.readInt());
        builder.state(State.fromId(in.readByte()));
        builder.settings(readSettingsFromStream(in));
        long[] primaryTerms = null;
        if (in.getVersion().before(Version.V_3_6_0)) {
            primaryTerms = in.readVLongArray();
        }
        int mappingsSize = in.readVInt();
        for (int i = 0; i < mappingsSize; i++) {
            MappingMetadata mappingMd = new MappingMetadata(in);
            builder.putMapping(mappingMd);
        }
        int aliasesSize = in.readVInt();
        for (int i = 0; i < aliasesSize; i++) {
            AliasMetadata aliasMd = new AliasMetadata(in);
            builder.putAlias(aliasMd);
        }
        int customSize = in.readVInt();
        for (int i = 0; i < customSize; i++) {
            String key = in.readString();
            DiffableStringMap custom = DiffableStringMap.readFrom(in);
            builder.putCustom(key, custom);
        }
        int inSyncAllocationIdsSize = in.readVInt();
        for (int i = 0; i < inSyncAllocationIdsSize; i++) {
            int key = in.readVInt();
            Set<String> allocationIds = DiffableUtils.StringSetValueSerializer.getInstance().read(in, key);
            builder.putInSyncAllocationIds(key, allocationIds);
        }
        int rolloverAliasesSize = in.readVInt();
        for (int i = 0; i < rolloverAliasesSize; i++) {
            builder.putRolloverInfo(new RolloverInfo(in));
        }
        builder.system(in.readBoolean());

        if (in.getVersion().onOrAfter(Version.V_2_17_0)) {
            builder.context(in.readOptionalWriteable(Context::new));
        }

        if (in.getVersion().onOrAfter(Version.V_3_0_0)) {
            builder.ingestionStatus(in.readOptionalWriteable(IngestionStatus::new));
        }

        if (in.getVersion().onOrAfter(Version.V_3_6_0)) {
            builder.splitShardsMetadata(new SplitShardsMetadata(in));
            builder.primaryTermsMap(in.readMap(StreamInput::readInt, StreamInput::readLong));
        } else {
            assert primaryTerms != null;
            Map<Integer, Long> primaryTermsMapFromArray = new HashMap<>();
            for (int shardId = 0; shardId < primaryTerms.length; shardId++) {
                primaryTermsMapFromArray.put(shardId, primaryTerms[shardId]);
            }
            builder.primaryTermsMap(primaryTermsMapFromArray);
        }
        return builder.build();
    }

    /**
     * Builds a primaryTerms long array from primaryTermsMap for backward-compatible wire serialization
     * to pre-V_3_6_0 nodes.
     */
    private long[] buildPrimaryTermsArray() {
        long[] terms = new long[numberOfShards];
        for (Map.Entry<Integer, Long> entry : primaryTermsMap.entrySet()) {
            if (entry.getKey() < numberOfShards) {
                terms[entry.getKey()] = entry.getValue();
            }
        }
        return terms;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(index.getName()); // uuid will come as part of settings
        out.writeLong(version);
        out.writeVLong(mappingVersion);
        out.writeVLong(settingsVersion);
        out.writeVLong(aliasesVersion);
        out.writeInt(routingNumShards);
        out.writeByte(state.id());
        writeSettingsToStream(settings, out);
        if (out.getVersion().before(Version.V_3_6_0)) {
            out.writeVLongArray(buildPrimaryTermsArray());
        }
        out.writeVInt(mappings.size());
        for (final MappingMetadata cursor : mappings.values()) {
            cursor.writeTo(out);
        }
        out.writeVInt(aliases.size());
        for (final AliasMetadata cursor : aliases.values()) {
            cursor.writeTo(out);
        }
        out.writeVInt(customData.size());
        for (final Map.Entry<String, DiffableStringMap> cursor : customData.entrySet()) {
            out.writeString(cursor.getKey());
            cursor.getValue().writeTo(out);
        }
        out.writeVInt(inSyncAllocationIds.size());
        for (final Map.Entry<Integer, Set<String>> cursor : inSyncAllocationIds.entrySet()) {
            out.writeVInt(cursor.getKey());
            DiffableUtils.StringSetValueSerializer.getInstance().write(cursor.getValue(), out);
        }
        out.writeVInt(rolloverInfos.size());
        for (final RolloverInfo cursor : rolloverInfos.values()) {
            cursor.writeTo(out);
        }
        out.writeBoolean(isSystem);

        if (out.getVersion().onOrAfter(Version.V_2_17_0)) {
            out.writeOptionalWriteable(context);
        }

        if (out.getVersion().onOrAfter(Version.V_3_0_0)) {
            out.writeOptionalWriteable(ingestionStatus);
        }

        if (out.getVersion().onOrAfter(Version.V_3_6_0)) {
            splitShardsMetadata.writeTo(out);
            out.writeMap(primaryTermsMap, StreamOutput::writeInt, StreamOutput::writeLong);
        }
    }

    @Override
    public void writeVerifiableTo(BufferedChecksumStreamOutput out) throws IOException {
        out.writeString(index.getName()); // uuid will come as part of settings
        out.writeLong(version);
        out.writeVLong(mappingVersion);
        out.writeVLong(settingsVersion);
        out.writeVLong(aliasesVersion);
        out.writeInt(routingNumShards);
        out.writeByte(state.id());
        writeSettingsToStream(settings, out);
        if (out.getVersion().before(Version.V_3_6_0)) {
            out.writeVLongArray(buildPrimaryTermsArray());
        }
        out.writeMapValues(mappings, (stream, val) -> val.writeVerifiableTo((BufferedChecksumStreamOutput) stream));
        out.writeMapValues(aliases, (stream, val) -> val.writeTo(stream));
        out.writeMap(customData, StreamOutput::writeString, (stream, val) -> val.writeTo(stream));
        out.writeMap(
            inSyncAllocationIds,
            StreamOutput::writeVInt,
            (stream, val) -> DiffableUtils.StringSetValueSerializer.getInstance().write(new TreeSet<>(val), stream)
        );
        out.writeMapValues(rolloverInfos, (stream, val) -> val.writeTo(stream));
        out.writeBoolean(isSystem);
        if (out.getVersion().onOrAfter(Version.V_2_17_0)) {
            out.writeOptionalWriteable(context);
        }

        if (out.getVersion().onOrAfter(Version.V_3_6_0)) {
            splitShardsMetadata.writeTo(out);
            out.writeMap(primaryTermsMap, StreamOutput::writeInt, StreamOutput::writeLong);
        }
    }

    @Override
    public String toString() {
        return new StringBuilder().append("IndexMetadata{routingNumShards=")
            .append(routingNumShards)
            .append(", index=")
            .append(index)
            .append(", version=")
            .append(version)
            .append(", state=")
            .append(state)
            .append(", settingsVersion=")
            .append(settingsVersion)
            .append(", mappingVersion=")
            .append(mappingVersion)
            .append(", aliasesVersion=")
            .append(aliasesVersion)
            .append(", primaryTerms=")
            .append(primaryTermsMap)
            .append(", aliases=")
            .append(aliases)
            .append(", settings=")
            .append(settings)
            .append(", mappings=")
            .append(mappings)
            .append(", customData=")
            .append(customData)
            .append(", inSyncAllocationIds=")
            .append(inSyncAllocationIds)
            .append(", rolloverInfos=")
            .append(rolloverInfos)
            .append(", isSystem=")
            .append(isSystem)
            .append(", context=")
            .append(context)
            .append(", ingestionStatus=")
            .append(ingestionStatus)
            .append(", splitShardsMetadata=")
            .append(splitShardsMetadata)
            .append("}")
            .toString();
    }

    /**
     * Returns the system flag.
     *
     * @return the system flag
     */
    public boolean isSystem() {
        return isSystem;
    }

    /**
     * Returns the remote snapshot flag.
     *
     * @return the remote snapshot flag
     */
    public boolean isRemoteSnapshot() {
        return isRemoteSnapshot;
    }

    /**
     * Returns the builder.
     *
     * @param index the index
     * @return the builder
     */
    public static Builder builder(String index) {
        return new Builder(index);
    }

    /**
     * Returns the builder.
     *
     * @param indexMetadata the index metadata
     * @return the builder
     */
    public static Builder builder(IndexMetadata indexMetadata) {
        return new Builder(indexMetadata);
    }

    /**
     * Builder of index metadata.
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public static class Builder {

        private String index;
        private State state = State.OPEN;
        private long version = 1;
        private long mappingVersion = 1;
        private long settingsVersion = 1;
        private long aliasesVersion = 1;
        private Map<Integer, Long> primaryTermsMap = new HashMap<>();
        private Settings settings = Settings.Builder.EMPTY_SETTINGS;
        private final Map<String, MappingMetadata> mappings;
        private final Map<String, AliasMetadata> aliases;
        private final Map<String, DiffableStringMap> customMetadata;
        private final Map<Integer, Set<String>> inSyncAllocationIds;
        private final Map<String, RolloverInfo> rolloverInfos;
        private Integer routingNumShards;
        private boolean isSystem;
        private Context context;
        private IngestionStatus ingestionStatus;
        private SplitShardsMetadata splitShardsMetadata;

        /**
         * Creates a new Builder.
         *
         * @param index the index
         */
        public Builder(String index) {
            this.index = index;
            this.mappings = new HashMap<>();
            this.aliases = new HashMap<>();
            this.customMetadata = new HashMap<>();
            this.inSyncAllocationIds = new HashMap<>();
            this.rolloverInfos = new HashMap<>();
            this.isSystem = false;
        }

        /**
         * Creates a new Builder.
         *
         * @param indexMetadata the index metadata
         */
        public Builder(IndexMetadata indexMetadata) {
            this.index = indexMetadata.getIndex().getName();
            this.state = indexMetadata.state;
            this.version = indexMetadata.version;
            this.mappingVersion = indexMetadata.mappingVersion;
            this.settingsVersion = indexMetadata.settingsVersion;
            this.aliasesVersion = indexMetadata.aliasesVersion;
            this.settings = indexMetadata.getSettings();
            this.primaryTermsMap = new HashMap<>(indexMetadata.primaryTermsMap);
            this.mappings = new HashMap<>(indexMetadata.mappings);
            this.aliases = new HashMap<>(indexMetadata.aliases);
            this.customMetadata = new HashMap<>(indexMetadata.customData);
            this.routingNumShards = indexMetadata.routingNumShards;
            this.inSyncAllocationIds = new HashMap<>(indexMetadata.inSyncAllocationIds);
            this.rolloverInfos = new HashMap<>(indexMetadata.rolloverInfos);
            this.isSystem = indexMetadata.isSystem;
            this.context = indexMetadata.context;
            this.ingestionStatus = indexMetadata.ingestionStatus;
            this.splitShardsMetadata = indexMetadata.splitShardsMetadata;
        }

        /**
         * Sets the number of shards that should be used for routing. This should only be used if the number of shards in
         * an index has changed ie if the index is shrunk.
         *
         * @param routingNumShards the routing num shards
         * @return this instance
         */
        public Builder setRoutingNumShards(int routingNumShards) {
            this.routingNumShards = routingNumShards;
            return this;
        }

        /**
         * Returns number of shards that should be used for routing. By default this method will return the number of shards
         * for this index.
         *
         * @return the routing num shards
         * @see #setRoutingNumShards(int)
         * @see #numberOfShards()
         */
        public int getRoutingNumShards() {
            return routingNumShards == null ? numberOfShards() : routingNumShards;
        }

        /**
         * Returns the number of shards.
         *
         * @return the provided value or -1 if it has not been set.
         */
        public int numberOfShards() {
            return settings.getAsInt(SETTING_NUMBER_OF_SHARDS, -1);
        }

        /**
         * Returns the settings.
         *
         * @param settings the settings
         * @return the settings
         */
        public Builder settings(Settings settings) {
            this.settings = settings;
            return this;
        }

        /**
         * Puts the mapping.
         *
         * @param mappingMd the mapping MD
         * @return this instance
         */
        public Builder putMapping(MappingMetadata mappingMd) {
            mappings.clear();
            if (mappingMd != null) {
                mappings.put(mappingMd.type(), mappingMd);
            }
            return this;
        }

        /**
         * Returns the state.
         *
         * @param state the state
         * @return the state
         */
        public Builder state(State state) {
            this.state = state;
            return this;
        }

        /**
         * Puts the alias.
         *
         * @param aliasMetadata the alias metadata
         * @return this instance
         */
        public Builder putAlias(AliasMetadata aliasMetadata) {
            aliases.put(aliasMetadata.alias(), aliasMetadata);
            return this;
        }

        /**
         * Puts the custom.
         *
         * @param type the type
         * @param customIndexMetadata the custom index metadata
         * @return this instance
         */
        public Builder putCustom(String type, Map<String, String> customIndexMetadata) {
            this.customMetadata.put(type, new DiffableStringMap(customIndexMetadata));
            return this;
        }

        /**
         * Puts the in sync allocation identifiers.
         *
         * @param shardId the shard identifier
         * @param allocationIds the allocation identifiers
         * @return this instance
         */
        public Builder putInSyncAllocationIds(int shardId, Set<String> allocationIds) {
            inSyncAllocationIds.put(shardId, new HashSet<>(allocationIds));
            return this;
        }

        /**
         * Puts the rollover info.
         *
         * @param rolloverInfo the rollover info
         * @return this instance
         */
        public Builder putRolloverInfo(RolloverInfo rolloverInfo) {
            rolloverInfos.put(rolloverInfo.getAlias(), rolloverInfo);
            return this;
        }

        /**
         * Returns the version.
         *
         * @return the version
         */
        public long version() {
            return this.version;
        }

        /**
         * Returns the version.
         *
         * @param version the version
         * @return the version
         */
        public Builder version(long version) {
            this.version = version;
            return this;
        }

        /**
         * Returns the mapping version.
         *
         * @param mappingVersion the mapping version
         * @return the mapping version
         */
        public Builder mappingVersion(final long mappingVersion) {
            this.mappingVersion = mappingVersion;
            return this;
        }

        /**
         * Returns the settings version.
         *
         * @param settingsVersion the settings version
         * @return the settings version
         */
        public Builder settingsVersion(final long settingsVersion) {
            this.settingsVersion = settingsVersion;
            return this;
        }

        /**
         * Returns the aliases version.
         *
         * @param aliasesVersion the aliases version
         * @return the aliases version
         */
        public Builder aliasesVersion(final long aliasesVersion) {
            this.aliasesVersion = aliasesVersion;
            return this;
        }

        /**
         * Sets the primary terms.
         *
         * @param primaryTermsMap the primary term of each shard
         */
        public void primaryTermsMap(Map<Integer, Long> primaryTermsMap) {
            this.primaryTermsMap = new HashMap<>(primaryTermsMap);
        }

        /**
         * Returns the system.
         *
         * @param system the system
         * @return the system
         */
        public Builder system(boolean system) {
            this.isSystem = system;
            return this;
        }

        /**
         * Returns the context.
         *
         * @param context the context
         * @return the context
         */
        public Builder context(Context context) {
            this.context = context;
            return this;
        }

        /**
         * Returns the ingestion status.
         *
         * @param ingestionStatus the ingestion status
         * @return the ingestion status
         */
        public Builder ingestionStatus(IngestionStatus ingestionStatus) {
            this.ingestionStatus = ingestionStatus;
            return this;
        }

        /**
         * Splits the shards metadata.
         *
         * @param splitShardsMetadata the split shards metadata
         * @return this instance
         */
        public Builder splitShardsMetadata(SplitShardsMetadata splitShardsMetadata) {
            this.splitShardsMetadata = splitShardsMetadata;
            return this;
        }

        /**
         * Builds this instance.
         *
         * @return the new instance
         */
        public IndexMetadata build() {
            final Map<String, AliasMetadata> tmpAliases = aliases;
            Settings tmpSettings = settings;

            /*
             * We expect that the metadata has been properly built to set the number of shards and the number of replicas, and do not rely
             * on the default values here. Those must have been set upstream.
             */
            if (INDEX_NUMBER_OF_SHARDS_SETTING.exists(settings) == false) {
                throw new IllegalArgumentException("must specify number of shards for index [" + index + "]");
            }
            final int numberOfShards = INDEX_NUMBER_OF_SHARDS_SETTING.get(settings);

            if (splitShardsMetadata == null) {
                splitShardsMetadata = new SplitShardsMetadata.Builder(numberOfShards).build();
            }

            if (INDEX_NUMBER_OF_REPLICAS_SETTING.exists(settings) == false) {
                throw new IllegalArgumentException("must specify number of replicas for index [" + index + "]");
            }
            final int numberOfReplicas = INDEX_NUMBER_OF_REPLICAS_SETTING.get(settings);
            final int numberOfSearchReplicas = INDEX_NUMBER_OF_SEARCH_REPLICAS_SETTING.get(settings);

            int routingPartitionSize = INDEX_ROUTING_PARTITION_SIZE_SETTING.get(settings);
            if (routingPartitionSize != 1 && routingPartitionSize >= getRoutingNumShards()) {
                throw new IllegalArgumentException(
                    "routing partition size ["
                        + routingPartitionSize
                        + "] should be a positive number"
                        + " less than the number of shards ["
                        + getRoutingNumShards()
                        + "] for ["
                        + index
                        + "]"
                );
            }

            final int numberOfVirtualShards = INDEX_NUMBER_OF_VIRTUAL_SHARDS_SETTING.get(settings);
            if (numberOfVirtualShards != -1) {
                if (numberOfVirtualShards < numberOfShards) {
                    throw new IllegalArgumentException(
                        "number of virtual shards ["
                            + numberOfVirtualShards
                            + "] must be >= number of shards ["
                            + numberOfShards
                            + "] for ["
                            + index
                            + "]"
                    );
                }
                if (numberOfVirtualShards % numberOfShards != 0) {
                    throw new IllegalArgumentException(
                        "number of virtual shards ["
                            + numberOfVirtualShards
                            + "] must be a multiple of number of shards ["
                            + numberOfShards
                            + "] for ["
                            + index
                            + "]"
                    );
                }
            }

            // fill missing slots in inSyncAllocationIds with empty set if needed and make all entries immutable
            final Map<Integer, Set<String>> filledInSyncAllocationIds = new HashMap<>();
            for (int i = 0; i < numberOfShards; i++) {
                if (inSyncAllocationIds.containsKey(i)) {
                    filledInSyncAllocationIds.put(i, Collections.unmodifiableSet(new HashSet<>(inSyncAllocationIds.get(i))));
                } else {
                    filledInSyncAllocationIds.put(i, Collections.emptySet());
                }
            }
            final Map<String, String> requireMap = INDEX_ROUTING_REQUIRE_GROUP_SETTING.getAsMap(settings);
            final DiscoveryNodeFilters requireFilters;
            if (requireMap.isEmpty()) {
                requireFilters = null;
            } else {
                requireFilters = DiscoveryNodeFilters.buildOrUpdateFromKeyValue(null, AND, requireMap);
            }
            Map<String, String> includeMap = INDEX_ROUTING_INCLUDE_GROUP_SETTING.getAsMap(settings);
            final DiscoveryNodeFilters includeFilters;
            if (includeMap.isEmpty()) {
                includeFilters = null;
            } else {
                includeFilters = DiscoveryNodeFilters.buildOrUpdateFromKeyValue(null, OR, includeMap);
            }
            Map<String, String> excludeMap = INDEX_ROUTING_EXCLUDE_GROUP_SETTING.getAsMap(settings);
            final DiscoveryNodeFilters excludeFilters;
            if (excludeMap.isEmpty()) {
                excludeFilters = null;
            } else {
                excludeFilters = DiscoveryNodeFilters.buildOrUpdateFromKeyValue(null, OR, excludeMap);
            }
            Map<String, String> initialRecoveryMap = INDEX_ROUTING_INITIAL_RECOVERY_GROUP_SETTING.getAsMap(settings);
            final DiscoveryNodeFilters initialRecoveryFilters;
            if (initialRecoveryMap.isEmpty()) {
                initialRecoveryFilters = null;
            } else {
                initialRecoveryFilters = DiscoveryNodeFilters.buildOrUpdateFromKeyValue(null, OR, initialRecoveryMap);
            }
            Version indexCreatedVersion = indexCreated(settings);
            Version indexUpgradedVersion = settings.getAsVersion(IndexMetadata.SETTING_VERSION_UPGRADED, indexCreatedVersion);

            if (primaryTermsMap.isEmpty()) {
                for (int i = 0; i < numberOfShards; i++) {
                    primaryTermsMap.put(i, SequenceNumbers.UNASSIGNED_PRIMARY_TERM);
                }
            } else if (primaryTermsMap.size() != numberOfShards) {
                throw new IllegalStateException(
                    "primaryTerms length is ["
                        + primaryTermsMap.size()
                        + "] but should be equal to number of shards ["
                        + numberOfShards()
                        + "]"
                );
            }

            final ActiveShardCount waitForActiveShards = SETTING_WAIT_FOR_ACTIVE_SHARDS.get(settings);
            if (waitForActiveShards.validate(numberOfReplicas) == false) {
                throw new IllegalArgumentException(
                    "invalid "
                        + SETTING_WAIT_FOR_ACTIVE_SHARDS.getKey()
                        + "["
                        + waitForActiveShards
                        + "]: cannot be greater than "
                        + "number of shard copies ["
                        + (numberOfReplicas + 1)
                        + "]"
                );
            }

            final int indexTotalShardsPerNodeLimit = INDEX_TOTAL_SHARDS_PER_NODE_SETTING.get(settings);
            final int indexTotalPrimaryShardsPerNodeLimit = INDEX_TOTAL_PRIMARY_SHARDS_PER_NODE_SETTING.get(
                settings
            );
            final int indexTotalRemoteCapableShardsPerNodeLimit =
                INDEX_TOTAL_REMOTE_CAPABLE_SHARDS_PER_NODE_SETTING.get(settings);
            final int indexTotalRemoteCapablePrimaryShardsPerNodeLimit =
                INDEX_TOTAL_REMOTE_CAPABLE_PRIMARY_SHARDS_PER_NODE_SETTING.get(settings);
            final boolean isAppendOnlyIndex = INDEX_APPEND_ONLY_ENABLED_SETTING.exists(settings)
                ? INDEX_APPEND_ONLY_ENABLED_SETTING.get(settings)
                : PLUGGABLE_DATAFORMAT_ENABLED_SETTING.get(settings);

            final String uuid = settings.get(SETTING_INDEX_UUID, INDEX_UUID_NA_VALUE);

            if (ingestionStatus == null) {
                ingestionStatus = IngestionStatus.getDefaultValue();
            }

            return new IndexMetadata(
                new Index(index, uuid),
                version,
                mappingVersion,
                settingsVersion,
                aliasesVersion,
                state,
                numberOfShards,
                numberOfReplicas,
                numberOfSearchReplicas,
                tmpSettings,
                mappings,
                tmpAliases,
                customMetadata,
                filledInSyncAllocationIds,
                requireFilters,
                initialRecoveryFilters,
                includeFilters,
                excludeFilters,
                indexCreatedVersion,
                indexUpgradedVersion,
                getRoutingNumShards(),
                routingPartitionSize,
                waitForActiveShards,
                rolloverInfos,
                isSystem,
                indexTotalShardsPerNodeLimit,
                indexTotalPrimaryShardsPerNodeLimit,
                indexTotalRemoteCapableShardsPerNodeLimit,
                indexTotalRemoteCapablePrimaryShardsPerNodeLimit,
                isAppendOnlyIndex,
                context,
                ingestionStatus,
                splitShardsMetadata,
                primaryTermsMap
            );
        }

        /**
         * Writes this instance to the given content builder.
         *
         * @param indexMetadata the index metadata
         * @param builder the content builder
         * @param params the serialization parameters
         * @throws IOException if an I/O error occurs
         */
        public static void toXContent(IndexMetadata indexMetadata, XContentBuilder builder, ToXContent.Params params) throws IOException {
            Metadata.XContentContext context = Metadata.XContentContext.valueOf(
                params.param(CONTEXT_MODE_PARAM, Metadata.CONTEXT_MODE_API)
            );

            builder.startObject(indexMetadata.getIndex().getName());

            builder.field(KEY_VERSION, indexMetadata.getVersion());
            builder.field(KEY_MAPPING_VERSION, indexMetadata.getMappingVersion());
            builder.field(KEY_SETTINGS_VERSION, indexMetadata.getSettingsVersion());
            builder.field(KEY_ALIASES_VERSION, indexMetadata.getAliasesVersion());
            builder.field(KEY_ROUTING_NUM_SHARDS, indexMetadata.getRoutingNumShards());

            builder.field(KEY_STATE, indexMetadata.getState().toString().toLowerCase(Locale.ENGLISH));

            boolean binary = params.paramAsBoolean("binary", false);

            builder.startObject(KEY_SETTINGS);
            if (context != Metadata.XContentContext.API) {
                indexMetadata.getSettings().toXContent(builder, new MapParams(Collections.singletonMap("flat_settings", "true")));
            } else {
                indexMetadata.getSettings().toXContent(builder, params);
            }
            builder.endObject();

            if (context != Metadata.XContentContext.API) {
                builder.startArray(KEY_MAPPINGS);
                MappingMetadata mmd = indexMetadata.mapping();
                if (mmd != null) {
                    if (binary) {
                        builder.value(mmd.source().compressed());
                    } else {
                        builder.map(XContentHelper.convertToMap(mmd.source().uncompressed(), true).v2());
                    }
                }
                builder.endArray();
            } else {
                builder.startObject(KEY_MAPPINGS);
                MappingMetadata mmd = indexMetadata.mapping();
                if (mmd != null) {
                    Map<String, Object> mapping = XContentHelper.convertToMap(mmd.source().uncompressed(), false).v2();
                    if (mapping.size() == 1 && mapping.containsKey(mmd.type())) {
                        // the type name is the root value, reduce it
                        mapping = (Map<String, Object>) mapping.get(mmd.type());
                    }
                    builder.field(mmd.type());
                    builder.map(mapping);
                }
                builder.endObject();
            }

            for (final Map.Entry<String, DiffableStringMap> cursor : indexMetadata.customData.entrySet()) {
                builder.field(cursor.getKey());
                builder.map(cursor.getValue());
            }

            if (context != Metadata.XContentContext.API) {
                builder.startObject(KEY_ALIASES);
                for (final AliasMetadata cursor : indexMetadata.getAliases().values()) {
                    AliasMetadata.Builder.toXContent(cursor, builder, params);
                }
                builder.endObject();

                builder.startArray(KEY_PRIMARY_TERMS);
                for (int i = 0; i < indexMetadata.getNumberOfShards(); i++) {
                    builder.value(indexMetadata.primaryTerm(i));
                }
                builder.endArray();
            } else {
                builder.startArray(KEY_ALIASES);
                for (final String cursor : indexMetadata.getAliases().keySet()) {
                    builder.value(cursor);
                }
                builder.endArray();

                builder.startObject(IndexMetadata.KEY_PRIMARY_TERMS);
                for (int shard = 0; shard < indexMetadata.getNumberOfShards(); shard++) {
                    builder.field(Integer.toString(shard), indexMetadata.primaryTerm(shard));
                }
                builder.endObject();
            }

            builder.startObject(KEY_PRIMARY_TERMS_MAP);
            for (final Map.Entry<Integer, Long> cursor : indexMetadata.primaryTermsMap.entrySet()) {
                builder.field(String.valueOf(cursor.getKey()), cursor.getValue());
            }
            builder.endObject();

            builder.startObject(KEY_IN_SYNC_ALLOCATIONS);
            for (final Map.Entry<Integer, Set<String>> cursor : indexMetadata.inSyncAllocationIds.entrySet()) {
                builder.startArray(String.valueOf(cursor.getKey()));
                for (String allocationId : cursor.getValue()) {
                    builder.value(allocationId);
                }
                builder.endArray();
            }
            builder.endObject();

            builder.startObject(KEY_ROLLOVER_INFOS);
            for (final RolloverInfo cursor : indexMetadata.getRolloverInfos().values()) {
                cursor.toXContent(builder, params);
            }
            builder.endObject();
            builder.field(KEY_SYSTEM, indexMetadata.isSystem);

            if (indexMetadata.context != null) {
                builder.field(CONTEXT_KEY);
                indexMetadata.context.toXContent(builder, params);
            }

            if (indexMetadata.getCreationVersion().onOrAfter(Version.V_3_3_0) && indexMetadata.ingestionStatus != null) {
                // ingestionStatus field is introduced from OS 3.x. But this field is included in XContent serialization only from OS 3.3
                // onwards.
                builder.field(INGESTION_STATUS_KEY);
                indexMetadata.ingestionStatus.toXContent(builder, params);
            }

            if (indexMetadata.splitShardsMetadata != null) {
                builder.startObject(KEY_SPLIT_SHARDS_METADATA);
                indexMetadata.splitShardsMetadata.toXContent(builder, params);
                builder.endObject();
            }

            builder.endObject();
        }
    }

    private static final ToXContent.Params FORMAT_PARAMS;

    static {
        Map<String, String> params = new HashMap<>(2);
        params.put("binary", "true");
        params.put(Metadata.CONTEXT_MODE_PARAM, Metadata.CONTEXT_MODE_GATEWAY);
        FORMAT_PARAMS = new MapParams(params);
    }

    /**
     * Return the version the index was created from the provided index settings
     * <p>
     * This looks for the presence of the {@link Version} object with key {@link IndexMetadata#SETTING_VERSION_CREATED}
     *
     * @param indexSettings the index settings
     * @return this instance
     */
    public static Version indexCreated(final Settings indexSettings) {
        final Version indexVersion;
        try {
            indexVersion = SETTING_INDEX_VERSION_CREATED.get(indexSettings);
        } catch (Version.UnsupportedVersionException e) {
            final String message = String.format(
                Locale.ROOT,
                "index with UUID [%s] created on version [%s] is not supported by version [%s]",
                indexSettings.get(IndexMetadata.SETTING_INDEX_UUID),
                e.getVersionString(),
                Version.CURRENT.toString()
            );
            throw new IllegalArgumentException(message, e);
        }
        if (indexVersion.equals(Version.V_EMPTY)) {
            final String message = String.format(
                Locale.ROOT,
                "[%s] is not present in the index settings for index with UUID [%s]",
                SETTING_INDEX_VERSION_CREATED.getKey(),
                indexSettings.get(IndexMetadata.SETTING_INDEX_UUID)
            );
            throw new IllegalStateException(message);
        }
        return indexVersion;
    }

    /**
     * Returns the number of shards that should be used for routing. This basically defines the hash space we use in
     * {@code org.codelibs.fesen.opensearch.cluster.routing.OperationRouting#generateShardId(IndexMetadata, String, String)} to route documents
     * to shards based on their ID or their specific routing value. The default value is {@link #getNumberOfShards()}. This value only
     * changes if and index is shrunk.
     *
     * @return the routing num shards
     */
    public int getRoutingNumShards() {
        return routingNumShards;
    }

    /**
     * Returns the routing factor for and shrunk index with the given number of target shards.
     * This factor is used in the hash function in
     * {@code org.codelibs.fesen.opensearch.cluster.routing.OperationRouting#generateShardId(IndexMetadata, String, String)} to guarantee consistent
     * hashing / routing of documents even if the number of shards changed (ie. a shrunk index).
     *
     * @param sourceNumberOfShards the total number of shards in the source index
     * @param targetNumberOfShards the total number of shards in the target index
     * @return the routing factor for and shrunk index with the given number of target shards.
     * @throws IllegalArgumentException if the number of source shards is less than the number of target shards or if the source shards
     *                                  are not divisible by the number of target shards.
     */
    public static int getRoutingFactor(int sourceNumberOfShards, int targetNumberOfShards) {
        final int factor;
        if (sourceNumberOfShards < targetNumberOfShards) { // split
            factor = targetNumberOfShards / sourceNumberOfShards;
            if (factor * sourceNumberOfShards != targetNumberOfShards || factor <= 1) {
                throw new IllegalArgumentException(
                    "the number of source shards [" + sourceNumberOfShards + "] must be a " + "factor of [" + targetNumberOfShards + "]"
                );
            }
        } else if (sourceNumberOfShards > targetNumberOfShards) { // shrink
            factor = sourceNumberOfShards / targetNumberOfShards;
            if (factor * targetNumberOfShards != sourceNumberOfShards || factor <= 1) {
                throw new IllegalArgumentException(
                    "the number of source shards [" + sourceNumberOfShards + "] must be a " + "multiple of [" + targetNumberOfShards + "]"
                );
            }
        } else {
            factor = 1;
        }
        return factor;
    }

    /**
     * Parses the number from the rolled over index name. It also supports the date-math format (ie. index name is wrapped in &lt; and &gt;)
     * E.g.
     * - For ".ds-logs-000002" it will return 2
     * - For "&lt;logs-{now/d}-3&gt;" it'll return 3
     *
     * @param indexName the index name
     * @return this instance
     * @throws IllegalArgumentException if the index doesn't contain a "-" separator or if the last token after the separator is not a
     *                                  number
     */
    public static int parseIndexNameCounter(String indexName) {
        int numberIndex = indexName.lastIndexOf("-");
        if (numberIndex == -1) {
            throw new IllegalArgumentException("no - separator found in index name [" + indexName + "]");
        }
        try {
            return Integer.parseInt(
                indexName.substring(numberIndex + 1, indexName.endsWith(">") ? indexName.length() - 1 : indexName.length())
            );
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("unable to parse the index name [" + indexName + "] to extract the counter", e);
        }
    }
}
