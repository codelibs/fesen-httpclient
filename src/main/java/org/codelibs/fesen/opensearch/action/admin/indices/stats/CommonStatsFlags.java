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

package org.codelibs.fesen.opensearch.action.admin.indices.stats;

import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.common.cache.CacheType;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.Writeable;

import java.io.IOException;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

/**
 * Common Stats Flags for OpenSearch
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class CommonStatsFlags implements Writeable, Cloneable {

    /**
     * The ALL constant.
     */
    public static final CommonStatsFlags ALL = new CommonStatsFlags().all();
    /**
     * The NONE constant.
     */
    public static final CommonStatsFlags NONE = new CommonStatsFlags().clear();

    private EnumSet<Flag> flags = EnumSet.allOf(Flag.class);
    private String[] groups = null;
    private String[] fieldDataFields = null;
    private String[] completionDataFields = null;
    private boolean includeSegmentFileSizes = false;
    private boolean includeUnloadedSegments = false;
    private boolean includeAllShardIndexingPressureTrackers = false;
    private boolean includeOnlyTopIndexingPressureMetrics = false;
    // Used for metric CACHE_STATS, to determine which caches to report stats for
    private EnumSet<CacheType> includeCaches = EnumSet.noneOf(CacheType.class);
    private String[] levels = new String[0];
    private boolean includeIndicesStatsByLevel = false;

    /**
     * Creates a new CommonStatsFlags.
     *
     * @param flags flags to set. If no flags are supplied, default flags will be set.
     */
    public CommonStatsFlags(Flag... flags) {
        if (flags.length > 0) {
            clear();
            Collections.addAll(this.flags, flags);
        }
    }

    /**
     * Creates a new CommonStatsFlags by reading it from the given input.
     *
     * @param in the input to read from
     * @throws IOException if an I/O error occurs
     */
    public CommonStatsFlags(StreamInput in) throws IOException {
        final long longFlags = in.readLong();
        flags.clear();
        for (Flag flag : Flag.values()) {
            if ((longFlags & (1 << flag.getIndex())) != 0) {
                flags.add(flag);
            }
        }
        if (in.getVersion().before(Version.V_2_0_0)) {
            in.readStringArray();
        }
        groups = in.readStringArray();
        fieldDataFields = in.readStringArray();
        completionDataFields = in.readStringArray();
        includeSegmentFileSizes = in.readBoolean();
        includeUnloadedSegments = in.readBoolean();
        includeAllShardIndexingPressureTrackers = in.readBoolean();
        includeOnlyTopIndexingPressureMetrics = in.readBoolean();
        if (in.getVersion().onOrAfter(Version.V_2_14_0)) {
            includeCaches = in.readEnumSet(CacheType.class);
            levels = in.readStringArray();
        }
        if (in.getVersion().onOrAfter(Version.V_2_17_0)) {
            includeIndicesStatsByLevel = in.readBoolean();
        }
    }

    /**
     * Returns the levels.
     *
     * @return the levels
     */
    public String[] getLevels() {
        return levels;
    }

    /**
     * Sets specific search group stats to retrieve the stats for. Mainly affects search
     * when enabled.
     *
     * @param groups the groups
     * @return this instance
     */
    public CommonStatsFlags groups(String... groups) {
        this.groups = groups;
        return this;
    }

    /**
     * Sets specific search group stats to retrieve the stats for. Mainly affects search
     * when enabled.
     *
     * @param fieldDataFields the field data fields
     * @return this instance
     */
    public CommonStatsFlags fieldDataFields(String... fieldDataFields) {
        this.fieldDataFields = fieldDataFields;
        return this;
    }

    /**
     * Sets the completion data fields.
     *
     * @param completionDataFields the completion data fields
     * @return the value
     */
    public CommonStatsFlags completionDataFields(String... completionDataFields) {
        this.completionDataFields = completionDataFields;
        return this;
    }

    /**
     * Sets the include segment file sizes.
     *
     * @param includeSegmentFileSizes the include segment file sizes
     * @return the value
     */
    public CommonStatsFlags includeSegmentFileSizes(boolean includeSegmentFileSizes) {
        this.includeSegmentFileSizes = includeSegmentFileSizes;
        return this;
    }

    /**
     * Sets the include unloaded segments.
     *
     * @param includeUnloadedSegments the include unloaded segments
     * @return the value
     */
    public CommonStatsFlags includeUnloadedSegments(boolean includeUnloadedSegments) {
        this.includeUnloadedSegments = includeUnloadedSegments;
        return this;
    }

    /**
     * Sets the include all shard indexing pressure trackers.
     *
     * @param includeAllShardPressureTrackers the include all shard pressure trackers
     * @return the value
     */
    public CommonStatsFlags includeAllShardIndexingPressureTrackers(boolean includeAllShardPressureTrackers) {
        this.includeAllShardIndexingPressureTrackers = includeAllShardPressureTrackers;
        return this;
    }

    /**
     * Sets the include only top indexing pressure metrics.
     *
     * @param includeOnlyTopIndexingPressureMetrics the include only top indexing pressure metrics
     * @return the value
     */
    public CommonStatsFlags includeOnlyTopIndexingPressureMetrics(boolean includeOnlyTopIndexingPressureMetrics) {
        this.includeOnlyTopIndexingPressureMetrics = includeOnlyTopIndexingPressureMetrics;
        return this;
    }

    /**
     * Sets the include cache type.
     *
     * @param cacheType the cache type
     * @return the value
     */
    public CommonStatsFlags includeCacheType(CacheType cacheType) {
        includeCaches.add(cacheType);
        return this;
    }

    /**
     * Returns the include all cache types.
     *
     * @return the value
     */
    public CommonStatsFlags includeAllCacheTypes() {
        includeCaches = EnumSet.allOf(CacheType.class);
        return this;
    }

    /**
     * Sets the levels.
     *
     * @param inputLevels the input levels
     * @return the value
     */
    public CommonStatsFlags setLevels(String[] inputLevels) {
        levels = inputLevels;
        return this;
    }

    /**
     * Returns the include all shard indexing pressure trackers.
     *
     * @return the value
     */
    public boolean includeAllShardIndexingPressureTrackers() {
        return this.includeAllShardIndexingPressureTrackers;
    }

    /**
     * Returns the include only top indexing pressure metrics.
     *
     * @return the value
     */
    public boolean includeOnlyTopIndexingPressureMetrics() {
        return this.includeOnlyTopIndexingPressureMetrics;
    }

    /**
     * Sets the include indices stats by level.
     *
     * @param includeIndicesStatsByLevel the include indices stats by level
     */
    public void setIncludeIndicesStatsByLevel(boolean includeIndicesStatsByLevel) {
        this.includeIndicesStatsByLevel = includeIndicesStatsByLevel;
    }

    /**
     * Returns the include indices stats by level.
     *
     * @return the include indices stats by level
     */
    public boolean getIncludeIndicesStatsByLevel() {
        return this.includeIndicesStatsByLevel;
    }


    @Override
    public void writeTo(StreamOutput out) throws IOException {
        long longFlags = 0;
        for (Flag flag : flags) {
            longFlags |= (1 << flag.getIndex());
        }
        out.writeLong(longFlags);

        if (out.getVersion().before(Version.V_2_0_0)) {
            out.writeStringArrayNullable(Strings.EMPTY_ARRAY);
        }
        out.writeStringArrayNullable(groups);
        out.writeStringArrayNullable(fieldDataFields);
        out.writeStringArrayNullable(completionDataFields);
        out.writeBoolean(includeSegmentFileSizes);
        out.writeBoolean(includeUnloadedSegments);
        out.writeBoolean(includeAllShardIndexingPressureTrackers);
        out.writeBoolean(includeOnlyTopIndexingPressureMetrics);
        if (out.getVersion().onOrAfter(Version.V_2_14_0)) {
            out.writeEnumSet(includeCaches);
            out.writeStringArrayNullable(levels);
        }
        if (out.getVersion().onOrAfter(Version.V_2_17_0)) {
            out.writeBoolean(includeIndicesStatsByLevel);
        }
    }

    /**
     * Sets all flags to return all stats.
     *
     * @return the all
     */
    public CommonStatsFlags all() {
        flags = EnumSet.allOf(Flag.class);
        groups = null;
        fieldDataFields = null;
        completionDataFields = null;
        includeSegmentFileSizes = false;
        includeUnloadedSegments = false;
        includeAllShardIndexingPressureTrackers = false;
        includeOnlyTopIndexingPressureMetrics = false;
        includeCaches = EnumSet.allOf(CacheType.class);
        levels = new String[0];
        return this;
    }

    /**
     * Clears all stats.
     *
     * @return this instance
     */
    public CommonStatsFlags clear() {
        flags = EnumSet.noneOf(Flag.class);
        groups = null;
        fieldDataFields = null;
        completionDataFields = null;
        includeSegmentFileSizes = false;
        includeUnloadedSegments = false;
        includeAllShardIndexingPressureTrackers = false;
        includeOnlyTopIndexingPressureMetrics = false;
        includeCaches = EnumSet.noneOf(CacheType.class);
        levels = new String[0];
        return this;
    }

    /**
     * Returns the any set.
     *
     * @return the any set
     */
    public boolean anySet() {
        return !flags.isEmpty();
    }

    /**
     * Returns the flags.
     *
     * @return the flags
     */
    public Flag[] getFlags() {
        return flags.toArray(new Flag[0]);
    }

    /**
     * Returns the include caches.
     *
     * @return the include caches
     */
    public Set<CacheType> getIncludeCaches() {
        return includeCaches;
    }

    /**
     * Returns the groups.
     *
     * @return the groups
     */
    public String[] groups() {
        return this.groups;
    }

    /**
     * Returns the field data fields.
     *
     * @return the field data fields
     */
    public String[] fieldDataFields() {
        return this.fieldDataFields;
    }

    /**
     * Returns the completion data fields.
     *
     * @return the completion data fields
     */
    public String[] completionDataFields() {
        return this.completionDataFields;
    }

    /**
     * Includes the unloaded segments.
     *
     * @return this instance
     */
    public boolean includeUnloadedSegments() {
        return this.includeUnloadedSegments;
    }

    /**
     * Includes the segment file sizes.
     *
     * @return this instance
     */
    public boolean includeSegmentFileSizes() {
        return this.includeSegmentFileSizes;
    }

    /**
     * Returns the set flag.
     *
     * @param flag the flag
     * @return the set flag
     */
    public boolean isSet(Flag flag) {
        return flags.contains(flag);
    }

    /**
     * Sets or clears a flag.
     *
     * @param flag the flag
     * @param add true to set the flag, false to clear it
     * @return this instance
     */
    public CommonStatsFlags set(Flag flag, boolean add) {
        if (add) {
            flags.add(flag);
        } else {
            flags.remove(flag);
        }
        return this;
    }

    @Override
    public CommonStatsFlags clone() {
        try {
            CommonStatsFlags cloned = (CommonStatsFlags) super.clone();
            cloned.flags = flags.clone();
            return cloned;
        } catch (CloneNotSupportedException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * The flags.
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public enum Flag {
        /**
         * The Store value.
         */
        Store("store", 0),
        /**
         * The Indexing value.
         */
        Indexing("indexing", 1),
        /**
         * The Get value.
         */
        Get("get", 2),
        /**
         * The Search value.
         */
        Search("search", 3),
        /**
         * The Merge value.
         */
        Merge("merge", 4),
        /**
         * The Flush value.
         */
        Flush("flush", 5),
        /**
         * The Refresh value.
         */
        Refresh("refresh", 6),
        /**
         * The QueryCache value.
         */
        QueryCache("query_cache", 7),
        /**
         * The FieldData value.
         */
        FieldData("fielddata", 8),
        /**
         * The Docs value.
         */
        Docs("docs", 9),
        /**
         * The Warmer value.
         */
        Warmer("warmer", 10),
        /**
         * The Completion value.
         */
        Completion("completion", 11),
        /**
         * The Segments value.
         */
        Segments("segments", 12),
        /**
         * The Translog value.
         */
        Translog("translog", 13),
        // 14 was previously used for Suggest
        /**
         * The RequestCache value.
         */
        RequestCache("request_cache", 15),
        /**
         * The Recovery value.
         */
        Recovery("recovery", 16);

        private final String restName;
        private final int index;

        Flag(final String restName, final int index) {
            this.restName = restName;
            this.index = index;
        }

        /**
         * Returns the rest name.
         *
         * @return the rest name
         */
        public String getRestName() {
            return restName;
        }

        private int getIndex() {
            return index;
        }

    }
}
