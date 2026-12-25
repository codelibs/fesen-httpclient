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

import org.codelibs.fesen.opensearch.action.support.broadcast.BroadcastRequest;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;

import java.io.IOException;

/**
 * A request to get indices level stats. Allow to enable different stats to be returned.
 * <p>
 * By default, all statistics are enabled.
 * <p>
 * All the stats to be returned can be cleared using {@code #clear()}, at which point, specific
 * stats can be enabled.
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class IndicesStatsRequest extends BroadcastRequest<IndicesStatsRequest> {

    private CommonStatsFlags flags = new CommonStatsFlags();

    /**
     * Creates a new IndicesStatsRequest.
     */
    public IndicesStatsRequest() {
        super((String[]) null);
    }

    /**
     * Sets all flags to return all stats.
     *
     * @return this instance
     */
    public IndicesStatsRequest all() {
        flags.all();
        return this;
    }

    /**
     * Clears all stats.
     *
     * @return this instance
     */
    public IndicesStatsRequest clear() {
        flags.clear();
        return this;
    }

    /**
     * Sets the underlying stats flags.
     *
     * @param flags the flags
     * @return this instance
     */
    public IndicesStatsRequest flags(CommonStatsFlags flags) {
        this.flags = flags;
        return this;
    }

    /**
     * Sets specific search group stats to retrieve the stats for. Mainly affects search
     * when enabled.
     *
     * @param groups the groups
     * @return this instance
     */
    public IndicesStatsRequest groups(String... groups) {
        flags.groups(groups);
        return this;
    }

    /**
     * Returns the groups.
     *
     * @return the value
     */
    public String[] groups() {
        return this.flags.groups();
    }

    /**
     * Sets the docs.
     *
     * @param docs the docs
     * @return the value
     */
    public IndicesStatsRequest docs(boolean docs) {
        flags.set(CommonStatsFlags.Flag.Docs, docs);
        return this;
    }

    /**
     * Returns the docs.
     *
     * @return the value
     */
    public boolean docs() {
        return flags.isSet(CommonStatsFlags.Flag.Docs);
    }

    /**
     * Sets the store.
     *
     * @param store the store
     * @return the value
     */
    public IndicesStatsRequest store(boolean store) {
        flags.set(CommonStatsFlags.Flag.Store, store);
        return this;
    }

    /**
     * Returns the store.
     *
     * @return the value
     */
    public boolean store() {
        return flags.isSet(CommonStatsFlags.Flag.Store);
    }

    /**
     * Sets the indexing.
     *
     * @param indexing the indexing
     * @return the value
     */
    public IndicesStatsRequest indexing(boolean indexing) {
        flags.set(CommonStatsFlags.Flag.Indexing, indexing);

        return this;
    }

    /**
     * Returns the indexing.
     *
     * @return the value
     */
    public boolean indexing() {
        return flags.isSet(CommonStatsFlags.Flag.Indexing);
    }

    /**
     * Sets the get.
     *
     * @param get the get
     * @return the value
     */
    public IndicesStatsRequest get(boolean get) {
        flags.set(CommonStatsFlags.Flag.Get, get);
        return this;
    }

    /**
     * Returns the get.
     *
     * @return the value
     */
    public boolean get() {
        return flags.isSet(CommonStatsFlags.Flag.Get);
    }

    /**
     * Sets the search.
     *
     * @param search the search
     * @return the value
     */
    public IndicesStatsRequest search(boolean search) {
        flags.set(CommonStatsFlags.Flag.Search, search);
        return this;
    }

    /**
     * Returns the search.
     *
     * @return the value
     */
    public boolean search() {
        return flags.isSet(CommonStatsFlags.Flag.Search);
    }

    /**
     * Sets the merge.
     *
     * @param merge the merge
     * @return the value
     */
    public IndicesStatsRequest merge(boolean merge) {
        flags.set(CommonStatsFlags.Flag.Merge, merge);
        return this;
    }

    /**
     * Returns the merge.
     *
     * @return the value
     */
    public boolean merge() {
        return flags.isSet(CommonStatsFlags.Flag.Merge);
    }

    /**
     * Sets the refresh.
     *
     * @param refresh the refresh
     * @return the value
     */
    public IndicesStatsRequest refresh(boolean refresh) {
        flags.set(CommonStatsFlags.Flag.Refresh, refresh);
        return this;
    }

    /**
     * Returns the refresh.
     *
     * @return the value
     */
    public boolean refresh() {
        return flags.isSet(CommonStatsFlags.Flag.Refresh);
    }

    /**
     * Sets the flush.
     *
     * @param flush the flush
     * @return the value
     */
    public IndicesStatsRequest flush(boolean flush) {
        flags.set(CommonStatsFlags.Flag.Flush, flush);
        return this;
    }

    /**
     * Returns the flush.
     *
     * @return the value
     */
    public boolean flush() {
        return flags.isSet(CommonStatsFlags.Flag.Flush);
    }

    /**
     * Sets the warmer.
     *
     * @param warmer the warmer
     * @return the value
     */
    public IndicesStatsRequest warmer(boolean warmer) {
        flags.set(CommonStatsFlags.Flag.Warmer, warmer);
        return this;
    }

    /**
     * Returns the warmer.
     *
     * @return the value
     */
    public boolean warmer() {
        return flags.isSet(CommonStatsFlags.Flag.Warmer);
    }

    /**
     * Sets the query cache.
     *
     * @param queryCache the query cache
     * @return the value
     */
    public IndicesStatsRequest queryCache(boolean queryCache) {
        flags.set(CommonStatsFlags.Flag.QueryCache, queryCache);
        return this;
    }

    /**
     * Returns the query cache.
     *
     * @return the value
     */
    public boolean queryCache() {
        return flags.isSet(CommonStatsFlags.Flag.QueryCache);
    }

    /**
     * Sets the field data.
     *
     * @param fieldData the field data
     * @return the value
     */
    public IndicesStatsRequest fieldData(boolean fieldData) {
        flags.set(CommonStatsFlags.Flag.FieldData, fieldData);
        return this;
    }

    /**
     * Returns the field data.
     *
     * @return the value
     */
    public boolean fieldData() {
        return flags.isSet(CommonStatsFlags.Flag.FieldData);
    }

    /**
     * Sets the segments.
     *
     * @param segments the segments
     * @return the value
     */
    public IndicesStatsRequest segments(boolean segments) {
        flags.set(CommonStatsFlags.Flag.Segments, segments);
        return this;
    }

    /**
     * Returns the segments.
     *
     * @return the value
     */
    public boolean segments() {
        return flags.isSet(CommonStatsFlags.Flag.Segments);
    }

    /**
     * Sets the field data fields.
     *
     * @param fieldDataFields the field data fields
     * @return the value
     */
    public IndicesStatsRequest fieldDataFields(String... fieldDataFields) {
        flags.fieldDataFields(fieldDataFields);
        return this;
    }

    /**
     * Returns the field data fields.
     *
     * @return the value
     */
    public String[] fieldDataFields() {
        return flags.fieldDataFields();
    }

    /**
     * Sets the completion.
     *
     * @param completion the completion
     * @return the value
     */
    public IndicesStatsRequest completion(boolean completion) {
        flags.set(CommonStatsFlags.Flag.Completion, completion);
        return this;
    }

    /**
     * Returns the completion.
     *
     * @return the value
     */
    public boolean completion() {
        return flags.isSet(CommonStatsFlags.Flag.Completion);
    }

    /**
     * Sets the completion fields.
     *
     * @param completionDataFields the completion data fields
     * @return the value
     */
    public IndicesStatsRequest completionFields(String... completionDataFields) {
        flags.completionDataFields(completionDataFields);
        return this;
    }

    /**
     * Returns the completion fields.
     *
     * @return the value
     */
    public String[] completionFields() {
        return flags.completionDataFields();
    }

    /**
     * Sets the translog.
     *
     * @param translog the translog
     * @return the value
     */
    public IndicesStatsRequest translog(boolean translog) {
        flags.set(CommonStatsFlags.Flag.Translog, translog);
        return this;
    }

    /**
     * Returns the translog.
     *
     * @return the value
     */
    public boolean translog() {
        return flags.isSet(CommonStatsFlags.Flag.Translog);
    }

    /**
     * Sets the request cache.
     *
     * @param requestCache the request cache
     * @return the value
     */
    public IndicesStatsRequest requestCache(boolean requestCache) {
        flags.set(CommonStatsFlags.Flag.RequestCache, requestCache);
        return this;
    }

    /**
     * Returns the request cache.
     *
     * @return the value
     */
    public boolean requestCache() {
        return flags.isSet(CommonStatsFlags.Flag.RequestCache);
    }

    /**
     * Sets the recovery.
     *
     * @param recovery the recovery
     * @return the value
     */
    public IndicesStatsRequest recovery(boolean recovery) {
        flags.set(CommonStatsFlags.Flag.Recovery, recovery);
        return this;
    }

    /**
     * Returns the recovery.
     *
     * @return the value
     */
    public boolean recovery() {
        return flags.isSet(CommonStatsFlags.Flag.Recovery);
    }

    /**
     * Returns the include segment file sizes.
     *
     * @return the value
     */
    public boolean includeSegmentFileSizes() {
        return flags.includeSegmentFileSizes();
    }

    /**
     * Sets the include segment file sizes.
     *
     * @param includeSegmentFileSizes the include segment file sizes
     * @return the value
     */
    public IndicesStatsRequest includeSegmentFileSizes(boolean includeSegmentFileSizes) {
        flags.includeSegmentFileSizes(includeSegmentFileSizes);
        return this;
    }

    /**
     * Sets the include unloaded segments.
     *
     * @param includeUnloadedSegments the include unloaded segments
     * @return the value
     */
    public IndicesStatsRequest includeUnloadedSegments(boolean includeUnloadedSegments) {
        flags.includeUnloadedSegments(includeUnloadedSegments);
        return this;
    }


    /**
     * Returns the underlying stats flags.
     *
     * @return the flags
     */
    public CommonStatsFlags flags() {
        return flags;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        flags.writeTo(out);
    }

    @Override
    public boolean includeDataStreams() {
        return true;
    }
}
