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

import org.codelibs.fesen.opensearch.action.support.broadcast.BroadcastOperationRequestBuilder;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.transport.client.OpenSearchClient;

/**
 * A request to get indices level stats. Allow to enable different stats to be returned.
 * <p>
 * By default, the {@code #setDocs(boolean)}, {@code #setStore(boolean)}, {@code #setIndexing(boolean)}
 * are enabled. Other stats can be enabled as well.
 * <p>
 * All the stats to be returned can be cleared using {@code #clear()}, at which point, specific
 * stats can be enabled.
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class IndicesStatsRequestBuilder extends BroadcastOperationRequestBuilder<
    IndicesStatsRequest,
    IndicesStatsResponse,
    IndicesStatsRequestBuilder> {

    /**
     * Creates a new IndicesStatsRequestBuilder.
     *
     * @param client the client
     * @param action the action
     */
    public IndicesStatsRequestBuilder(OpenSearchClient client, IndicesStatsAction action) {
        super(client, action, new IndicesStatsRequest());
    }

    /**
     * Sets all flags to return all stats.
     *
     * @return this instance
     */
    public IndicesStatsRequestBuilder all() {
        request.all();
        return this;
    }

    /**
     * Clears all stats.
     *
     * @return this instance
     */
    public IndicesStatsRequestBuilder clear() {
        request.clear();
        return this;
    }

    /**
     * Sets timeout of request.
     *
     * @param timeout the timeout
     * @return this instance
     */
    public final IndicesStatsRequestBuilder setTimeout(TimeValue timeout) {
        request.timeout(timeout);
        return this;
    }

    /**
     * Sets the groups.
     *
     * @param groups the groups
     * @return the value
     */
    public IndicesStatsRequestBuilder setGroups(String... groups) {
        request.groups(groups);
        return this;
    }

    /**
     * Sets the docs.
     *
     * @param docs the docs
     * @return the value
     */
    public IndicesStatsRequestBuilder setDocs(boolean docs) {
        request.docs(docs);
        return this;
    }

    /**
     * Sets the store.
     *
     * @param store the store
     * @return the value
     */
    public IndicesStatsRequestBuilder setStore(boolean store) {
        request.store(store);
        return this;
    }

    /**
     * Sets the indexing.
     *
     * @param indexing the indexing
     * @return the value
     */
    public IndicesStatsRequestBuilder setIndexing(boolean indexing) {
        request.indexing(indexing);
        return this;
    }

    /**
     * Sets the get.
     *
     * @param get the get
     * @return the value
     */
    public IndicesStatsRequestBuilder setGet(boolean get) {
        request.get(get);
        return this;
    }

    /**
     * Sets the search.
     *
     * @param search the search
     * @return the value
     */
    public IndicesStatsRequestBuilder setSearch(boolean search) {
        request.search(search);
        return this;
    }

    /**
     * Sets the merge.
     *
     * @param merge the merge
     * @return the value
     */
    public IndicesStatsRequestBuilder setMerge(boolean merge) {
        request.merge(merge);
        return this;
    }

    /**
     * Sets the refresh.
     *
     * @param refresh the refresh
     * @return the value
     */
    public IndicesStatsRequestBuilder setRefresh(boolean refresh) {
        request.refresh(refresh);
        return this;
    }

    /**
     * Sets the flush.
     *
     * @param flush the flush
     * @return the value
     */
    public IndicesStatsRequestBuilder setFlush(boolean flush) {
        request.flush(flush);
        return this;
    }

    /**
     * Sets the warmer.
     *
     * @param warmer the warmer
     * @return the value
     */
    public IndicesStatsRequestBuilder setWarmer(boolean warmer) {
        request.warmer(warmer);
        return this;
    }

    /**
     * Sets the query cache.
     *
     * @param queryCache the query cache
     * @return the value
     */
    public IndicesStatsRequestBuilder setQueryCache(boolean queryCache) {
        request.queryCache(queryCache);
        return this;
    }

    /**
     * Sets the field data.
     *
     * @param fieldData the field data
     * @return the value
     */
    public IndicesStatsRequestBuilder setFieldData(boolean fieldData) {
        request.fieldData(fieldData);
        return this;
    }

    /**
     * Sets the field data fields.
     *
     * @param fields the fields
     * @return the value
     */
    public IndicesStatsRequestBuilder setFieldDataFields(String... fields) {
        request.fieldDataFields(fields);
        return this;
    }

    /**
     * Sets the segments.
     *
     * @param segments the segments
     * @return the value
     */
    public IndicesStatsRequestBuilder setSegments(boolean segments) {
        request.segments(segments);
        return this;
    }

    /**
     * Sets the completion.
     *
     * @param completion the completion
     * @return the value
     */
    public IndicesStatsRequestBuilder setCompletion(boolean completion) {
        request.completion(completion);
        return this;
    }

    /**
     * Sets the completion fields.
     *
     * @param fields the fields
     * @return the value
     */
    public IndicesStatsRequestBuilder setCompletionFields(String... fields) {
        request.completionFields(fields);
        return this;
    }

    /**
     * Sets the translog.
     *
     * @param translog the translog
     * @return the value
     */
    public IndicesStatsRequestBuilder setTranslog(boolean translog) {
        request.translog(translog);
        return this;
    }

    /**
     * Sets the request cache.
     *
     * @param requestCache the request cache
     * @return the value
     */
    public IndicesStatsRequestBuilder setRequestCache(boolean requestCache) {
        request.requestCache(requestCache);
        return this;
    }

    /**
     * Sets the recovery.
     *
     * @param recovery the recovery
     * @return the value
     */
    public IndicesStatsRequestBuilder setRecovery(boolean recovery) {
        request.recovery(recovery);
        return this;
    }

    /**
     * Sets the include segment file sizes.
     *
     * @param includeSegmentFileSizes the include segment file sizes
     * @return the value
     */
    public IndicesStatsRequestBuilder setIncludeSegmentFileSizes(boolean includeSegmentFileSizes) {
        request.includeSegmentFileSizes(includeSegmentFileSizes);
        return this;
    }
}
