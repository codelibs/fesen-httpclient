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

package org.codelibs.fesen.opensearch.action.admin.cluster.stats;

import org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsRequest.IndexMetric;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.CommonStats;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentFragment;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.index.cache.query.QueryCacheStats;
import org.codelibs.fesen.opensearch.index.engine.SegmentsStats;
import org.codelibs.fesen.opensearch.index.fielddata.FieldDataStats;
import org.codelibs.fesen.opensearch.index.shard.DocsStats;
import org.codelibs.fesen.opensearch.index.store.StoreStats;
import org.codelibs.fesen.opensearch.search.suggest.completion.CompletionStats;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Cluster Stats per index
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class ClusterStatsIndices implements ToXContentFragment {

    private int indexCount;
    private ShardStats shards;
    private DocsStats docs;
    private StoreStats store;
    private FieldDataStats fieldData;
    private QueryCacheStats queryCache;
    private CompletionStats completion;
    private SegmentsStats segments;
    private AnalysisStats analysis;
    private MappingStats mappings;

    /**
     * Creates a new ClusterStatsIndices from stats that are aggregated already. The stats that are null are not available.
     *
     * @param indexCount the number of the indices
     * @param shards the shard stats
     * @param stats the document, store, field data, query cache, completion and segment stats
     * @param mappings the mapping stats
     * @param analysis the analysis stats
     */
    public ClusterStatsIndices(int indexCount, ShardStats shards, CommonStats stats, MappingStats mappings, AnalysisStats analysis) {
        this.indexCount = indexCount;
        this.shards = shards;
        this.docs = stats.docs;
        this.store = stats.store;
        this.fieldData = stats.fieldData;
        this.queryCache = stats.queryCache;
        this.completion = stats.completion;
        this.segments = stats.segments;
        this.mappings = mappings;
        this.analysis = analysis;
    }

    /**
     * Creates a new ClusterStatsIndices.
     *
     * @param nodeResponses the node responses
     * @param mappingStats the mapping stats
     * @param analysisStats the analysis stats
     */
    public ClusterStatsIndices(List<ClusterStatsNodeResponse> nodeResponses, MappingStats mappingStats, AnalysisStats analysisStats) {
        this(Set.of(IndexMetric.values()), nodeResponses, mappingStats, analysisStats);

    }

    /**
     * Creates a new ClusterStatsIndices.
     *
     * @param indicesMetrics the indices metrics
     * @param nodeResponses the node responses
     * @param mappingStats the mapping stats
     * @param analysisStats the analysis stats
     */
    public ClusterStatsIndices(
        Set<IndexMetric> indicesMetrics,
        List<ClusterStatsNodeResponse> nodeResponses,
        MappingStats mappingStats,
        AnalysisStats analysisStats
    ) {
        Map<String, ShardStats> countsPerIndex = new HashMap<>();
        this.docs = indicesMetrics.contains(IndexMetric.DOCS) ? new DocsStats() : null;
        this.store = indicesMetrics.contains(IndexMetric.STORE) ? new StoreStats() : null;
        this.fieldData = indicesMetrics.contains(IndexMetric.FIELDDATA) ? new FieldDataStats() : null;
        this.queryCache = indicesMetrics.contains(IndexMetric.QUERY_CACHE) ? new QueryCacheStats() : null;
        this.completion = indicesMetrics.contains(IndexMetric.COMPLETION) ? new CompletionStats() : null;
        this.segments = indicesMetrics.contains(IndexMetric.SEGMENTS) ? new SegmentsStats() : null;

        for (ClusterStatsNodeResponse r : nodeResponses) {
            // Aggregated response from the node
            if (r.getAggregatedNodeLevelStats() != null) {

                for (Map.Entry<String, ClusterStatsNodeResponse.AggregatedIndexStats> entry : r.getAggregatedNodeLevelStats().indexStatsMap
                    .entrySet()) {
                    ShardStats indexShardStats = countsPerIndex.get(entry.getKey());
                    if (indexShardStats == null) {
                        indexShardStats = new ShardStats(entry.getValue());
                        countsPerIndex.put(entry.getKey(), indexShardStats);
                    } else {
                        indexShardStats.addStatsFrom(entry.getValue());
                    }
                }

                if (indicesMetrics.contains(IndexMetric.DOCS)) {
                    docs.add(r.getAggregatedNodeLevelStats().commonStats.docs);
                }
                if (indicesMetrics.contains(IndexMetric.STORE)) {
                    store.add(r.getAggregatedNodeLevelStats().commonStats.store);
                }
                if (indicesMetrics.contains(IndexMetric.FIELDDATA)) {
                    fieldData.add(r.getAggregatedNodeLevelStats().commonStats.fieldData);
                }
                if (indicesMetrics.contains(IndexMetric.QUERY_CACHE)) {
                    queryCache.add(r.getAggregatedNodeLevelStats().commonStats.queryCache);
                }
                if (indicesMetrics.contains(IndexMetric.COMPLETION)) {
                    completion.add(r.getAggregatedNodeLevelStats().commonStats.completion);
                }
                if (indicesMetrics.contains(IndexMetric.SEGMENTS)) {
                    segments.add(r.getAggregatedNodeLevelStats().commonStats.segments);
                }
            } else {
                // Default response from the node
                for (org.codelibs.fesen.opensearch.action.admin.indices.stats.ShardStats shardStats : r.shardsStats()) {
                    ShardStats indexShardStats = countsPerIndex.get(shardStats.getShardRouting().getIndexName());
                    if (indexShardStats == null) {
                        indexShardStats = new ShardStats();
                        countsPerIndex.put(shardStats.getShardRouting().getIndexName(), indexShardStats);
                    }

                    indexShardStats.total++;

                    CommonStats shardCommonStats = shardStats.getStats();

                    if (shardStats.getShardRouting().primary()) {
                        indexShardStats.primaries++;
                        if (indicesMetrics.contains(IndexMetric.DOCS)) {
                            docs.add(shardCommonStats.docs);
                        }
                    }
                    if (indicesMetrics.contains(IndexMetric.STORE)) {
                        store.add(shardCommonStats.store);
                    }
                    if (indicesMetrics.contains(IndexMetric.FIELDDATA)) {
                        fieldData.add(shardCommonStats.fieldData);
                    }
                    if (indicesMetrics.contains(IndexMetric.QUERY_CACHE)) {
                        queryCache.add(shardCommonStats.queryCache);
                    }
                    if (indicesMetrics.contains(IndexMetric.COMPLETION)) {
                        completion.add(shardCommonStats.completion);
                    }
                    if (indicesMetrics.contains(IndexMetric.SEGMENTS)) {
                        segments.add(shardCommonStats.segments);
                    }
                }
            }
        }

        indexCount = countsPerIndex.size();
        if (indicesMetrics.contains(IndexMetric.SHARDS)) {
            shards = new ShardStats();
            for (final ShardStats indexCountsCursor : countsPerIndex.values()) {
                shards.addIndexShardCount(indexCountsCursor);
            }
        }

        this.mappings = mappingStats;
        this.analysis = analysisStats;
    }

    /**
     * Returns the mappings.
     *
     * @return the mappings
     */
    public MappingStats getMappings() {
        return mappings;
    }

    /**
     * Returns the analysis.
     *
     * @return the analysis
     */
    public AnalysisStats getAnalysis() {
        return analysis;
    }

    /**
     * Inner Fields used for creating XContent and parsing
     *
     * @opensearch.internal
     */
    static final class Fields {
        static final String COUNT = "count";
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.field(Fields.COUNT, indexCount);
        if (shards != null) {
            shards.toXContent(builder, params);
        }
        if (docs != null) {
            docs.toXContent(builder, params);
        }
        if (store != null) {
            store.toXContent(builder, params);
        }
        if (fieldData != null) {
            fieldData.toXContent(builder, params);
        }
        if (queryCache != null) {
            queryCache.toXContent(builder, params);
        }
        if (completion != null) {
            completion.toXContent(builder, params);
        }
        if (segments != null) {
            segments.toXContent(builder, params);
        }
        if (mappings != null) {
            mappings.toXContent(builder, params);
        }
        if (analysis != null) {
            analysis.toXContent(builder, params);
        }
        return builder;
    }

    /**
     * Inner Shard Stats
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public static class ShardStats implements ToXContentFragment {

        int indices;
        int total;
        int primaries;

        // min/max
        int minIndexShards = -1;
        int maxIndexShards = -1;
        int minIndexPrimaryShards = -1;
        int maxIndexPrimaryShards = -1;
        double minIndexReplication = -1;
        double totalIndexReplication = 0;
        double maxIndexReplication = -1;

        /**
         * Creates a new ShardStats.
         */
        public ShardStats() {}

        /**
         * Creates a new ShardStats from stats that are aggregated already.
         *
         * @param indices the number of the indices
         * @param total the number of the shards
         * @param primaries the number of the primary shards
         * @param minIndexShards the lowest number of shards of an index
         * @param maxIndexShards the highest number of shards of an index
         * @param minIndexPrimaryShards the lowest number of primary shards of an index
         * @param maxIndexPrimaryShards the highest number of primary shards of an index
         * @param minIndexReplication the lowest replication factor of an index
         * @param maxIndexReplication the highest replication factor of an index
         * @param totalIndexReplication the sum of the replication factors of the indices
         */
        public ShardStats(
            int indices,
            int total,
            int primaries,
            int minIndexShards,
            int maxIndexShards,
            int minIndexPrimaryShards,
            int maxIndexPrimaryShards,
            double minIndexReplication,
            double maxIndexReplication,
            double totalIndexReplication
        ) {
            this.indices = indices;
            this.total = total;
            this.primaries = primaries;
            this.minIndexShards = minIndexShards;
            this.maxIndexShards = maxIndexShards;
            this.minIndexPrimaryShards = minIndexPrimaryShards;
            this.maxIndexPrimaryShards = maxIndexPrimaryShards;
            this.minIndexReplication = minIndexReplication;
            this.maxIndexReplication = maxIndexReplication;
            this.totalIndexReplication = totalIndexReplication;
        }

        /**
         * Creates a new ShardStats.
         *
         * @param aggregatedIndexStats the aggregated index stats
         */
        public ShardStats(ClusterStatsNodeResponse.AggregatedIndexStats aggregatedIndexStats) {
            this.total = aggregatedIndexStats.total;
            this.primaries = aggregatedIndexStats.primaries;
        }

        /**
         * returns how many *redundant* copies of the data the cluster holds - running with no replicas will return 0
         *
         * @return the replication
         */
        public double getReplication() {
            if (primaries == 0) {
                return 0;
            }
            return (((double) (total - primaries)) / primaries);
        }

        /**
         * average number of shards (primary+replicas) across the indices
         *
         * @return the avg index shards
         */
        public double getAvgIndexShards() {
            if (this.indices == 0) {
                return -1;
            }
            return ((double) this.total) / this.indices;
        }

        /**
         * the average number primary shards across the indices
         *
         * @return the avg index primary shards
         */
        public double getAvgIndexPrimaryShards() {
            if (this.indices == 0) {
                return -1;
            }
            return ((double) this.primaries) / this.indices;
        }

        /**
         * average replication factor across the indices. See {@link #getReplication}
         *
         * @return the avg index replication
         */
        public double getAvgIndexReplication() {
            if (indices == 0) {
                return -1;
            }
            return this.totalIndexReplication / this.indices;
        }

        /**
         * Adds the index shard count.
         *
         * @param indexShardCount the index shard count
         */
        public void addIndexShardCount(ShardStats indexShardCount) {
            this.indices++;
            this.primaries += indexShardCount.primaries;
            this.total += indexShardCount.total;
            this.totalIndexReplication += indexShardCount.getReplication();
            if (this.indices == 1) {
                // first index, uninitialized.
                minIndexPrimaryShards = indexShardCount.primaries;
                maxIndexPrimaryShards = indexShardCount.primaries;
                minIndexShards = indexShardCount.total;
                maxIndexShards = indexShardCount.total;
                minIndexReplication = indexShardCount.getReplication();
                maxIndexReplication = minIndexReplication;
            } else {
                minIndexShards = Math.min(minIndexShards, indexShardCount.total);
                minIndexPrimaryShards = Math.min(minIndexPrimaryShards, indexShardCount.primaries);
                minIndexReplication = Math.min(minIndexReplication, indexShardCount.getReplication());

                maxIndexShards = Math.max(maxIndexShards, indexShardCount.total);
                maxIndexPrimaryShards = Math.max(maxIndexPrimaryShards, indexShardCount.primaries);
                maxIndexReplication = Math.max(maxIndexReplication, indexShardCount.getReplication());
            }
        }

        /**
         * Adds the stats from.
         *
         * @param incomingStats the incoming stats
         */
        public void addStatsFrom(ClusterStatsNodeResponse.AggregatedIndexStats incomingStats) {
            this.total += incomingStats.total;
            this.primaries += incomingStats.primaries;
        }

        /**
         * Inner Fields used for creating XContent and parsing
         *
         * @opensearch.internal
         */
        static final class Fields {
            static final String SHARDS = "shards";
            static final String TOTAL = "total";
            static final String PRIMARIES = "primaries";
            static final String REPLICATION = "replication";
            static final String MIN = "min";
            static final String MAX = "max";
            static final String AVG = "avg";
            static final String INDEX = "index";
        }

        private void addIntMinMax(String field, int min, int max, double avg, XContentBuilder builder) throws IOException {
            builder.startObject(field);
            builder.field(Fields.MIN, min);
            builder.field(Fields.MAX, max);
            builder.field(Fields.AVG, avg);
            builder.endObject();
        }

        private void addDoubleMinMax(String field, double min, double max, double avg, XContentBuilder builder) throws IOException {
            builder.startObject(field);
            builder.field(Fields.MIN, min);
            builder.field(Fields.MAX, max);
            builder.field(Fields.AVG, avg);
            builder.endObject();
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(Fields.SHARDS);
            if (indices > 0) {

                builder.field(Fields.TOTAL, total);
                builder.field(Fields.PRIMARIES, primaries);
                builder.field(Fields.REPLICATION, getReplication());

                builder.startObject(Fields.INDEX);
                addIntMinMax(Fields.SHARDS, minIndexShards, maxIndexShards, getAvgIndexShards(), builder);
                addIntMinMax(Fields.PRIMARIES, minIndexPrimaryShards, maxIndexPrimaryShards, getAvgIndexPrimaryShards(), builder);
                addDoubleMinMax(Fields.REPLICATION, minIndexReplication, maxIndexReplication, getAvgIndexReplication(), builder);
                builder.endObject();
            }
            builder.endObject();
            return builder;
        }

        @Override
        public String toString() {
            return "total [" + total + "] primaries [" + primaries + "]";
        }

        /**
         * Returns the indices.
         *
         * @return the indices
         */
        public int getIndices() {
            return indices;
        }

        /**
         * Returns the total.
         *
         * @return the total
         */
        public int getTotal() {
            return total;
        }

        /**
         * Returns the primaries.
         *
         * @return the primaries
         */
        public int getPrimaries() {
            return primaries;
        }

        /**
         * Returns the max index shards.
         *
         * @return the max index shards
         */
        public int getMaxIndexShards() {
            return maxIndexShards;
        }

        /**
         * Returns the min index shards.
         *
         * @return the min index shards
         */
        public int getMinIndexShards() {
            return minIndexShards;
        }

        /**
         * Returns the max index primary shards.
         *
         * @return the max index primary shards
         */
        public int getMaxIndexPrimaryShards() {
            return maxIndexPrimaryShards;
        }

        /**
         * Returns the min index primary shards.
         *
         * @return the min index primary shards
         */
        public int getMinIndexPrimaryShards() {
            return minIndexPrimaryShards;
        }

        /**
         * Returns the min index replication.
         *
         * @return the min index replication
         */
        public double getMinIndexReplication() {
            return minIndexReplication;
        }

        /**
         * Returns the max index replication.
         *
         * @return the max index replication
         */
        public double getMaxIndexReplication() {
            return maxIndexReplication;
        }
    }

    /**
     * Returns the index count.
     *
     * @return the index count
     */
    public int getIndexCount() {
        return indexCount;
    }

    /**
     * Returns the shards.
     *
     * @return the shards
     */
    public ClusterStatsIndices.ShardStats getShards() {
        return shards;
    }

    /**
     * Returns the docs.
     *
     * @return the docs
     */
    public DocsStats getDocs() {
        return docs;
    }

    /**
     * Returns the store.
     *
     * @return the store
     */
    public StoreStats getStore() {
        return store;
    }

    /**
     * Returns the field data.
     *
     * @return the field data
     */
    public FieldDataStats getFieldData() {
        return fieldData;
    }

    /**
     * Returns the query cache.
     *
     * @return the query cache
     */
    public QueryCacheStats getQueryCache() {
        return queryCache;
    }

    /**
     * Returns the completion.
     *
     * @return the completion
     */
    public CompletionStats getCompletion() {
        return completion;
    }

    /**
     * Returns the segments.
     *
     * @return the segments
     */
    public SegmentsStats getSegments() {
        return segments;
    }
}
