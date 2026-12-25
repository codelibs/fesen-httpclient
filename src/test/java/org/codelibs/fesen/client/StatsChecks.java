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
package org.codelibs.fesen.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;

import org.codelibs.fesen.client.EngineInfo.EngineType;
import org.codelibs.fesen.client.util.XContentUtils;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.stats.NodesStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndexStats;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.ShardStats;
import org.codelibs.fesen.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentHelper;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesArray;

/**
 * Checks, shared by the integration tests of every engine, of the APIs that return statistics.
 */
final class StatsChecks {

    private static final TimeValue TIMEOUT = TimeValue.timeValueMinutes(1);

    private static final String INDEX = "test_stats_values";

    private static final int DOCS = 5;

    private StatsChecks() {
    }

    static void check(final HttpClient client) {
        client.admin().indices().prepareCreate(INDEX)
                .setSettings(Settings.builder().put("index.number_of_shards", 2).put("index.number_of_replicas", 0).build()).execute()
                .actionGet(TIMEOUT);
        for (int i = 0; i < DOCS; i++) {
            client.prepareIndex().setIndex(INDEX).setId(String.valueOf(i)).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                    .setSource("{\"value\":\"a\"}", XContentType.JSON).execute().actionGet(TIMEOUT);
        }
        client.prepareGet().setIndex(INDEX).setId("0").execute().actionGet(TIMEOUT);

        checkIndicesStats(client);
        checkClusterStats(client);
        checkNodesStats(client);

        final EngineType type = client.getEngineInfo().getType();
        if (type == EngineType.OPENSEARCH2 || type == EngineType.OPENSEARCH3) {
            checkWlmStats(client);
            // the indices of the test clusters use neither the remote store nor the segment replication
            assertTrue(client.execute(RemoteStoreStatsAction.INSTANCE, new RemoteStoreStatsRequest()).actionGet(TIMEOUT)
                    .groupByIndexAndShards().isEmpty());
            assertTrue(toMap(client.execute(SegmentReplicationStatsAction.INSTANCE, new SegmentReplicationStatsRequest()).actionGet(TIMEOUT)
                    .toString()).isEmpty());
        }
        // other tests search all indices
        client.admin().indices().prepareDelete(INDEX).execute().actionGet(TIMEOUT);
    }

    private static void checkIndicesStats(final HttpClient client) {
        final IndicesStatsResponse response = client.admin().indices().prepareStats(INDEX).execute().actionGet(TIMEOUT);
        assertEquals(2, response.getSuccessfulShards());
        assertEquals(DOCS, response.getTotal().getDocs().getCount());
        assertEquals(DOCS, response.getPrimaries().getDocs().getCount());
        assertTrue(response.getTotal().getStore().size().getBytes() > 0);
        assertNotNull(response.getTotal().getSegments());
        assertNotNull(response.getTotal().getSearch());
        assertNotNull(response.getTotal().getMerge());

        final IndexStats index = response.getIndices().get(INDEX);
        assertFalse(index.getUuid().isEmpty());
        assertEquals(DOCS, index.getTotal().getDocs().getCount());
        assertEquals(2, index.getIndexShards().size());
        assertEquals(2, response.getShards().length);
        long docs = 0;
        for (final ShardStats shard : response.getShards()) {
            docs += shard.getStats().getDocs().getCount();
            assertEquals(INDEX, shard.getShardRouting().getIndexName());
            assertTrue(shard.getShardRouting().primary());
            assertTrue(shard.getShardRouting().started());
            assertFalse(shard.getShardRouting().currentNodeId().isEmpty());
        }
        assertEquals(DOCS, docs);

        final IndicesStatsResponse onlyDocs =
                client.admin().indices().prepareStats(INDEX).clear().setDocs(true).execute().actionGet(TIMEOUT);
        assertEquals(DOCS, onlyDocs.getTotal().getDocs().getCount());
        assertNull(onlyDocs.getTotal().getStore());
    }

    private static void checkClusterStats(final HttpClient client) {
        final IndicesStatsResponse stats = client.admin().indices().prepareStats().execute().actionGet(TIMEOUT);
        final ClusterStatsResponse response = client.admin().cluster().prepareClusterStats().execute().actionGet(TIMEOUT);
        assertTrue(response.failures().isEmpty());
        assertTrue(response.getTimestamp() > 0);
        assertFalse(response.getClusterUUID().isEmpty());
        assertNotNull(response.getStatus());
        assertNotNull(response.getNodesStats());
        assertNotNull(response.getIndicesStats().getMappings());
        assertNotNull(response.getIndicesStats().getAnalysis());

        final Map<String, Object> json = toMap(response.toString());
        final Map<?, ?> indices = (Map<?, ?>) json.get("indices");
        assertTrue(((Number) indices.get("count")).intValue() >= stats.getIndices().size());
        assertTrue(((Number) ((Map<?, ?>) indices.get("docs")).get("count")).longValue() >= DOCS);
        assertTrue(((Number) ((Map<?, ?>) indices.get("shards")).get("total")).intValue() >= 2);
        final Map<?, ?> nodes = (Map<?, ?>) json.get("nodes");
        assertEquals(1, ((Map<?, ?>) nodes.get("count")).get("total"));
        assertEquals(List.of(client.getEngineInfo().getNumber()), nodes.get("versions"));
        assertTrue(((Number) ((Map<?, ?>) ((Map<?, ?>) nodes.get("jvm")).get("mem")).get("heap_max_in_bytes")).longValue() > 0);
        assertTrue(((Number) ((Map<?, ?>) nodes.get("fs")).get("total_in_bytes")).longValue() > 0);
    }

    private static void checkNodesStats(final HttpClient client) {
        final NodesStatsResponse response = client.admin().cluster().prepareNodesStats().all().execute().actionGet(TIMEOUT);
        final Map<?, ?> nodes = (Map<?, ?>) toMap(XContentUtils.toJson(response)).get("nodes");
        final Map<?, ?> indices = (Map<?, ?>) ((Map<?, ?>) nodes.values().iterator().next()).get("indices");
        assertTrue(((Number) ((Map<?, ?>) indices.get("docs")).get("count")).longValue() >= DOCS);
        assertNotNull(indices.get("segments"));
        assertNotNull(indices.get("merges"));
    }

    private static void checkWlmStats(final HttpClient client) {
        final WlmStatsResponse response = client.execute(WlmStatsAction.INSTANCE, new WlmStatsRequest()).actionGet(TIMEOUT);
        assertEquals(1, response.getNodes().size());
        assertFalse(response.getNodes().get(0).getNode().getId().isEmpty());
        assertTrue(response.toString().contains("DEFAULT_WORKLOAD_GROUP") || response.toString().contains("DEFAULT_QUERY_GROUP"),
                response.toString());
    }

    private static Map<String, Object> toMap(final String json) {
        return XContentHelper.convertToMap(new BytesArray(json), false, XContentType.JSON).v2();
    }
}
