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

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.stats.NodesStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.stats.NodesStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.CommonStats;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.CommonStatsFlags;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndexShardStats;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.ShardStats;
import org.codelibs.fesen.opensearch.cluster.health.ClusterHealthStatus;
import org.codelibs.fesen.opensearch.cluster.routing.ShardRouting;
import org.codelibs.fesen.opensearch.cluster.routing.ShardRoutingState;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentFactory;
import org.codelibs.fesen.opensearch.common.xcontent.XContentHelper;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesArray;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesReference;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.junit.jupiter.api.Test;

/**
 * Tests that the APIs that return statistics return the values of the engine. The responses in the resources were captured from
 * the engines. The responses are also compared with their JSON representation.
 */
class StatsResponseTest {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(30);

    @Test
    void test_indicesStats() throws Exception {
        final String body = resource("indices_stats_opensearch3.json");
        final IndicesStatsResponse response = indicesStats(body);
        assertEquals(2, response.getShards().length);
        assertEquals(2, response.getSuccessfulShards());
        assertEquals(4, response.getTotal().getDocs().getCount());
        assertEquals(4, response.getPrimaries().getDocs().getCount());
        assertEquals(6756, response.getTotal().getStore().size().getBytes());
        assertEquals(Set.of("docs1"), response.getIndices().keySet());
        assertEquals("Sn7kQgtPSWW9yjUZ4YyFkA", response.getIndices().get("docs1").getUuid());
        assertEquals(4, response.getIndices().get("docs1").getTotal().getDocs().getCount());
        final ShardRouting routing = response.getShards()[0].getShardRouting();
        assertTrue(routing.primary());
        assertTrue(routing.started());
        assertEquals("IKL7J5U0TLKLwjHFGO0dEA", routing.currentNodeId());
        assertNull(routing.unassignedInfo());
        assertNull(routing.allocationId());
        assertEquals(toMap(body).get("indices"), render(response).get("indices"));
    }

    @Test
    void test_indicesStats_replicas() throws Exception {
        final String body = resource("indices_stats_replicas.json");
        final IndicesStatsResponse response = indicesStats(body);
        assertEquals(4, response.getShards().length);
        assertEquals(180, response.getTotal().getDocs().getCount());
        assertEquals(90, response.getPrimaries().getDocs().getCount());
        assertEquals(2, response.getIndices().get("seg").getIndexShards().size());
        final IndexShardStats shard = response.getIndices().get("seg").getIndexShards().get(0);
        assertEquals(2 * shard.getPrimary().getDocs().getCount(), shard.getTotal().getDocs().getCount());
        assertEquals(toMap(body).get("indices"), render(response).get("indices"));
    }

    @Test
    void test_indicesStats_elasticsearch() throws Exception {
        final IndicesStatsResponse response = indicesStats(resource("indices_stats_elasticsearch9.json"));
        assertEquals(1, response.getShards().length);
        assertEquals(1, response.getTotal().getDocs().getCount());
        assertEquals(5074, response.getTotal().getDocs().getTotalSizeInBytes());
        assertEquals(5301, response.getTotal().getStore().size().getBytes());
        assertEquals("LmJ2Ob7GTRWPo41Oh6n3jg", response.getShards()[0].getShardRouting().currentNodeId());
        final Map<String, Object> shard = shard(render(response), "a", "0");
        assertEquals(Map.of("max_seq_no", 0, "local_checkpoint", 0, "global_checkpoint", 0), shard.get("seq_no"));
        assertEquals("Umd9gRIEOOtn3hOw2oEeUw==", ((Map<?, ?>) shard.get("commit")).get("id"));
    }

    @Test
    void test_indicesStats_values() throws Exception {
        final IndicesStatsResponse response = indicesStats("{\"_shards\":{\"total\":2,\"successful\":1,\"failed\":1,\"failures\":["
                + "{\"shard\":1,\"index\":\"a\",\"status\":\"INTERNAL_SERVER_ERROR\",\"reason\":{\"type\":\"t\",\"reason\":\"r\"}}]},"
                + "\"indices\":{\"a\":{\"shards\":{\"0\":[{\"routing\":{\"state\":\"STARTED\",\"primary\":true,\"node\":\"n\"},"
                + "\"unknown\":[{\"a\":{}}],\"other\":{\"a\":{\"b\":[1]}},\"search_idle\":true,\"nothing\":null,"
                + "\"docs\":{\"count\":1,\"deleted\":2},\"store\":{\"size_in_bytes\":3,\"reserved_in_bytes\":-1},"
                + "\"recovery\":{\"current_as_source\":1,\"current_as_target\":2,\"throttle_time\":\"5ms\",\"throttle_time_in_millis\":5},"
                + "\"merges\":{\"total\":1,\"current\":-1,\"total_docs\":2,\"total_size\":\"4gb\",\"total_size_in_bytes\":4294967296,\"warmer\":{\"ongoing_count\":7}},"
                + "\"fielddata\":{\"memory_size_in_bytes\":8,\"evictions\":0,\"fields\":{\"f\":{\"memory_size_in_bytes\":8}}},"
                + "\"search\":{\"open_contexts\":1,\"query_total\":10,\"query_failed\":2,\"concurrent_query_total\":3,"
                + "\"concurrent_avg_slice_count\":2.3333333333333335,\"startree_query_total\":4,"
                + "\"groups\":{\"g\":{\"query_total\":6}}}}]}}}}");
        assertEquals(1, response.getFailedShards());
        assertEquals("a", response.getShardFailures()[0].index());
        assertEquals(1, response.getShardFailures()[0].shardId());
        assertTrue(response.getShardFailures()[0].reason().contains("reason=r"), response.getShardFailures()[0].reason());
        final CommonStats stats = response.getShards()[0].getStats();
        assertEquals(4294967296L, stats.getMerge().getTotalSizeInBytes());
        assertEquals(0, stats.getMerge().getCurrent());
        assertEquals(10, stats.getSearch().getTotal().getQueryCount());
        assertEquals(6, stats.getSearch().getGroupStats().get("g").getQueryCount());
        assertNull(response.getShards()[0].getCommitStats());
        final Map<String, Object> shard = shard(render(response), "a", "0");
        assertEquals(Map.of("count", 1, "deleted", 2), shard.get("docs"));
        assertEquals(Map.of("current_as_source", 1, "current_as_target", 2, "throttle_time_in_millis", 5), shard.get("recovery"));
        assertEquals(4294967296L, ((Map<?, ?>) shard.get("merges")).get("total_size_in_bytes"));
        assertEquals(7, ((Map<?, ?>) ((Map<?, ?>) shard.get("merges")).get("warmer")).get("ongoing_count"));
        assertEquals(Map.of("f", Map.of("memory_size_in_bytes", 8)), ((Map<?, ?>) shard.get("fielddata")).get("fields"));
        final Map<?, ?> search = (Map<?, ?>) shard.get("search");
        assertEquals(10, search.get("query_total"));
        assertEquals(2, search.get("query_failed"));
        assertEquals(4, search.get("startree_query_total"));
        assertEquals(2.3333333333333335, search.get("concurrent_avg_slice_count"));
        assertEquals(6, ((Map<?, ?>) ((Map<?, ?>) search.get("groups")).get("g")).get("query_total"));
        assertFalse(shard.containsKey("commit"));
        assertFalse(shard.containsKey("seq_no"));
        assertFalse(shard.containsKey("retention_leases"));
        assertFalse(shard.containsKey("indexing"));
    }

    @Test
    void test_indicesStats_shardStates() throws Exception {
        final String routing = "[{\"routing\":{\"state\":\"%s\",\"primary\":%s,\"node\":\"n1\",\"relocating_node\":%s}}]";
        final IndicesStatsResponse response = indicesStats("{\"_shards\":{\"total\":5,\"successful\":5,\"failed\":0},\"indices\":{\"a\":{"
                + "\"uuid\":\"u\",\"shards\":{\"0\":" + routing.formatted("RELOCATING", true, "\"n2\"") + ",\"1\":"
                + routing.formatted("RELOCATING", false, null) + ",\"2\":" + routing.formatted("INITIALIZING", false, null) + ",\"3\":"
                + routing.formatted("INITIALIZING", true, null) + ",\"4\":" + routing.formatted("SPLITTING", true, null) + "}}}}");
        final ShardStats[] shards = response.getShards();
        assertEquals(ShardRoutingState.RELOCATING, shards[0].getShardRouting().state());
        assertEquals("n2", shards[0].getShardRouting().relocatingNodeId());
        assertEquals("_na_", shards[1].getShardRouting().relocatingNodeId());
        assertFalse(shards[1].getShardRouting().primary());
        assertTrue(shards[2].getShardRouting().initializing());
        assertTrue(shards[3].getShardRouting().initializing());
        assertTrue(shards[4].getShardRouting().splitting());
    }

    @Test
    void test_indicesStats_noIndices() throws Exception {
        final IndicesStatsResponse response = indicesStats(
                "{\"_shards\":{\"total\":0,\"successful\":0,\"failed\":0}," + "\"_all\":{\"primaries\":{},\"total\":{}},\"indices\":{}}");
        assertEquals(0, response.getShards().length);
        assertTrue(response.getIndices().isEmpty());
        assertNull(response.getTotal().getDocs());
    }

    @Test
    void test_clusterStats() throws Exception {
        final String body = resource("cluster_stats_opensearch3.json");
        final ClusterStatsResponse response = clusterStats(body);
        assertEquals(1798209014662L, response.getTimestamp());
        assertEquals("1xTwLldMQquOdC5DWKRN3g", response.getClusterUUID());
        assertEquals("docker-cluster", response.getClusterName().value());
        assertEquals(ClusterHealthStatus.GREEN, response.getStatus());
        assertEquals(1, response.getNodesStats().getCounts().getTotal());
        assertEquals(1, response.getNodesStats().getVersions().size());
        assertTrue(response.getNodesStats().getJvm().getMaxUpTime().getMillis() > 0);
        assertTrue(response.getNodesStats().getOs().getMem().getTotal().getBytes() > 0);
        assertNotNull(response.getIndicesStats().getMappings());
        assertTrue(response.failures().isEmpty());
        final Map<String, Object> expected = toMap(body);
        expected.remove("_nodes");
        expected.remove("cluster_name");
        assertEquals(sortLists(expected), sortLists(render(response)));
    }

    @Test
    void test_clusterStats_elasticsearch() throws Exception {
        final ClusterStatsResponse response = clusterStats(resource("cluster_stats_elasticsearch9.json"));
        assertEquals(ClusterHealthStatus.YELLOW, response.getStatus());
        final Map<String, Object> rendered = render(response);
        final Map<?, ?> nodes = (Map<?, ?>) rendered.get("nodes");
        assertEquals(List.of("9.5.9"), nodes.get("versions"));
        assertEquals(1, ((Map<?, ?>) nodes.get("count")).get("total"));
        assertEquals(1, ((Map<?, ?>) nodes.get("count")).get("data_hot"));
        assertEquals(Map.of("min", 577, "max", 577, "avg", 577), ((Map<?, ?>) nodes.get("process")).get("open_file_descriptors"));
        assertEquals(242696392704L, ((Map<?, ?>) nodes.get("fs")).get("available_in_bytes"));
        final Map<?, ?> indices = (Map<?, ?>) rendered.get("indices");
        assertEquals(1, indices.get("count"));
        assertEquals(1, ((Map<?, ?>) indices.get("docs")).get("count"));
        assertEquals(5301, ((Map<?, ?>) indices.get("store")).get("size_in_bytes"));
    }

    @Test
    void test_clusterStats_partial() throws Exception {
        final ClusterStatsResponse response = clusterStats("{\"_nodes\":{\"total\":2,\"successful\":1,\"failed\":1,\"failures\":["
                + "{\"type\":\"failed_node_exception\",\"reason\":\"Failed node [n2]\",\"node_id\":\"n2\"}]},\"cluster_name\":\"c\","
                + "\"cluster_uuid\":null,\"timestamp\":1,\"indices\":{\"count\":0,\"shards\":{}},"
                + "\"nodes\":{\"count\":{\"total\":0},\"versions\":[]}}");
        assertEquals("n2", response.failures().get(0).nodeId());
        assertNull(response.getStatus());
        assertNull(response.getClusterUUID());
        assertEquals(Map.of("count", Map.of("total", 0), "versions", List.of()), render(response).get("nodes"));
        assertEquals(Map.of("count", 0, "shards", Map.of()), render(response).get("indices"));

        final ClusterStatsResponse empty = clusterStats("{\"cluster_name\":\"c\",\"timestamp\":1}");
        assertNull(empty.getNodesStats());
        assertNull(empty.getIndicesStats());

        final ClusterStatsResponse plugin = clusterStats("{\"cluster_name\":\"c\",\"timestamp\":1,\"nodes\":{\"count\":{\"total\":1},"
                + "\"plugins\":[{\"name\":\"p\",\"version\":\"1\",\"description\":\"d\",\"classname\":\"C\"}]}}");
        assertEquals("p", plugin.getNodesStats().getPlugins().iterator().next().getName());

        final ClusterStatsResponse custom = clusterStats("{\"cluster_name\":\"c\",\"timestamp\":1,\"nodes\":{\"count\":{\"total\":1},"
                + "\"versions\":[\"9.5.6-9.5.9\"],\"plugins\":[{\"name\":\"p\",\"version\":\"1\",\"description\":\"d\",\"classname\":\"C\","
                + "\"elasticsearch_version\":\"9.5.9-custom\"}]}}");
        assertEquals(Set.of(Version.V_EMPTY), custom.getNodesStats().getVersions());
        assertEquals(1, custom.getNodesStats().getPlugins().size());
    }

    @Test
    void test_nodesStats() throws Exception {
        final String ingest = "{\"total\":{\"count\":3,\"time_in_millis\":4,\"current\":0,\"failed\":1},\"pipelines\":{"
                + "\"p1\":{\"count\":1,\"time_in_millis\":2,\"current\":0,\"failed\":0,\"processors\":["
                + "{\"set\":{\"type\":\"set\",\"stats\":{\"count\":1,\"time_in_millis\":2,\"current\":0,\"failed\":0}}}]},"
                + "\"p2\":{\"count\":2,\"time_in_millis\":2,\"current\":0,\"failed\":1,\"processors\":[]}}}";
        final String body = "{\"cluster_name\":\"c\",\"nodes\":{\"n\":{\"timestamp\":1,\"name\":\"a\",\"roles\":[\"data\"]," + "\"ingest\":"
                + ingest + ",\"indices\":{" + "\"segments\":{\"count\":2},\"merges\":{\"total\":3,\"warmer\":{\"ongoing_count\":-1}},"
                + "\"search\":{\"query_total\":4,\"request\":{\"took\":{\"time_in_millis\":5,\"current\":0,\"total\":6},"
                + "\"query\":{\"time_in_millis\":7,\"current\":1,\"total\":8}}}}}}}";
        try (final StubServer server = new StubServer(); final HttpClient client = server.newClient()) {
            server.respond(200, body);
            final NodesStatsResponse response = client.admin().cluster().prepareNodesStats().all().execute().actionGet(TIMEOUT);
            // Elasticsearch has no remote store statistics
            final Map<?, ?> node = (Map<?, ?>) ((Map<?, ?>) render(response).get("nodes")).get("n");
            assertEquals(toMap(ingest), node.get("ingest"));
            final Map<?, ?> indices = (Map<?, ?>) node.get("indices");
            assertEquals(2, ((Map<?, ?>) indices.get("segments")).get("count"));
            assertEquals(3, ((Map<?, ?>) indices.get("merges")).get("total"));
            final Map<?, ?> request = (Map<?, ?>) ((Map<?, ?>) indices.get("search")).get("request");
            assertEquals(Map.of("time_in_millis", 5, "current", 0, "total", 6), request.get("took"));
            assertEquals(Map.of("time_in_millis", 7, "current", 1, "total", 8), request.get("query"));
        }
    }

    @Test
    void test_nodesStats_path() throws Exception {
        assertEquals("/_nodes/stats", nodesStatsPath(new NodesStatsRequest()));
        // the engines do not know the metrics of the others
        assertEquals("/_nodes/stats", nodesStatsPath(new NodesStatsRequest().all()));
        assertEquals("/_nodes/stats/os", nodesStatsPath(new NodesStatsRequest().addMetric("os")));
        final NodesStatsRequest docs = new NodesStatsRequest().clear();
        docs.indices().set(CommonStatsFlags.Flag.Docs, true);
        assertEquals("/_nodes/stats/indices/docs", nodesStatsPath(docs));
    }

    private static String nodesStatsPath(final NodesStatsRequest request) throws IOException {
        try (final StubServer server = new StubServer(); final HttpClient client = server.newClient()) {
            server.respond(200, "{\"cluster_name\":\"c\",\"nodes\":{}}");
            client.admin().cluster().nodesStats(request).actionGet(TIMEOUT);
            return server.requests.get(0).uri().replaceFirst("\\?.*", "");
        }
    }

    @Test
    void test_wlmStats() throws Exception {
        final String node = "{\"DEFAULT_WORKLOAD_GROUP\":{\"total_completions\":%d,\"total_rejections\":1,\"total_cancellations\":2,"
                + "\"total_throttled\":0,\"total_would_throttle\":0,\"cpu\":{\"current_usage\":0.25,\"cancellations\":3,\"rejections\":4},"
                + "\"memory\":{\"current_usage\":0.5,\"cancellations\":5,\"rejections\":6},\"unknown\":{\"current_usage\":1.0}}}";
        // OpenSearch 2 has the property query_groups
        for (final String name : new String[] { "workload_groups", "query_groups" }) {
            final WlmStatsResponse response =
                    wlmStats("{\"_nodes\":{\"total\":2,\"successful\":2,\"failed\":0},\"cluster_name\":\"statsc\","
                            + "\"khwhgJUVS-qSG9Y8MryM1w\":{\"" + name + "\":" + node.formatted(15) + "},\"31L94JRdRlKxbl5lUK6vGA\":{\""
                            + name + "\":" + node.formatted(4) + "}}");
            assertEquals("statsc", response.getClusterName().value());
            assertEquals(2, response.getNodes().size());
            assertEquals("khwhgJUVS-qSG9Y8MryM1w", response.getNodes().get(0).getNode().getId());
            assertEquals(
                    Map.of("workload_groups",
                            Map.of("DEFAULT_WORKLOAD_GROUP",
                                    Map.of("total_completions", 15, "total_rejections", 1, "total_cancellations", 2, "cpu",
                                            Map.of("current_usage", 0.25, "cancellations", 3, "rejections", 4), "memory",
                                            Map.of("current_usage", 0.5, "cancellations", 5, "rejections", 6)))),
                    render(response).get("khwhgJUVS-qSG9Y8MryM1w"));
        }
    }

    @Test
    void test_remoteStoreStats() throws Exception {
        final String body = resource("remote_store_stats.json");
        final RemoteStoreStatsResponse response = remoteStoreStats(body);
        assertEquals(2, response.getTotalShards());
        assertEquals(2, response.getSuccessfulShards());
        final ShardRouting routing = response.groupByIndexAndShards().get("docs1").get(1).get(0).getShardRouting();
        assertTrue(routing.primary());
        assertEquals("IKL7J5U0TLKLwjHFGO0dEA", routing.currentNodeId());
        assertEquals(2, response.getRemoteStoreStats().length);
        assertEquals(toMap(body), toMap(response.toString()));
    }

    @Test
    void test_remoteStoreStats_downloads() throws Exception {
        final String body = "{\"_shards\":{\"total\":1,\"successful\":1,\"failed\":0},\"indices\":{\"a\":{\"shards\":{\"0\":[{"
                + "\"routing\":{\"state\":\"STARTED\",\"primary\":false,\"node\":\"n\"},\"segment\":{\"download\":{"
                + "\"last_sync_timestamp\":1,\"total_download_size\":{\"started_bytes\":2,\"succeeded_bytes\":3,\"failed_bytes\":4},"
                + "\"download_size_in_bytes\":{\"last_successful\":5,\"moving_avg\":6.5},"
                + "\"download_speed_in_bytes_per_sec\":{\"moving_avg\":7.5}},\"upload\":{}},\"translog\":{\"upload\":{},\"download\":{"
                + "\"last_successful_download_timestamp\":8,\"total_downloads\":{\"succeeded\":9},"
                + "\"total_download_size\":{\"succeeded_bytes\":10},\"total_download_time_in_millis\":11,"
                + "\"download_size_in_bytes\":{\"moving_avg\":12.5},\"download_speed_in_bytes_per_sec\":{\"moving_avg\":13.5},"
                + "\"download_time_in_millis\":{\"moving_avg\":14.5}}}}]}}}}";
        assertEquals(toMap(body), toMap(remoteStoreStats(body).toString()));
    }

    @Test
    void test_segmentReplicationStats() throws Exception {
        try (final StubServer server = new StubServer(); final HttpClient client = server.newClient()) {
            server.respond(200, "[{\"shardId\":\"[seg][0]\",\"target_node\":\"n1\",\"target_host\":\"172.22.0.2\","
                    + "\"checkpoints_behind\":\"1\",\"bytes_behind\":\"2048\",\"current_lag\":\"3\",\"last_completed_lag\":\"6\","
                    + "\"rejected_requests\":\"4\"},{\"shardId\":\"[seg][1]\",\"target_node\":\"n2\",\"target_host\":\"172.22.0.3\","
                    + "\"checkpoints_behind\":\"0\",\"bytes_behind\":\"0\",\"current_lag\":\"0\",\"last_completed_lag\":null,"
                    + "\"rejected_requests\":\"0\"},{\"shardId\":\"[seg][0]\",\"target_node\":\"n3\",\"target_host\":\"172.22.0.4\","
                    + "\"checkpoints_behind\":\"0\",\"bytes_behind\":\"0\",\"current_lag\":\"0\",\"last_completed_lag\":\"5\","
                    + "\"rejected_requests\":\"4\"}]");
            final SegmentReplicationStatsResponse response =
                    client.execute(SegmentReplicationStatsAction.INSTANCE, new SegmentReplicationStatsRequest("seg")).actionGet(TIMEOUT);
            final String uri = server.requests.get(0).uri();
            assertTrue(uri.contains("bytes=b") && uri.contains("time=ms"), uri);

            assertEquals(4, response.getReplicationStats().get("seg").get(0).getRejectedRequestCount());
            final List<?> shards = (List<?>) ((Map<?, ?>) toMap(response.toString()).get("seg")).get("primary_stats");
            assertEquals(2, shards.size());
            assertEquals(4, ((Map<?, ?>) shards.get(0)).get("rejected_requests"));
            final List<?> replicas = (List<?>) ((Map<?, ?>) shards.get(0)).get("replicas");
            assertEquals(2, replicas.size());
            assertTrue(
                    replicas.contains(Map.of("allocation_id", "_na_", "checkpoints_behind", 1, "bytes_behind", "2kb",
                            "current_replication_time", "0s", "current_replication_lag", "3ms", "last_completed_replication_time", "6ms")),
                    replicas.toString());

            server.respond(200, "[]");
            assertEquals(Map.of(), toMap(client.execute(SegmentReplicationStatsAction.INSTANCE, new SegmentReplicationStatsRequest())
                    .actionGet(TIMEOUT).toString()));
        }
    }

    private static IndicesStatsResponse indicesStats(final String body) throws IOException {
        try (final StubServer server = new StubServer(); final HttpClient client = server.newClient()) {
            server.respond(200, body);
            final IndicesStatsResponse response = client.admin().indices().prepareStats().execute().actionGet(TIMEOUT);
            final String uri = server.requests.get(0).uri();
            assertTrue(uri.contains("level=shards"), uri);
            return response;
        }
    }

    private static ClusterStatsResponse clusterStats(final String body) throws IOException {
        try (final StubServer server = new StubServer(); final HttpClient client = server.newClient()) {
            server.respond(200, body);
            return client.admin().cluster().prepareClusterStats().execute().actionGet(TIMEOUT);
        }
    }

    private static WlmStatsResponse wlmStats(final String body) throws IOException {
        try (final StubServer server = new StubServer(); final HttpClient client = server.newClient()) {
            server.respond(200, body);
            return client.execute(WlmStatsAction.INSTANCE, new WlmStatsRequest()).actionGet(TIMEOUT);
        }
    }

    private static RemoteStoreStatsResponse remoteStoreStats(final String body) throws IOException {
        try (final StubServer server = new StubServer(); final HttpClient client = server.newClient()) {
            server.respond(200, body);
            return client.execute(RemoteStoreStatsAction.INSTANCE, new RemoteStoreStatsRequest()).actionGet(TIMEOUT);
        }
    }

    private static Map<?, ?> index(final Map<String, Object> response, final String index) {
        return (Map<?, ?>) ((Map<?, ?>) response.get("indices")).get(index);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> shard(final Map<String, Object> response, final String index, final String shard) {
        return (Map<String, Object>) ((List<?>) ((Map<?, ?>) index(response, index).get("shards")).get(shard)).get(0);
    }

    private static Map<String, Object> render(final ToXContent response) throws IOException {
        try (final XContentBuilder builder = XContentFactory.jsonBuilder()) {
            if (response.isFragment()) {
                builder.startObject();
            }
            response.toXContent(builder, new ToXContent.MapParams(Map.of("level", "shards")));
            if (response.isFragment()) {
                builder.endObject();
            }
            return toMap(BytesReference.bytes(builder).utf8ToString());
        }
    }

    private static Map<String, Object> toMap(final String json) {
        return XContentHelper.convertToMap(new BytesArray(json), false, XContentType.JSON).v2();
    }

    /** Sorts the lists because the order of the names and the plugins is not kept. */
    private static Object sortLists(final Object value) {
        if (value instanceof final Map<?, ?> map) {
            final Map<Object, Object> result = new HashMap<>();
            map.forEach((key, item) -> result.put(key, sortLists(item)));
            return result;
        }
        if (value instanceof final List<?> list) {
            return list.stream().map(StatsResponseTest::sortLists).map(String::valueOf).sorted().toList();
        }
        return value;
    }

    private static String resource(final String name) throws IOException {
        try (final InputStream in = StatsResponseTest.class.getResourceAsStream("/stats/" + name)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
