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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.opensearch.action.admin.cluster.allocation.ClusterAllocationExplainAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.allocation.ClusterAllocationExplainRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.health.ClusterHealthAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.health.ClusterHealthRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.list.ListTasksAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.PutStoredScriptAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.PutStoredScriptRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.cache.clear.ClearIndicesCacheAction;
import org.codelibs.fesen.opensearch.action.admin.indices.cache.clear.ClearIndicesCacheRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.exists.indices.IndicesExistsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.exists.indices.IndicesExistsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.get.GetIndexAction;
import org.codelibs.fesen.opensearch.action.admin.indices.get.GetIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsRequest;
import org.codelibs.fesen.opensearch.action.search.SearchAction;
import org.codelibs.fesen.opensearch.action.search.SearchRequest;
import org.codelibs.fesen.opensearch.action.support.PlainActionFuture;
import org.codelibs.fesen.opensearch.action.update.UpdateAction;
import org.codelibs.fesen.opensearch.action.update.UpdateRequest;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.core.tasks.TaskId;
import org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryAction;
import org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryRequest;
import org.codelibs.fesen.opensearch.index.reindex.ReindexAction;
import org.codelibs.fesen.opensearch.index.reindex.ReindexRequest;
import org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryAction;
import org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryRequest;
import org.junit.jupiter.api.Test;

class HttpRequestOptionsTest {

    private final HttpClient client = ActionTestUtils.testClient();

    private static void assertParams(final CurlRequest request, final Map<String, String> expected) {
        final Map<String, String> params = ActionTestUtils.params(request);
        expected.forEach((name, value) -> assertEquals(value, params.get(name), name));
    }

    private static void assertNoParams(final CurlRequest request, final String... names) {
        final Map<String, String> params = ActionTestUtils.params(request);
        for (final String name : names) {
            assertFalse(params.containsKey(name), name);
        }
    }

    @Test
    void test_clusterHealth() {
        final HttpClusterHealthAction action = new HttpClusterHealthAction(client, ClusterHealthAction.INSTANCE);
        assertNoParams(action.getCurlRequest(new ClusterHealthRequest()), "level", "local", "awareness_attribute",
                "ensure_node_weighed_in");
        final ClusterHealthRequest request = new ClusterHealthRequest();
        request.setLevel("awareness_attributes");
        request.setAwarenessAttribute("zone");
        request.ensureNodeWeighedIn(true);
        request.local(true);
        assertParams(action.getCurlRequest(request),
                Map.of("level", "awareness_attributes", "awareness_attribute", "zone", "ensure_node_weighed_in", "true", "local", "true"));
    }

    @Test
    void test_local() {
        final HttpClusterStateAction state = new HttpClusterStateAction(client, ClusterStateAction.INSTANCE);
        assertNoParams(state.getCurlRequest(new ClusterStateRequest()), "local");
        assertParams(state.getCurlRequest(new ClusterStateRequest().local(true)), Map.of("local", "true"));
        final HttpGetIndexAction index = new HttpGetIndexAction(client, GetIndexAction.INSTANCE);
        assertNoParams(index.getCurlRequest(new GetIndexRequest().indices("i")), "local");
        assertParams(index.getCurlRequest(new GetIndexRequest().indices("i").local(true)), Map.of("local", "true"));
        final HttpIndicesExistsAction exists = new HttpIndicesExistsAction(client, IndicesExistsAction.INSTANCE);
        assertNoParams(exists.getCurlRequest(new IndicesExistsRequest("i")), "local");
        assertParams(exists.getCurlRequest(new IndicesExistsRequest("i").local(true)), Map.of("local", "true"));
        final HttpClusterSearchShardsAction shards = new HttpClusterSearchShardsAction(client, ClusterSearchShardsAction.INSTANCE);
        assertNoParams(shards.getCurlRequest(new ClusterSearchShardsRequest("i")), "local");
        assertParams(shards.getCurlRequest(new ClusterSearchShardsRequest("i").local(true)), Map.of("local", "true"));
    }

    @Test
    void test_requireAlias() {
        final HttpReindexAction reindex = new HttpReindexAction(client, ReindexAction.INSTANCE);
        final ReindexRequest reindexRequest = new ReindexRequest().setSourceIndices("a").setDestIndex("b");
        assertNoParams(reindex.getCurlRequest(reindexRequest), "require_alias");
        assertParams(reindex.getCurlRequest(reindexRequest.setRequireAlias(true)), Map.of("require_alias", "true"));
        final HttpUpdateAction update = new HttpUpdateAction(client, UpdateAction.INSTANCE);
        assertNoParams(update.getCurlRequest(new UpdateRequest("a", "1")), "require_alias");
        assertParams(update.getCurlRequest(new UpdateRequest("a", "1").setRequireAlias(true)), Map.of("require_alias", "true"));
    }

    @Test
    void test_allocationExplain_currentNode() {
        final HttpClusterAllocationExplainAction action =
                new HttpClusterAllocationExplainAction(client, ClusterAllocationExplainAction.INSTANCE);
        final ClusterAllocationExplainRequest request = new ClusterAllocationExplainRequest().setIndex("a").setShard(0).setPrimary(false);
        assertFalse(action.getCurlRequest(request).body().contains("current_node"));
        assertTrue(action.getCurlRequest(request.setCurrentNode("n1")).body().contains("\"current_node\":\"n1\""));
    }

    @Test
    void test_tasks() {
        final HttpCancelTasksAction cancel = new HttpCancelTasksAction(client, CancelTasksAction.INSTANCE);
        assertNoParams(cancel.getCurlRequest(new CancelTasksRequest()), "wait_for_completion");
        final CancelTasksRequest request = new CancelTasksRequest();
        request.setWaitForCompletion(true);
        assertParams(cancel.getCurlRequest(request), Map.of("wait_for_completion", "true"));

        final HttpListTasksAction list = new HttpListTasksAction(client, ListTasksAction.INSTANCE);
        assertNoParams(list.getCurlRequest(new ListTasksRequest()), "timeout");
        final PlainActionFuture<ListTasksResponse> future = PlainActionFuture.newFuture();
        list.execute(new ListTasksRequest().setTaskId(new TaskId("n1", 1)), future);
        assertThrows(IllegalArgumentException.class, future::actionGet);
        assertParams(list.getCurlRequest(new ListTasksRequest().setTimeout(TimeValue.timeValueMillis(1500))), Map.of("timeout", "1500ms"));
    }

    @Test
    void test_indices() {
        final HttpClearIndicesCacheAction cache = new HttpClearIndicesCacheAction(client, ClearIndicesCacheAction.INSTANCE);
        assertNoParams(cache.getCurlRequest(new ClearIndicesCacheRequest()), "file");
        assertParams(cache.getCurlRequest(new ClearIndicesCacheRequest().fileCache(true)), Map.of("file", "true"));

        final HttpIndicesStatsAction stats = new HttpIndicesStatsAction(client, IndicesStatsAction.INSTANCE);
        assertNoParams(stats.getCurlRequest(new IndicesStatsRequest()), "timeout");
        assertParams(stats.getCurlRequest(new IndicesStatsRequest().timeout(TimeValue.timeValueSeconds(5))), Map.of("timeout", "5s"));
    }

    @Test
    void test_putStoredScript_context() {
        final HttpPutStoredScriptAction action = new HttpPutStoredScriptAction(client, PutStoredScriptAction.INSTANCE);
        assertTrue(ActionTestUtils.url(action.getCurlRequest(new PutStoredScriptRequest().id("a"))).endsWith("/_scripts/a"));
        assertTrue(ActionTestUtils.url(action.getCurlRequest(new PutStoredScriptRequest().id("a").context("score")))
                .endsWith("/_scripts/a/score"));
    }

    @Test
    void test_search() {
        final HttpSearchAction action = new HttpSearchAction(client, SearchAction.INSTANCE);
        assertNoParams(action.getCurlRequest(new SearchRequest()), "search_pipeline", "cancel_after_time_interval", "phase_took");
        final SearchRequest request = new SearchRequest().pipeline("p");
        request.setCancelAfterTimeInterval(TimeValue.timeValueSeconds(30));
        request.setPhaseTook(false);
        assertParams(action.getCurlRequest(request),
                Map.of("search_pipeline", "p", "cancel_after_time_interval", "30s", "phase_took", "false"));
    }

    @Test
    void test_byQuery() {
        final HttpUpdateByQueryAction update = new HttpUpdateByQueryAction(client, UpdateByQueryAction.INSTANCE);
        assertNoParams(update.getCurlRequest(new UpdateByQueryRequest("i")), "scroll", "scroll_size");
        final UpdateByQueryRequest updateRequest = new UpdateByQueryRequest("i");
        updateRequest.setBatchSize(10).setScroll(TimeValue.timeValueMinutes(1));
        assertParams(update.getCurlRequest(updateRequest), Map.of("scroll", "1m", "scroll_size", "10"));

        final HttpDeleteByQueryAction delete = new HttpDeleteByQueryAction(client, DeleteByQueryAction.INSTANCE);
        assertNoParams(delete.getCurlRequest(new DeleteByQueryRequest("i")), "scroll", "scroll_size");
        final DeleteByQueryRequest deleteRequest = new DeleteByQueryRequest("i");
        deleteRequest.setBatchSize(10).setScroll(TimeValue.timeValueMinutes(1));
        assertParams(delete.getCurlRequest(deleteRequest), Map.of("scroll", "1m", "scroll_size", "10"));
    }
}
