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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.opensearch.action.admin.cluster.blockcache.PruneBlockCacheAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.blockcache.PruneBlockCacheRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.AddVotingConfigExclusionsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.AddVotingConfigExclusionsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.ClearVotingConfigExclusionsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.ClearVotingConfigExclusionsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.put.DecommissionAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.put.DecommissionRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.GetDeploymentResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.TransitionDeploymentAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.TransitionDeploymentRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.filecache.PruneFileCacheAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.filecache.PruneFileCacheRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.filecache.PruneFileCacheResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.reload.NodesReloadSecureSettingsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.reload.NodesReloadSecureSettingsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.reload.NodesReloadSecureSettingsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.list.ListDanglingIndicesAction;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.list.ListDanglingIndicesResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.readonly.AddIndexBlockResponse;
import org.codelibs.fesen.opensearch.cluster.decommission.DecommissionAttribute;
import org.codelibs.fesen.opensearch.cluster.deployment.Deployment;
import org.codelibs.fesen.opensearch.cluster.deployment.DeploymentState;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.json.JsonXContent;
import org.codelibs.fesen.opensearch.core.common.settings.SecureString;
import org.codelibs.fesen.opensearch.core.xcontent.DeprecationHandler;
import org.codelibs.fesen.opensearch.core.xcontent.NamedXContentRegistry;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.storage.action.tiering.CancelTieringAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.CancelTieringRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.HotToWarmTierAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.IndexTieringRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.WarmToHotTierAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.GetTieringStatusAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.ListTieringStatusAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.GetTieringStatusRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.GetTieringStatusResponse;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.ListTieringStatusRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.ListTieringStatusResponse;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.TieringStatus;
import org.junit.jupiter.api.Test;

/**
 * Tests the requests and the responses of the cluster APIs that a single test node cannot run in full.
 */
class HttpClusterApiActionsTest {

    private final HttpClient client = ActionTestUtils.testClient();

    private static XContentParser parser(final String json) throws IOException {
        return JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY, DeprecationHandler.IGNORE_DEPRECATIONS, json);
    }

    private static void assertRequest(final CurlRequest request, final String path, final Map<String, String> params, final String body) {
        final String url = ActionTestUtils.url(request);
        assertTrue(url.endsWith(path), url);
        assertEquals(params, ActionTestUtils.params(request));
        assertEquals(body, request.body());
    }

    @Test
    void test_tiering_requests() {
        final Map<String, String> timeouts = Map.of("timeout", "30s", "cluster_manager_timeout", "30s");
        assertRequest(
                new HttpHotToWarmTierAction(client, HotToWarmTierAction.INSTANCE).getCurlRequest(new IndexTieringRequest("warm", "a/b")),
                "/a%2Fb/_tier/warm", timeouts, null);
        assertRequest(new HttpWarmToHotTierAction(client, WarmToHotTierAction.INSTANCE).getCurlRequest(new IndexTieringRequest("hot", "a")),
                "/a/_tier/hot", timeouts, null);
        assertRequest(new HttpCancelTieringAction(client, CancelTieringAction.INSTANCE).getCurlRequest(new CancelTieringRequest("a")),
                "/_tier/_cancel/a", timeouts, null);
        final HttpGetTieringStatusAction get = new HttpGetTieringStatusAction(client, GetTieringStatusAction.INSTANCE);
        assertRequest(get.getCurlRequest(new GetTieringStatusRequest("a")), "/a/_tier", Map.of(), null);
        assertRequest(get.getCurlRequest(new GetTieringStatusRequest("a", true)), "/a/_tier", Map.of("detailed", "true"), null);
        final HttpListTieringStatusAction list = new HttpListTieringStatusAction(client, ListTieringStatusAction.INSTANCE);
        assertRequest(list.getCurlRequest(new ListTieringStatusRequest()), "/_tier/all", Map.of("format", "json"), null);
        assertRequest(list.getCurlRequest(new ListTieringStatusRequest("warm")), "/_tier/all", Map.of("format", "json", "target", "_warm"),
                null);
    }

    @Test
    void test_tiering_responses() throws IOException {
        final TieringStatus status = GetTieringStatusResponse.fromXContent(parser("""
                {"tiering_status":{"index":"a","state":"RUNNING_SHARD_RELOCATION","source":"HOT","target":"WARM","start_time":12,
                "shard_level_status":{"running":1,"total":2,"shard_relocation_status":[{"source_shard_id":1,"relocating_node_id":"n"}]}}}
                """)).getTieringStatus();
        assertEquals("a", status.getIndexName());
        assertEquals("WARM", status.getTarget());
        assertEquals(12L, status.getStartTime());
        assertEquals(Map.of("running", 1, "total", 2), status.getShardLevelStatus().getShardLevelCounters());
        assertEquals(1, status.getShardLevelStatus().getOngoingShards().size());
        final List<TieringStatus> list = ListTieringStatusResponse
                .fromXContent(parser("[{\"index\":\"a\",\"state\":\"PENDING\",\"source\":\"HOT\",\"target\":\"WARM\"}]"))
                .getTieringStatusList();
        assertEquals(1, list.size());
        assertEquals("PENDING", list.get(0).getStatus());
    }

    @Test
    void test_restoreRemoteStore() throws IOException {
        final HttpRestoreRemoteStoreAction action = new HttpRestoreRemoteStoreAction(client, RestoreRemoteStoreAction.INSTANCE);
        final RestoreRemoteStoreRequest request = new RestoreRemoteStoreRequest().indices("a", "b");
        assertRequest(action.getCurlRequest(request), "/_remotestore/_restore", Map.of("cluster_manager_timeout", "30s"),
                "{\"indices\":[\"a\",\"b\"]}");
        request.waitForCompletion(true);
        request.restoreAllShards(true);
        assertEquals(Map.of("cluster_manager_timeout", "30s", "wait_for_completion", "true", "restore_all_shards", "true"),
                ActionTestUtils.params(action.getCurlRequest(request)));
        assertEquals(1, RestoreRemoteStoreResponse.fromXContent(parser("""
                {"remote_store":{"snapshot":"remote_store","indices":["a"],"shards":{"total":1,"failed":0,"successful":1}}}
                """)).getRestoreInfo().totalShards());
        assertNull(RestoreRemoteStoreResponse.fromXContent(parser("{\"accepted\":true}")).getRestoreInfo());
    }

    @Test
    void test_prune() throws IOException {
        final HttpPruneFileCacheAction file = new HttpPruneFileCacheAction(client, PruneFileCacheAction.INSTANCE);
        assertRequest(file.getCurlRequest(new PruneFileCacheRequest("n1", "n2")), "/_filecache/prune", Map.of("nodes", "n1,n2"), null);
        final PruneFileCacheResponse response = file.fromXContent(parser("""
                {"acknowledged":true,"total_pruned_bytes":5,"summary":{"total_nodes_targeted":2,"successful_nodes":1,"failed_nodes":1},
                "nodes":{"n1":{"name":"node1","pruned_bytes":5,"cache_capacity":10}},
                "failures":[{"node_id":"n2","reason":"Failed node [n2]","caused_by":"IllegalStateException"}]}
                """));
        assertEquals(5L, response.getTotalPrunedBytes());
        assertEquals("node1", response.getNodesMap().get("n1").getNode().getName());
        assertEquals("n2", response.failures().get(0).nodeId());
        assertTrue(response.hasFailures());

        final HttpPruneBlockCacheAction block = new HttpPruneBlockCacheAction(client, PruneBlockCacheAction.INSTANCE);
        assertRequest(block.getCurlRequest(new PruneBlockCacheRequest()), "/_blockcache/prune", Map.of(), null);
        assertTrue(block.fromXContent(parser("{\"nodes\":{\"n1\":{\"name\":\"node1\",\"cleared\":true}}}")).getNodes().get(0).isCleared());
    }

    @Test
    void test_reloadSecureSettings() throws IOException {
        final HttpNodesReloadSecureSettingsAction action =
                new HttpNodesReloadSecureSettingsAction(client, NodesReloadSecureSettingsAction.INSTANCE);
        assertRequest(action.getCurlRequest(new NodesReloadSecureSettingsRequest()), "/_nodes/reload_secure_settings", Map.of(), null);
        final NodesReloadSecureSettingsRequest request = new NodesReloadSecureSettingsRequest("n1");
        request.setSecureStorePassword(new SecureString("secret".toCharArray()));
        assertRequest(action.getCurlRequest(request), "/_nodes/n1/reload_secure_settings", Map.of(),
                "{\"secure_settings_password\":\"secret\"}");
        final NodesReloadSecureSettingsResponse response = action.fromXContent(parser("""
                {"_nodes":{"total":2,"successful":1,"failed":1,"failures":[{"type":"failed_node_exception","reason":"Failed node [n2]",
                "node_id":"n2","caused_by":{"type":"timeout","reason":"slow"}}]},"cluster_name":"c",
                "nodes":{"n1":{"name":"node1","reload_exception":{"type":"security_exception","reason":"wrong"}}}}
                """));
        assertEquals("c", response.getClusterName().value());
        assertTrue(response.getNodes().get(0).reloadException().getMessage().contains("wrong"));
        assertTrue(response.failures().get(0).getCause().getMessage().contains("slow"));
    }

    @Test
    void test_listDanglingIndices() throws IOException {
        final ListDanglingIndicesResponse response =
                new HttpListDanglingIndicesAction(client, ListDanglingIndicesAction.INSTANCE).fromXContent(parser("""
                        {"_nodes":{"total":2,"successful":2,"failed":0},"cluster_name":"c","dangling_indices":[
                        {"index_name":"a","index_uuid":"u1","creation_date_millis":10,"node_ids":["n1","n2"]},
                        {"index_name":"b","index_uuid":"u2","creation_date_millis":20,"node_ids":["n2"]}]}
                        """));
        assertEquals(1, response.getNodesMap().get("n1").getDanglingIndices().size());
        assertEquals(2, response.getNodesMap().get("n2").getDanglingIndices().size());
        assertEquals("u2", response.getNodesMap().get("n2").getDanglingIndices().get(1).getIndexUUID());
        assertEquals(10L, response.getNodesMap().get("n1").getDanglingIndices().get(0).getCreationDateMillis());
    }

    @Test
    void test_addIndexBlock_failures() throws IOException {
        final AddIndexBlockResponse response = AddIndexBlockResponse.fromXContent(parser("""
                {"acknowledged":false,"shards_acknowledged":false,"indices":[
                {"name":"a","exception":{"error":{"root_cause":[],"type":"index_not_found_exception","reason":"no such index"}}},
                {"name":"b","failed_shards":[{"id":"0","failures":[{"node":"n1","shard":0,"index":"b","status":"INTERNAL_SERVER_ERROR",
                "reason":{"type":"illegal_state_exception","reason":"busy"}}]}]},{"name":"c","blocked":true}]}
                """));
        assertFalse(response.isAcknowledged());
        assertTrue(response.getIndices().get(0).getException().getMessage().contains("no such index"));
        assertTrue(response.getIndices().get(1).getShards()[0].getFailures()[0].getCause().getMessage().contains("busy"));
        assertEquals("n1", response.getIndices().get(1).getShards()[0].getFailures()[0].getNodeId());
        assertTrue(response.getIndices().get(1).hasFailures());
        assertFalse(response.getIndices().get(2).hasFailures());
    }

    @Test
    void test_votingConfigExclusions() {
        final HttpAddVotingConfigExclusionsAction add =
                new HttpAddVotingConfigExclusionsAction(client, AddVotingConfigExclusionsAction.INSTANCE);
        assertRequest(add.getCurlRequest(new AddVotingConfigExclusionsRequest("n1", "n2")), "/_cluster/voting_config_exclusions",
                Map.of("node_names", "n1,n2", "timeout", "30s"), null);
        final HttpClearVotingConfigExclusionsAction clear =
                new HttpClearVotingConfigExclusionsAction(client, ClearVotingConfigExclusionsAction.INSTANCE);
        assertRequest(clear.getCurlRequest(new ClearVotingConfigExclusionsRequest()), "/_cluster/voting_config_exclusions", Map.of(), null);
    }

    @Test
    void test_deployment() throws IOException {
        final HttpTransitionDeploymentAction action = new HttpTransitionDeploymentAction(client, TransitionDeploymentAction.INSTANCE);
        assertRequest(action.getCurlRequest(
                new TransitionDeploymentRequest().deploymentId("d").targetState(DeploymentState.DRAIN).attributes(Map.of("zone", "a"))),
                "/_cluster/deployment/d/drain", Map.of(), "{\"attributes\":{\"zone\":\"a\"}}");
        final Deployment deployment = GetDeploymentResponse
                .fromXContent(parser("{\"deployments\":{\"d\":{\"state\":\"DRAIN\",\"attributes\":{\"zone\":\"a\"}}}}")).getDeployments()
                .get("d");
        assertEquals(DeploymentState.DRAIN, deployment.getState());
        assertEquals(Map.of("zone", "a"), deployment.getNodeAttributes());
    }

    @Test
    void test_decommission() {
        final HttpDecommissionAction action = new HttpDecommissionAction(client, DecommissionAction.INSTANCE);
        final DecommissionRequest request = new DecommissionRequest(new DecommissionAttribute("zone", "a"));
        assertRequest(action.getCurlRequest(request), "/_cluster/decommission/awareness/zone/a", Map.of(), null);
        assertEquals(Map.of("delay_timeout", "5s"),
                ActionTestUtils.params(action.getCurlRequest(request.setDelayTimeout(TimeValue.timeValueSeconds(5)))));
        assertEquals(Map.of("no_delay", "true"), ActionTestUtils.params(action.getCurlRequest(request.setNoDelay(true))));
    }
}
