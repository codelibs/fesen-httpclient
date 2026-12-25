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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.codelibs.fesen.client.EngineInfo.EngineType;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.admin.cluster.blockcache.PruneBlockCacheAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.blockcache.PruneBlockCacheRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.AddVotingConfigExclusionsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.AddVotingConfigExclusionsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.ClearVotingConfigExclusionsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.ClearVotingConfigExclusionsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.get.GetDecommissionStateRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.put.DecommissionRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.GetDeploymentAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.GetDeploymentRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.filecache.PruneFileCacheAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.filecache.PruneFileCacheRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.reload.NodesReloadSecureSettingsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.get.ClusterGetWeightedRoutingResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetScriptContextAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetScriptContextRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetScriptLanguageAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetScriptLanguageRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.delete.DeleteDanglingIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.import_index.ImportDanglingIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.list.ListDanglingIndicesRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.list.ListDanglingIndicesResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.readonly.AddIndexBlockResponse;
import org.codelibs.fesen.opensearch.action.search.DeleteSearchPipelineRequest;
import org.codelibs.fesen.opensearch.action.search.GetSearchPipelineRequest;
import org.codelibs.fesen.opensearch.action.search.PutSearchPipelineRequest;
import org.codelibs.fesen.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.codelibs.fesen.opensearch.cluster.decommission.DecommissionAttribute;
import org.codelibs.fesen.opensearch.cluster.metadata.IndexMetadata.APIBlock;
import org.codelibs.fesen.opensearch.cluster.routing.WeightedRouting;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesArray;
import org.codelibs.fesen.opensearch.search.pipeline.PipelineConfiguration;
import org.codelibs.fesen.opensearch.transport.client.ClusterAdminClient;

/**
 * Checks, shared by the integration tests of every engine, of the APIs that manage the cluster.
 */
final class ClusterApiChecks {

    private static final TimeValue TIMEOUT = TimeValue.timeValueMinutes(1);

    private static final String INDEX = "test_cluster_api";

    private static final String REPOSITORY = "test_cluster_api_repo";

    private static final String PIPELINE = "test_cluster_api_pipeline";

    private ClusterApiChecks() {
    }

    static void check(final HttpClient client) throws IOException {
        final EngineType type = client.getEngineInfo().getType();
        client.prepareIndex().setIndex(INDEX).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE).setSource("{}", XContentType.JSON)
                .execute().actionGet(TIMEOUT);
        checkSnapshots(client);
        checkBlock(client);
        checkScripts(client, type);

        final ListDanglingIndicesResponse dangling =
                client.admin().cluster().listDanglingIndices(new ListDanglingIndicesRequest()).actionGet(TIMEOUT);
        assertTrue(dangling.getNodes().isEmpty());
        assertFalse(dangling.getClusterName().value().isEmpty());
        assertThrows(OpenSearchException.class,
                () -> client.admin().cluster().importDanglingIndex(new ImportDanglingIndexRequest("unknown", true)).actionGet(TIMEOUT));
        assertThrows(OpenSearchException.class,
                () -> client.admin().cluster().deleteDanglingIndex(new DeleteDanglingIndexRequest("unknown", true)).actionGet(TIMEOUT));

        client.execute(AddVotingConfigExclusionsAction.INSTANCE, new AddVotingConfigExclusionsRequest("unknown_node")).actionGet(TIMEOUT);
        final ClearVotingConfigExclusionsRequest clear = new ClearVotingConfigExclusionsRequest();
        clear.setWaitForRemoval(false);
        client.execute(ClearVotingConfigExclusionsAction.INSTANCE, clear).actionGet(TIMEOUT);

        final NodesReloadSecureSettingsResponse reload =
                client.admin().cluster().prepareReloadSecureSettings().execute().actionGet(TIMEOUT);
        assertEquals(1, reload.getNodes().size());
        assertNull(reload.getNodes().get(0).reloadException());
        assertTrue(reload.failures().isEmpty());

        if (type == EngineType.OPENSEARCH3) {
            assertTrue(client.execute(PruneFileCacheAction.INSTANCE, new PruneFileCacheRequest()).actionGet(TIMEOUT).failures().isEmpty());
            assertTrue(
                    client.execute(PruneBlockCacheAction.INSTANCE, new PruneBlockCacheRequest()).actionGet(TIMEOUT).failures().isEmpty());
            assertTrue(
                    client.execute(GetDeploymentAction.INSTANCE, new GetDeploymentRequest()).actionGet(TIMEOUT).getDeployments().isEmpty());
        }
        if (type == EngineType.OPENSEARCH2 || type == EngineType.OPENSEARCH3) {
            checkSearchPipeline(client);
            checkAwareness(client);
        }
    }

    private static void checkSnapshots(final HttpClient client) {
        final ClusterAdminClient cluster = client.admin().cluster();
        cluster.preparePutRepository(REPOSITORY).setType("fs")
                .setSettings(Settings.builder().put("location", "/tmp/repo/" + REPOSITORY).build()).execute().actionGet(TIMEOUT);
        cluster.prepareCreateSnapshot(REPOSITORY, "source").setWaitForCompletion(true).setIndices(INDEX).execute().actionGet(TIMEOUT);
        assertTrue(cluster.prepareCloneSnapshot(REPOSITORY, "source", "target").setIndices(INDEX).execute().actionGet(TIMEOUT)
                .isAcknowledged());
        assertEquals(2, cluster.prepareGetSnapshots(REPOSITORY).execute().actionGet(TIMEOUT).getSnapshots().size());
        assertEquals(0, cluster.prepareCleanupRepository(REPOSITORY).execute().actionGet(TIMEOUT).result().blobs());
        cluster.prepareDeleteSnapshot(REPOSITORY, "source").execute().actionGet(TIMEOUT);
        cluster.prepareDeleteSnapshot(REPOSITORY, "target").execute().actionGet(TIMEOUT);
        cluster.prepareDeleteRepository(REPOSITORY).execute().actionGet(TIMEOUT);
    }

    private static void checkBlock(final HttpClient client) {
        final AddIndexBlockResponse response = client.admin().indices().prepareAddBlock(APIBlock.WRITE, INDEX).execute().actionGet(TIMEOUT);
        assertTrue(response.isAcknowledged());
        assertTrue(response.isShardsAcknowledged());
        assertEquals(INDEX, response.getIndices().get(0).getIndex().getName());
        assertFalse(response.getIndices().get(0).hasFailures());
        assertThrows(OpenSearchException.class,
                () -> client.prepareIndex().setIndex(INDEX).setSource("{}", XContentType.JSON).execute().actionGet(TIMEOUT));
    }

    private static void checkScripts(final HttpClient client, final EngineType type) {
        assertTrue(client.execute(GetScriptContextAction.INSTANCE, new GetScriptContextRequest()).actionGet(TIMEOUT).getContexts()
                .containsKey("score"));
        if (type != EngineType.OPENSEARCH1) { // it always answers with a NullPointerException
            assertTrue(client.execute(GetScriptLanguageAction.INSTANCE, new GetScriptLanguageRequest())
                    .actionGet(TIMEOUT).info.languageContexts.containsKey("painless"));
        }
    }

    private static void checkSearchPipeline(final HttpClient client) {
        final ClusterAdminClient cluster = client.admin().cluster();
        assertTrue(cluster
                .putSearchPipeline(new PutSearchPipelineRequest(PIPELINE,
                        new BytesArray("{\"request_processors\":[{\"filter_query\":{\"query\":{\"match_none\":{}}}}]}"), XContentType.JSON))
                .actionGet(TIMEOUT).isAcknowledged());
        final List<PipelineConfiguration> pipelines =
                cluster.getSearchPipeline(new GetSearchPipelineRequest(PIPELINE)).actionGet(TIMEOUT).pipelines();
        assertEquals(1, pipelines.size());
        assertTrue(pipelines.get(0).getConfigAsMap().containsKey("request_processors"));
        assertTrue(cluster.getSearchPipeline(new GetSearchPipelineRequest("unknown")).actionGet(TIMEOUT).pipelines().isEmpty());
        assertTrue(cluster.deleteSearchPipeline(new DeleteSearchPipelineRequest(PIPELINE)).actionGet(TIMEOUT).isAcknowledged());
        assertTrue(cluster.getSearchPipeline(new GetSearchPipelineRequest()).actionGet(TIMEOUT).pipelines().isEmpty());
    }

    private static void checkAwareness(final HttpClient client) {
        final ClusterAdminClient cluster = client.admin().cluster();
        final String prefix = "cluster.routing.allocation.awareness.";
        cluster.prepareUpdateSettings()
                .setTransientSettings(
                        Settings.builder().put(prefix + "attributes", "zone").put(prefix + "force.zone.values", "a,b,c").build())
                .execute().actionGet(TIMEOUT);
        try {
            assertTrue(
                    cluster.prepareWeightedRouting().setWeightedRouting(new WeightedRouting("zone", Map.of("a", 1.0, "b", 1.0, "c", 0.0)))
                            .setVersion(-1).execute().actionGet(TIMEOUT).isAcknowledged());
            final ClusterGetWeightedRoutingResponse weights =
                    cluster.prepareGetWeightedRouting().setAwarenessAttribute("zone").execute().actionGet(TIMEOUT);
            assertEquals(Map.of("a", 1.0, "b", 1.0, "c", 0.0), weights.weights().weights());

            assertNull(cluster.getDecommissionState(new GetDecommissionStateRequest("zone")).actionGet(TIMEOUT).getDecommissionStatus());
            // the only node is not in the zone, so there is nothing to decommission
            assertThrows(OpenSearchException.class, () -> cluster
                    .decommission(new DecommissionRequest(new DecommissionAttribute("zone", "c")).setNoDelay(true)).actionGet(TIMEOUT));
            assertTrue(cluster.prepareDeleteDecommissionRequest().execute().actionGet(TIMEOUT).isAcknowledged());

            assertTrue(cluster.prepareDeleteWeightedRouting().setAwarenessAttribute("zone").setVersion(weights.getVersion()).execute()
                    .actionGet(TIMEOUT).isAcknowledged());
        } finally {
            cluster.prepareUpdateSettings()
                    .setTransientSettings(Settings.builder().putNull(prefix + "attributes").putNull(prefix + "force.zone.values").build())
                    .execute().actionGet(TIMEOUT);
        }
    }
}
