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
import java.util.Set;

import org.codelibs.fesen.client.util.XContentUtils;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.recovery.RecoveryResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresAction;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresRequest;
import org.codelibs.fesen.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.codelibs.fesen.opensearch.cluster.ClusterState;
import org.codelibs.fesen.opensearch.cluster.block.ClusterBlockLevel;
import org.codelibs.fesen.opensearch.cluster.metadata.IndexMetadata;
import org.codelibs.fesen.opensearch.cluster.metadata.IndexMetadata.APIBlock;
import org.codelibs.fesen.opensearch.cluster.node.DiscoveryNode;
import org.codelibs.fesen.opensearch.cluster.routing.RecoverySource;
import org.codelibs.fesen.opensearch.cluster.routing.ShardRouting;
import org.codelibs.fesen.opensearch.cluster.routing.UnassignedInfo;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentHelper;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesArray;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent;

/**
 * Checks, shared by the integration tests of every engine, of the APIs that return the state of the shards.
 */
final class ShardChecks {

    private static final TimeValue TIMEOUT = TimeValue.timeValueMinutes(1);

    private static final String INDEX = "test_shards";

    private static final String ALIAS = "test_shards_alias";

    private static final String TEMPLATE = "test_shards_template";

    private ShardChecks() {
    }

    /**
     * Checks an index that has a primary and, because there is only one node, an unassigned replica.
     *
     * @param client the client
     */
    static void check(final HttpClient client) {
        client.admin().indices().prepareCreate(INDEX)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 1))
                .setMapping("{\"properties\":{\"f\":{\"type\":\"keyword\"}}}").execute().actionGet(TIMEOUT);
        try {
            client.admin().indices().prepareAliases().addAlias(INDEX, ALIAS, "{\"term\":{\"f\":\"a\"}}").execute().actionGet(TIMEOUT);
            client.prepareIndex().setIndex(INDEX).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                    .setSource("{\"f\":\"a\"}", XContentType.JSON).execute().actionGet(TIMEOUT);
            final DiscoveryNode node = checkSearchShards(client);
            checkRecovery(client, node);
            checkShardStores(client, node);
            checkClusterState(client, node);
        } finally {
            client.admin().indices().prepareDelete(INDEX).execute().actionGet(TIMEOUT);
        }
    }

    private static DiscoveryNode checkSearchShards(final HttpClient client) {
        final ClusterSearchShardsResponse response = client.admin().cluster().prepareSearchShards(ALIAS).execute().actionGet(TIMEOUT);
        assertEquals(1, response.getNodes().length);
        final DiscoveryNode node = response.getNodes()[0];
        assertFalse(node.getName().isEmpty());
        assertTrue(node.getAddress().toString().endsWith(":9300"), node::toString);
        if (!client.getEngineInfo().isOpenSearchAtLeast(1, 0)) {
            assertTrue(node.isDataNode());
            assertTrue(node.isClusterManagerNode());
        }

        assertEquals(1, response.getGroups().length);
        final ShardRouting[] shards = response.getGroups()[0].getShards();
        assertEquals(1, shards.length);
        assertTrue(shards[0].started());
        assertTrue(shards[0].primary());
        assertEquals(INDEX, shards[0].getIndexName());
        assertEquals(0, shards[0].id());
        assertEquals(node.getId(), shards[0].currentNodeId());
        assertNotNull(shards[0].allocationId().getId());

        final Map<String, Object> index = object(object(toMap(response), "indices"), INDEX);
        assertEquals(List.of(ALIAS), index.get("aliases"));
        assertTrue(index.containsKey("filter"));
        return node;
    }

    @SuppressWarnings("unchecked")
    private static void checkRecovery(final HttpClient client, final DiscoveryNode node) {
        final RecoveryResponse response = client.admin().indices().prepareRecoveries(INDEX).execute().actionGet(TIMEOUT);
        assertEquals(1, response.getTotalShards());
        assertTrue(response.hasRecoveries());
        final Map<String, Object> shard = ((List<Map<String, Object>>) object(toMap(response), INDEX).get("shards")).get(0);
        assertEquals(0, shard.get("id"));
        assertEquals("EMPTY_STORE", shard.get("type"));
        assertEquals("DONE", shard.get("stage"));
        assertEquals(true, shard.get("primary"));
        assertTrue((Long) shard.get("start_time_in_millis") > 0);
        assertTrue((Long) shard.get("stop_time_in_millis") >= (Long) shard.get("start_time_in_millis"));
        assertEquals(node.getId(), object(shard, "target").get("id"));
        assertEquals(node.getName(), object(shard, "target").get("name"));
        assertEquals(node.getAddress().toString(), object(shard, "target").get("transport_address"));
        assertEquals(0, object(object(shard, "index"), "files").get("recovered"));
        assertEquals("100.0%", object(shard, "translog").get("percent"));
    }

    @SuppressWarnings("unchecked")
    private static void checkShardStores(final HttpClient client, final DiscoveryNode node) {
        final Map<String, Object> response = toMap(client
                .execute(IndicesShardStoresAction.INSTANCE, new IndicesShardStoresRequest(INDEX).shardStatuses("all")).actionGet(TIMEOUT));
        assertNull(response.get("failures"));
        final Map<String, Object> shard = object(object(object(object(response, "indices"), INDEX), "shards"), "0");
        final List<Map<String, Object>> stores = (List<Map<String, Object>>) shard.get("stores");
        assertEquals(1, stores.size());
        assertEquals("primary", stores.get(0).get("allocation"));
        assertNotNull(stores.get(0).get("allocation_id"));
        assertNull(stores.get(0).get("store_exception"));
        assertEquals(node.getName(), object(stores.get(0), node.getId()).get("name"));
        assertEquals(node.getEphemeralId(), object(stores.get(0), node.getId()).get("ephemeral_id"));
    }

    private static void checkClusterState(final HttpClient client, final DiscoveryNode node) {
        client.admin().indices().preparePutTemplate(TEMPLATE).setPatterns(List.of(TEMPLATE + "*")).setOrder(7).execute().actionGet(TIMEOUT);
        client.admin().indices().prepareAddBlock(APIBlock.WRITE, INDEX).execute().actionGet(TIMEOUT);
        try {
            // the engines only return the templates and if the UUID is committed without a filter for the indices
            final ClusterState all = client.admin().cluster().prepareState().execute().actionGet(TIMEOUT).getState();
            assertTrue(all.metadata().clusterUUIDCommitted());
            assertEquals(7, all.metadata().templatesMetadata().getTemplates().get(TEMPLATE).order());
            assertTrue(all.routingTable().indicesRouting().containsKey(INDEX));

            final ClusterState state = client.admin().cluster().prepareState().setIndices(INDEX).execute().actionGet(TIMEOUT).getState();
            assertTrue(state.version() > 0);
            assertFalse(ClusterState.UNKNOWN_UUID.equals(state.stateUUID()));
            assertFalse(ClusterState.UNKNOWN_UUID.equals(state.metadata().clusterUUID()));
            assertTrue(state.coordinationMetadata().term() > 0);
            assertEquals(1, state.nodes().getSize());
            assertEquals(node.getId(), state.nodes().getClusterManagerNodeId());
            assertEquals(node.getName(), state.nodes().getClusterManagerNode().getName());

            assertEquals(Set.of(INDEX), state.routingTable().indicesRouting().keySet());
            final List<ShardRouting> shards = state.routingTable().allShards(INDEX);
            assertEquals(2, shards.size());
            final ShardRouting replica = shards.get(shards.get(0).primary() ? 1 : 0);
            assertTrue(replica.unassigned());
            assertEquals(RecoverySource.Type.PEER, replica.recoverySource().getType());
            assertEquals(UnassignedInfo.Reason.INDEX_CREATED, replica.unassignedInfo().getReason());
            assertTrue(replica.unassignedInfo().getUnassignedTimeInMillis() > 0);

            assertEquals(1, state.blocks().indices().get(INDEX).size());
            assertTrue(state.blocks().indices().get(INDEX).iterator().next().contains(ClusterBlockLevel.WRITE));

            final IndexMetadata index = state.metadata().index(INDEX);
            if (client.getEngineInfo().isOpenSearchAtLeast(1, 0)) {
                assertEquals(1, index.getNumberOfReplicas());
                assertEquals(1, index.primaryTerm(0));
                assertEquals(Set.of(ALIAS), index.getAliases().keySet());
                assertEquals("{\"_doc\":{\"properties\":{\"f\":{\"type\":\"keyword\"}}}}", index.mapping().source().string());
                assertEquals(index.getIndex(), state.routingTable().index(INDEX).getIndex());
            } else {
                assertNull(index); // OpenSearch does not accept the version that created it
                assertFalse(IndexMetadata.INDEX_UUID_NA_VALUE.equals(state.routingTable().index(INDEX).getIndex().getUUID()));
            }
        } finally {
            client.admin().indices().prepareDeleteTemplate(TEMPLATE).execute().actionGet(TIMEOUT);
        }
    }

    private static Map<String, Object> toMap(final ToXContent response) {
        return XContentHelper.convertToMap(new BytesArray(XContentUtils.toJson(response)), false, XContentType.JSON).v2();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> object(final Map<String, Object> parent, final String key) {
        return (Map<String, Object>) parent.get(key);
    }
}
