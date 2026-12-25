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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import org.codelibs.fesen.opensearch.action.ActionRequest;
import org.codelibs.fesen.opensearch.action.ActionType;
import org.codelibs.fesen.opensearch.action.IndicesRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.health.ClusterHealthAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.health.ClusterHealthRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.get.GetAliasesAction;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.cache.clear.ClearIndicesCacheAction;
import org.codelibs.fesen.opensearch.action.admin.indices.cache.clear.ClearIndicesCacheRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.exists.indices.IndicesExistsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.get.GetIndexAction;
import org.codelibs.fesen.opensearch.action.admin.indices.get.GetIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetFieldMappingsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetFieldMappingsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetFieldMappingsResponse.FieldMappingMetadata;
import org.codelibs.fesen.opensearch.action.admin.indices.recovery.RecoveryAction;
import org.codelibs.fesen.opensearch.action.admin.indices.recovery.RecoveryRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.segments.IndicesSegmentsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.segments.IndicesSegmentsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresAction;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.validate.query.ValidateQueryAction;
import org.codelibs.fesen.opensearch.action.admin.indices.validate.query.ValidateQueryRequest;
import org.codelibs.fesen.opensearch.action.support.IndicesOptions;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.core.action.ActionResponse;
import org.codelibs.fesen.opensearch.index.query.QueryBuilders;
import org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryAction;
import org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryRequest;
import org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryAction;
import org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryRequest;

/**
 * Checks, shared by the integration tests of every engine, of the index APIs.
 */
final class IndicesChecks {

    private static final TimeValue TIMEOUT = TimeValue.timeValueMinutes(1);

    private static final String INDEX = "test_indices_options";

    private static final String MISSING = "test_indices_options_missing";

    private IndicesChecks() {
    }

    /**
     * Checks that the indices options reach the server.
     *
     * @param client the client
     */
    static void checkIndicesOptions(final HttpClient client) {
        client.admin().indices().prepareCreate(INDEX).execute().actionGet(TIMEOUT);
        try {
            final IndicesOptions lenient = IndicesOptions.lenientExpandOpen();
            assertFalse(client.admin().indices().prepareExists(INDEX, MISSING).execute().actionGet(TIMEOUT).isExists());

            final Map<ActionType<? extends ActionResponse>, ActionRequest> requests = new LinkedHashMap<>();
            requests.put(GetIndexAction.INSTANCE, new GetIndexRequest().indicesOptions(lenient));
            requests.put(GetAliasesAction.INSTANCE, new GetAliasesRequest().indicesOptions(lenient));
            requests.put(GetFieldMappingsAction.INSTANCE, new GetFieldMappingsRequest().fields("*").indicesOptions(lenient));
            requests.put(ClearIndicesCacheAction.INSTANCE, new ClearIndicesCacheRequest().indicesOptions(lenient));
            requests.put(IndicesSegmentsAction.INSTANCE, new IndicesSegmentsRequest().indicesOptions(lenient));
            requests.put(IndicesShardStoresAction.INSTANCE, new IndicesShardStoresRequest().indicesOptions(lenient));
            requests.put(IndicesStatsAction.INSTANCE, new IndicesStatsRequest().indicesOptions(lenient));
            requests.put(RecoveryAction.INSTANCE, new RecoveryRequest().indicesOptions(lenient));
            requests.put(ValidateQueryAction.INSTANCE,
                    new ValidateQueryRequest().query(QueryBuilders.matchAllQuery()).indicesOptions(lenient));
            final UpdateByQueryRequest updateByQuery = new UpdateByQueryRequest();
            updateByQuery.getSearchRequest().indicesOptions(lenient);
            requests.put(UpdateByQueryAction.INSTANCE, updateByQuery);
            final DeleteByQueryRequest deleteByQuery = new DeleteByQueryRequest();
            deleteByQuery.setQuery(QueryBuilders.matchAllQuery()).getSearchRequest().indicesOptions(lenient);
            requests.put(DeleteByQueryAction.INSTANCE, deleteByQuery);
            // these are lenient by default, so only the wildcard changes
            final IndicesOptions closed = IndicesOptions.fromOptions(true, true, true, true);
            requests.put(ClusterHealthAction.INSTANCE, new ClusterHealthRequest().indicesOptions(closed));
            requests.put(ClusterStateAction.INSTANCE, new ClusterStateRequest().indicesOptions(closed));
            requests.put(ClusterSearchShardsAction.INSTANCE, new ClusterSearchShardsRequest().indicesOptions(closed));
            requests.forEach((action, request) -> {
                ((IndicesRequest.Replaceable) request).indices(INDEX, MISSING);
                assertDoesNotThrow(() -> client.execute(action, request).actionGet(TIMEOUT), action.name());
            });

            final String pattern = "test_indices_opt*";
            assertTrue(client.admin().indices().exists(new IndicesExistsRequest(pattern)).actionGet(TIMEOUT).isExists());
            assertFalse(client.admin().indices().exists(new IndicesExistsRequest(pattern).expandWilcardsOpen(false)).actionGet(TIMEOUT)
                    .isExists());
            assertEquals(1, client.admin().indices().prepareGetIndex().addIndices(INDEX, MISSING).setIndicesOptions(lenient).execute()
                    .actionGet(TIMEOUT).indices().length);
        } finally {
            client.admin().indices().prepareDelete(INDEX).execute().actionGet(TIMEOUT);
        }
    }

    /**
     * Checks that the mappings of more than one field are parsed.
     *
     * @param client the client
     */
    static void checkFieldMappings(final HttpClient client) {
        client.admin().indices().prepareCreate(INDEX)
                .setMapping("{\"properties\":{\"f1\":{\"type\":\"keyword\"},\"f2\":{\"type\":\"long\"}}}").execute().actionGet(TIMEOUT);
        try {
            final Map<String, FieldMappingMetadata> mappings = client.admin().indices().prepareGetFieldMappings(INDEX).setFields("f1", "f2")
                    .execute().actionGet(TIMEOUT).mappings().get(INDEX);
            assertEquals(Set.of("f1", "f2"), mappings.keySet());
            assertEquals("f2", mappings.get("f2").fullName());
            assertEquals(Map.of("f2", Map.of("type", "long")), mappings.get("f2").sourceAsMap());
        } finally {
            client.admin().indices().prepareDelete(INDEX).execute().actionGet(TIMEOUT);
        }
    }
}
