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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.OpenSearchStatusException;
import org.codelibs.fesen.opensearch.OpenSearchTimeoutException;
import org.codelibs.fesen.opensearch.action.ActionRequestBuilder;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsRequest;
import org.codelibs.fesen.opensearch.action.get.GetRequest;
import org.codelibs.fesen.opensearch.action.search.ClearScrollRequest;
import org.codelibs.fesen.opensearch.action.search.SearchRequest;
import org.codelibs.fesen.opensearch.action.search.SearchResponse;
import org.codelibs.fesen.opensearch.common.action.ActionFuture;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesArray;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesReference;
import org.codelibs.fesen.opensearch.core.rest.RestStatus;
import org.codelibs.fesen.opensearch.core.xcontent.MediaType;
import org.codelibs.fesen.opensearch.index.IndexNotFoundException;
import org.codelibs.fesen.opensearch.transport.client.Client;
import org.codelibs.fesen.opensearch.transport.client.ClusterAdminClient;
import org.codelibs.fesen.opensearch.transport.client.IndicesAdminClient;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class HttpErrorStatusTest {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(10);

    private static final String INDEX_MISSING = "{\"error\":{\"root_cause\":[{\"type\":\"index_not_found_exception\","
            + "\"reason\":\"no such index [x]\"}],\"type\":\"index_not_found_exception\",\"reason\":\"no such index [x]\"},\"status\":404}";

    private static StubServer server;

    private static HttpClient client;

    @BeforeAll
    static void setUp() throws Exception {
        server = new StubServer();
        client = server.newClient();
    }

    @AfterAll
    static void tearDown() {
        client.close();
        server.close();
    }

    private static <T> T get(final Supplier<ActionFuture<T>> call) {
        return call.get().actionGet(TIMEOUT);
    }

    /** Runs every prepareXxx method whose arguments can be filled in, and returns those that did not fail. */
    private static List<String> succeedingBuilders() throws Exception {
        final List<String> succeeded = new ArrayList<>();
        int executed = 0;
        final Object[][] targets = { { Client.class, client }, { ClusterAdminClient.class, client.admin().cluster() },
                { IndicesAdminClient.class, client.admin().indices() } };
        for (final Object[] target : targets) {
            for (final Method method : ((Class<?>) target[0]).getMethods()) {
                final Object[] args = arguments(method);
                if (!method.getName().startsWith("prepare") || args == null) {
                    continue;
                }
                final int before = server.requests.size();
                try {
                    ((ActionRequestBuilder<?, ?>) method.invoke(target[1], args)).execute().actionGet(TIMEOUT);
                    succeeded.add(method.getName() + "/" + args.length);
                } catch (final OpenSearchTimeoutException e) {
                    succeeded.add(method.getName() + "/" + args.length + " was not answered");
                } catch (final OpenSearchException | InvocationTargetException | IllegalArgumentException | NullPointerException e) {
                    // a failure of the request, or a request these arguments cannot build
                }
                if (server.requests.size() > before) {
                    executed++;
                }
            }
        }
        assertTrue(executed > 80, "executed: " + executed);
        return succeeded;
    }

    private static Object[] arguments(final Method method) {
        final Class<?>[] types = method.getParameterTypes();
        final Object[] args = new Object[types.length];
        for (int i = 0; i < types.length; i++) {
            if (types[i] == String.class) {
                args[i] = "x";
            } else if (types[i] == String[].class) {
                args[i] = new String[] { "x" };
            } else if (types[i] == boolean.class) {
                args[i] = false;
            } else if (types[i] == MediaType.class || types[i] == XContentType.class) {
                args[i] = XContentType.JSON;
            } else if (types[i] == BytesReference.class) {
                args[i] = new BytesArray("{}");
            } else {
                return null;
            }
        }
        return args;
    }

    @Test
    void test_errorBody_isNeverASuccess() throws Exception {
        server.respond(500, "{\"error\":{\"root_cause\":[],\"type\":\"x_exception\",\"reason\":\"boom\"},\"status\":500}");
        assertEquals(List.of(), succeedingBuilders());
    }

    @Test
    void test_foreignErrorBody_isNeverASuccess() throws Exception {
        server.respond(403, "{\"message\":\"not authorized\"}");
        assertEquals(List.of(), succeedingBuilders());
        // the status alone tells that an index does not exist
        server.respond(404, "{\"message\":\"no Route matched\"}");
        assertEquals(List.of("prepareExists/1"), succeedingBuilders());
    }

    @Test
    void test_getIndex_missing() {
        server.respond(404, INDEX_MISSING);
        final OpenSearchStatusException e = assertThrows(OpenSearchStatusException.class,
                () -> client.admin().indices().prepareGetIndex().addIndices("x").execute().actionGet(TIMEOUT));
        assertEquals(RestStatus.NOT_FOUND, e.status());
        assertTrue(e.getMessage().contains("no such index [x]"), e.getMessage());
    }

    @Test
    void test_status_fallsBackToHttpStatus() {
        for (final String body : new String[] { "{\"error\":\"no handler found\"}", "", "<html></html>" }) {
            server.respond(400, body);
            final OpenSearchException e = assertThrows(OpenSearchException.class, () -> get(() -> client.search(new SearchRequest("x"))));
            assertEquals(RestStatus.BAD_REQUEST, e.status(), body);
            assertFalse(e.getMessage().isEmpty());
        }
        server.respond(599, "x");
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR,
                assertThrows(OpenSearchException.class, () -> get(() -> client.search(new SearchRequest("x")))).status());
    }

    @Test
    void test_exists() {
        server.respond(404, "");
        assertFalse(client.admin().indices().prepareExists("x").execute().actionGet(TIMEOUT).isExists());
        server.respond(200, "");
        assertTrue(client.admin().indices().prepareExists("x").execute().actionGet(TIMEOUT).isExists());
        server.respond(403, "");
        assertEquals(RestStatus.FORBIDDEN,
                assertThrows(OpenSearchException.class, () -> client.admin().indices().prepareExists("x").execute().actionGet(TIMEOUT))
                        .status());
        assertTrue(client.nodeManager.toNodeString().endsWith("[green]"), client.nodeManager.toNodeString());
    }

    @Test
    void test_get_notFound() {
        server.respond(404, "{\"_index\":\"x\",\"_id\":\"1\",\"found\":false}");
        assertFalse(get(() -> client.get(new GetRequest("x", "1"))).isExists());
        server.respond(404, INDEX_MISSING);
        assertThrows(IndexNotFoundException.class, () -> get(() -> client.get(new GetRequest("x", "1"))));
    }

    @Test
    void test_clearScroll_notFound() {
        server.respond(404, "{\"succeeded\":true,\"num_freed\":0}");
        final ClearScrollRequest request = new ClearScrollRequest();
        request.addScrollId("s");
        assertTrue(get(() -> client.clearScroll(request)).isSucceeded());
    }

    @Test
    void test_getPipeline_notFound() {
        server.respond(404, "{}");
        assertFalse(client.admin().cluster().prepareGetPipeline("x").execute().actionGet(TIMEOUT).isFound());
    }

    @Test
    void test_getTemplates_notFound() {
        server.respond(404, "{}");
        assertTrue(client.admin().indices().prepareGetTemplates("x").execute().actionGet(TIMEOUT).getIndexTemplates().isEmpty());
    }

    @Test
    void test_getAliases_partial() {
        server.respond(404, "{\"error\":\"alias [b] missing\",\"status\":404,\"x\":{\"aliases\":{\"a\":{}}}}");
        assertTrue(client.admin().indices().prepareGetAliases("a", "b").execute().actionGet(TIMEOUT).getAliases().containsKey("x"));
        server.respond(404, INDEX_MISSING);
        assertThrows(OpenSearchStatusException.class,
                () -> client.admin().indices().prepareGetAliases("a").setIndices("x").execute().actionGet(TIMEOUT));
    }

    @Test
    void test_health_timedOut() {
        server.respond(408,
                "{\"cluster_name\":\"c\",\"status\":\"red\",\"timed_out\":true,\"number_of_nodes\":1,\"number_of_data_nodes\":1,"
                        + "\"active_primary_shards\":0,\"active_shards\":0,\"relocating_shards\":0,\"initializing_shards\":0,\"unassigned_shards\":1,"
                        + "\"delayed_unassigned_shards\":0,\"number_of_pending_tasks\":0,\"number_of_in_flight_fetch\":0,"
                        + "\"task_max_waiting_in_queue_millis\":0,\"active_shards_percent_as_number\":0.0}");
        assertTrue(client.admin().cluster().prepareHealth("x").execute().actionGet(TIMEOUT).isTimedOut());
    }

    @Test
    void test_search_shardFailuresInRegularBody() {
        server.respond(503,
                "{\"took\":1,\"timed_out\":false,\"_shards\":{\"total\":1,\"successful\":0,\"skipped\":0,\"failed\":1,\"failures\":[]},"
                        + "\"hits\":{\"total\":{\"value\":0,\"relation\":\"eq\"},\"max_score\":null,\"hits\":[]}}");
        assertInstanceOf(SearchResponse.class, get(() -> client.search(new SearchRequest("x"))));
    }

    @Test
    void test_scroll_expired() {
        server.respond(404, "{\"error\":{\"root_cause\":[],\"type\":\"search_phase_execution_exception\",\"reason\":\"all shards failed\"},"
                + "\"status\":404}");
        assertEquals(RestStatus.NOT_FOUND,
                assertThrows(OpenSearchStatusException.class, () -> client.prepareSearchScroll("s").execute().actionGet(TIMEOUT)).status());
    }

    @Test
    void test_remoteStoreStats_withoutIndex() {
        server.respond(200, "{\"_shards\":{\"total\":0,\"successful\":0,\"failed\":0},\"indices\":{}}");
        get(() -> client.execute(RemoteStoreStatsAction.INSTANCE, new RemoteStoreStatsRequest()));
        assertEquals("/_remotestore/stats/_all", server.requests.get(0).uri());
    }
}
