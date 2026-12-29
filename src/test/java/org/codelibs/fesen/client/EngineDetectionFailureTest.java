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

import java.net.ConnectException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.LinkedHashMap;
import java.util.Map;

import org.codelibs.fesen.opensearch.OpenSearchStatusException;
import org.codelibs.fesen.opensearch.action.ActionRequest;
import org.codelibs.fesen.opensearch.action.ActionType;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreRequest;
import org.codelibs.fesen.opensearch.action.search.DeleteSearchPipelineAction;
import org.codelibs.fesen.opensearch.action.search.DeleteSearchPipelineRequest;
import org.codelibs.fesen.opensearch.action.search.GetSearchPipelineAction;
import org.codelibs.fesen.opensearch.action.search.GetSearchPipelineRequest;
import org.codelibs.fesen.opensearch.action.search.PutSearchPipelineAction;
import org.codelibs.fesen.opensearch.action.search.PutSearchPipelineRequest;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.action.ActionResponse;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesArray;
import org.codelibs.fesen.opensearch.core.rest.RestStatus;
import org.codelibs.fesen.opensearch.storage.action.tiering.CancelTieringAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.CancelTieringRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.HotToWarmTierAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.IndexTieringRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.WarmToHotTierAction;
import org.junit.jupiter.api.Test;

/**
 * Checks that a request with a cluster manager timeout is still sent when the engine detection, a request to the root
 * endpoint, fails, so that the caller gets the failure of its own request.
 */
class EngineDetectionFailureTest {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(10);

    @Test
    void test_refusedRequest_reportsStatus() throws Exception {
        try (StubServer server = new StubServer(); HttpClient client = server.respond(401, "").respondToRoot(401).newClient()) {
            final OpenSearchStatusException e = assertThrows(OpenSearchStatusException.class,
                    () -> client.admin().cluster().prepareHealth().execute().actionGet(TIMEOUT));
            assertEquals(RestStatus.UNAUTHORIZED, e.status());
        }
    }

    static void assertCause(final Class<? extends Throwable> type, final Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (type.isInstance(t)) {
                return;
            }
        }
        throw new AssertionError("No " + type.getSimpleName() + " in the causes of " + e, e);
    }

    @Test
    void test_unreachableEngine_reportsCause() throws Exception {
        final int port;
        try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
            port = socket.getLocalPort();
        }
        final Settings settings = Settings.builder().putList("http.hosts", "http://127.0.0.1:" + port).build();
        try (HttpClient client = new HttpClient(settings, null)) {
            final Exception e = assertThrows(Exception.class, () -> client.admin().cluster().prepareHealth().execute().actionGet(TIMEOUT));
            assertCause(ConnectException.class, e);
        }
    }

    @Test
    void test_refusedRootOnly_sendsRequestWithMasterTimeout() throws Exception {
        try (StubServer server = new StubServer();
                HttpClient client = server.respond(200, "{\"acknowledged\":true}").respondToRoot(403).newClient()) {
            assertTrue(client.admin().indices().prepareDelete("x").setClusterManagerNodeTimeout(TIMEOUT).execute().actionGet(TIMEOUT)
                    .isAcknowledged());
            final String uri = server.requests.get(0).uri();
            assertTrue(uri.contains("master_timeout=10s"), uri);
            assertFalse(uri.contains("cluster_manager_timeout"), uri);
        }
    }

    @Test
    void test_refusedRootOnly_keepsNameOfOpenSearchOnlyApis() throws Exception {
        final Map<ActionType<?>, ActionRequest> requests = new LinkedHashMap<>();
        requests.put(PutSearchPipelineAction.INSTANCE, new PutSearchPipelineRequest("p", new BytesArray("{}"), XContentType.JSON));
        requests.put(GetSearchPipelineAction.INSTANCE, new GetSearchPipelineRequest("p"));
        requests.put(DeleteSearchPipelineAction.INSTANCE, new DeleteSearchPipelineRequest("p"));
        requests.put(RestoreRemoteStoreAction.INSTANCE, new RestoreRemoteStoreRequest().indices("a"));
        requests.put(HotToWarmTierAction.INSTANCE, new IndexTieringRequest("warm", "a"));
        requests.put(WarmToHotTierAction.INSTANCE, new IndexTieringRequest("hot", "a"));
        requests.put(CancelTieringAction.INSTANCE, new CancelTieringRequest("a"));

        try (StubServer server = new StubServer(); HttpClient client = server.respondToRoot(403).newClient()) {
            for (final Map.Entry<ActionType<?>, ActionRequest> entry : requests.entrySet()) {
                // "accepted" is what the remote store restore reads besides "acknowledged"
                server.respond(200, "{\"acknowledged\":true,\"accepted\":true}");
                execute(client, entry.getKey(), entry.getValue());
                assertEquals(1, server.requests.size(), entry.getKey().name());
                final String uri = server.requests.get(0).uri();
                assertTrue(uri.contains("cluster_manager_timeout="), uri);
                assertFalse(uri.contains("master_timeout"), uri);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static <Request extends ActionRequest, Response extends ActionResponse> void execute(final HttpClient client,
            final ActionType<?> action, final ActionRequest request) {
        client.execute((ActionType<Response>) action, (Request) request).actionGet(TIMEOUT);
    }
}
