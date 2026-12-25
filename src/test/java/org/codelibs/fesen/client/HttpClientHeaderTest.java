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
import static org.junit.jupiter.api.Assertions.assertNull;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.codelibs.fesen.opensearch.action.ActionRequest;
import org.codelibs.fesen.opensearch.action.ActionType;
import org.codelibs.fesen.opensearch.action.main.MainAction;
import org.codelibs.fesen.opensearch.action.main.MainRequest;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.action.ActionResponse;
import org.codelibs.fesen.opensearch.transport.client.Client;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;

class HttpClientHeaderTest {

    private static final String INFO = "{\"name\":\"n\",\"cluster_name\":\"c\",\"cluster_uuid\":\"u\",\"version\":{\"distribution\":"
            + "\"opensearch\",\"number\":\"3.10.1\",\"build_type\":\"tar\",\"build_hash\":\"h\",\"build_date\":\"d\",\"build_snapshot\":"
            + "false,\"lucene_version\":\"10.4.0\",\"minimum_wire_compatibility_version\":\"2.19.0\","
            + "\"minimum_index_compatibility_version\":\"2.0.0\"},\"tagline\":\"t\"}";

    private final BlockingQueue<Headers> received = new LinkedBlockingQueue<>();

    private final BlockingQueue<String> requests = new LinkedBlockingQueue<>();

    private HttpServer server;

    private HttpClient client;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            received.add(exchange.getRequestHeaders());
            requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
            final byte[] body = INFO.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        client = new HttpClient(Settings.builder().putList("http.hosts", "http://localhost:" + server.getAddress().getPort() + "/")
                .put("fesen.username", "user").put("fesen.password", "pass").build(), null);
    }

    @AfterEach
    void tearDown() {
        client.close();
        server.stop(0);
    }

    private Headers send(final Client target) throws Exception {
        received.clear();
        requests.clear();
        assertEquals("c",
                target.execute(MainAction.INSTANCE, new MainRequest()).actionGet(TimeValue.timeValueSeconds(10)).getClusterName().value());
        return received.poll(10, TimeUnit.SECONDS);
    }

    @Test
    void test_filterWithHeader_addsHeaders() throws Exception {
        final Client filtered = client.filterWithHeader(Map.of("X-Opaque-Id", "id1", "X-Inner", "inner"));
        assertEquals("id1", send(filtered).getFirst("X-Opaque-Id"));

        final Headers nested = send(filtered.filterWithHeader(Map.of("X-Opaque-Id", "id2")));
        assertEquals(List.of("id2"), nested.get("X-Opaque-Id"));
        assertEquals("inner", nested.getFirst("X-Inner"));

        assertNull(send(client).getFirst("X-Opaque-Id"));
    }

    @Test
    void test_filterWithHeader_replacesAuthorization() throws Exception {
        assertEquals(List.of("Bearer token"), send(client.filterWithHeader(Map.of("authorization", "Bearer token"))).get("Authorization"));
        assertEquals(List.of("Basic dXNlcjpwYXNz"), send(client).get("Authorization"));
    }

    @Test
    void test_filterWithHeader_nestedNamesIgnoreCase() throws Exception {
        final Client filtered = client.filterWithHeader(Map.of("Authorization", "Bearer inner"));
        assertEquals(List.of("Bearer outer"),
                send(filtered.filterWithHeader(Map.of("authorization", "Bearer outer"))).get("Authorization"));
    }

    @Test
    void test_filterWithHeader_keepsHeadersToItsRequests() throws Exception {
        final BlockingQueue<Integer> headerCounts = new LinkedBlockingQueue<>();
        // calls the listener on the thread of the caller
        final HttpClient direct = new HttpClient(Settings.builder().putList("http.hosts", "localhost:1").build(), null) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(final ActionType<Response> action,
                    final Request request, final ActionListener<Response> listener) {
                headerCounts.add(requestHeaders().get().size());
                headerCounts.add(client.requestHeaders().get().size());
                listener.onFailure(new IllegalStateException());
            }
        };
        try (direct) {
            direct.filterWithHeader(Map.of("a", "1")).filterWithHeader(Map.of("b", "2")).execute(MainAction.INSTANCE, new MainRequest(),
                    ActionListener.wrap(r -> {}, e -> headerCounts.add(direct.requestHeaders().get().size())));
        }
        // two headers for the request, none for another client, and none in the listener
        assertEquals(List.of(2, 0, 0), List.copyOf(headerCounts));
    }

    @Test
    void test_mainAction_getsRoot() throws Exception {
        send(client);
        // the slash at the end of the host is not repeated
        assertEquals("GET /", requests.poll());
    }
}
