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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.codelibs.curl.Curl;
import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.opensearch.ExceptionsHelper;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.index.query.QueryBuilders;
import org.codelibs.fesen.opensearch.index.reindex.BulkByScrollResponse;
import org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryAction;
import org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryRequest;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

class HttpClientTimeoutTest {

    private static int intField(final CurlRequest request, final String name) {
        try {
            final Field field = CurlRequest.class.getDeclaredField(name);
            field.setAccessible(true);
            return field.getInt(request);
        } catch (final ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    void test_timeouts_configured_areApplied() {
        final Settings settings = Settings.builder().putList("http.hosts", "localhost:9200").put("http.connection_timeout", 3000)
                .put("http.socket_timeout", 60000).build();
        final HttpClient client = new HttpClient(settings, null);
        try {
            final CurlRequest request = client.getCurlRequest(Curl::get, "/", "idx");
            assertEquals(3000, intField(request, "connectTimeout"));
            assertEquals(60000, intField(request, "readTimeout"));
        } finally {
            client.close();
        }
    }

    @Test
    void test_timeouts_default_areUnset() {
        final Settings settings = Settings.builder().putList("http.hosts", "localhost:9200").build();
        final HttpClient client = new HttpClient(settings, null);
        try {
            final CurlRequest request = client.getCurlRequest(Curl::get, "/", "idx");
            // curl4j's "not set" sentinel is -1; the default path must never call timeout(...).
            assertEquals(-1, intField(request, "connectTimeout"));
            assertEquals(-1, intField(request, "readTimeout"));
        } finally {
            client.close();
        }
    }

    @Test
    void test_timeouts_connectOnly_applied() {
        final Settings settings = Settings.builder().putList("http.hosts", "localhost:9200").put("http.connection_timeout", 3000).build();
        final HttpClient client = new HttpClient(settings, null);
        try {
            final CurlRequest request = client.getCurlRequest(Curl::get, "/", "idx");
            assertEquals(3000, intField(request, "connectTimeout"));
            // timeout(3000, 0) was called, so readTimeout is 0 (== infinite per HttpURLConnection),
            // NOT the -1 "never set" sentinel.
            assertEquals(0, intField(request, "readTimeout"));
        } finally {
            client.close();
        }
    }

    @Test
    void test_extendReadTimeout() {
        final Settings settings = Settings.builder().putList("http.hosts", "localhost:9200").put("http.connection_timeout", 3000)
                .put("http.socket_timeout", 60000).build();
        final HttpClient client = new HttpClient(settings, null);
        try {
            final CurlRequest request = client.getCurlRequest(Curl::get, "/", "idx");
            client.extendReadTimeout(request, TimeValue.timeValueSeconds(30));
            assertEquals(90000, intField(request, "readTimeout"));
            client.extendReadTimeout(request, TimeValue.timeValueHours(24 * 365));
            assertEquals(Integer.MAX_VALUE, intField(request, "readTimeout"));
            client.extendReadTimeout(request, null);
            assertEquals(0, intField(request, "readTimeout"));
            assertEquals(3000, intField(request, "connectTimeout"));
        } finally {
            client.close();
        }
    }

    @Test
    void test_socketTimeout_byAction() throws Exception {
        final HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        final ExecutorService executor = Executors.newCachedThreadPool();
        server.setExecutor(executor);
        server.createContext("/", exchange -> {
            try {
                Thread.sleep(600);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            final byte[] body =
                    ("{\"took\":1,\"timed_out\":false,\"total\":0,\"deleted\":0,\"batches\":0,\"version_conflicts\":0,\"noops\":0,"
                            + "\"retries\":{\"bulk\":0,\"search\":0},\"throttled_millis\":0,\"requests_per_second\":-1.0,"
                            + "\"throttled_until_millis\":0,\"failures\":[]}").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        final Settings settings = Settings.builder().putList("http.hosts", "127.0.0.1:" + server.getAddress().getPort())
                .put("http.socket_timeout", 200).build();
        try (HttpClient client = new HttpClient(settings, null)) {
            final TimeValue timeout = TimeValue.timeValueSeconds(10);
            final Exception e = assertThrows(Exception.class, () -> client.prepareSearch("idx").execute().actionGet(timeout));
            assertInstanceOf(SocketTimeoutException.class, ExceptionsHelper.unwrap(e, SocketTimeoutException.class));
            final BulkByScrollResponse response =
                    client.execute(DeleteByQueryAction.INSTANCE, new DeleteByQueryRequest("idx").setQuery(QueryBuilders.matchAllQuery()))
                            .actionGet(timeout);
            assertEquals(0, response.getTotal());
        } finally {
            server.stop(0);
            executor.shutdownNow();
        }
    }
}
