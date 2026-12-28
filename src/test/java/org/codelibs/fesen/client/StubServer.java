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

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.codelibs.fesen.opensearch.common.settings.Settings;

import com.sun.net.httpserver.HttpServer;

/**
 * An HTTP server that answers every request, except for the engine detection, with a fixed response
 * and records what it received.
 */
class StubServer implements AutoCloseable {

    /** A request the server received, except for the engine detection. */
    record Request(String method, String uri, String body) {
    }

    final List<Request> requests = new CopyOnWriteArrayList<>();

    private final HttpServer server;

    private final ExecutorService executor = Executors.newCachedThreadPool();

    private volatile int status = 200;

    private volatile String body = "{}";

    private volatile int rootStatus = 200;

    StubServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(executor);
        server.createContext("/", exchange -> {
            final String requestBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            final String uri = exchange.getRequestURI().toString();
            final boolean root = "/".equals(uri);
            if (!root) {
                requests.add(new Request(exchange.getRequestMethod(), uri, requestBody));
            }
            final byte[] bytes =
                    (root ? "{\"name\":\"n\",\"cluster_name\":\"c\",\"version\":{\"number\":\"3.10.1\",\"distribution\":\"opensearch\"}}"
                            : body).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            final boolean noBody = "HEAD".equals(exchange.getRequestMethod()) || bytes.length == 0;
            exchange.sendResponseHeaders(root ? rootStatus : status, noBody ? -1 : bytes.length);
            if (!noBody) {
                exchange.getResponseBody().write(bytes);
            }
            exchange.close();
        });
        server.start();
    }

    StubServer respond(final int status, final String body) {
        this.status = status;
        this.body = body;
        requests.clear();
        return this;
    }

    /** Sets the status of the answer to the engine detection. */
    StubServer respondToRoot(final int status) {
        this.rootStatus = status;
        return this;
    }

    String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    HttpClient newClient() {
        return new HttpClient(Settings.builder().putList("http.hosts", url()).build(), null);
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
