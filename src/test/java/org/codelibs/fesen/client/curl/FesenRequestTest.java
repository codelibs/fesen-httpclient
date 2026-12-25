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
package org.codelibs.fesen.client.curl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.codelibs.curl.Curl;
import org.codelibs.curl.CurlException;
import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.node.Node;
import org.codelibs.fesen.client.node.NodeManager;
import org.junit.jupiter.api.Test;

class FesenRequestTest {

    @Test
    void test_getNode_withAvailableNodes() {
        final NodeManager nodeManager = new NodeManager(new String[] { "http://server1:9200", "http://server2:9200" }, node -> null);
        final FesenRequest request = new FesenRequest(Curl.get(null), nodeManager, "/test");

        final Optional<Node> node1 = request.getNode();
        assertTrue(node1.isPresent());

        final Optional<Node> node2 = request.getNode();
        assertTrue(node2.isPresent());

        // Different nodes should be returned (round-robin)
        assertFalse(node1.get().toString().equals(node2.get().toString()));
    }

    @Test
    void test_getNode_withAllNodesUnavailable() throws Exception {
        final NodeManager nodeManager = new NodeManager(new String[] { "http://server1:9200", "http://server2:9200" }, node -> null);

        // Use reflection to access protected nodes field
        final Field nodesField = NodeManager.class.getDeclaredField("nodes");
        nodesField.setAccessible(true);
        final Node[] nodes = (Node[]) nodesField.get(nodeManager);

        // Mark all nodes as unavailable
        nodes[0].setAvailable(false);
        nodes[1].setAvailable(false);

        final FesenRequest request = new FesenRequest(Curl.get(null), nodeManager, "/test");

        // getNode() should reset all nodes to available and return one
        final Optional<Node> node = request.getNode();
        assertTrue(node.isPresent());
    }

    @Test
    void test_getNode_iteratesWithoutRecursion() throws Exception {
        // Test with many nodes to ensure iteration works without stack overflow
        final String[] hosts = new String[100];
        for (int i = 0; i < 100; i++) {
            hosts[i] = "http://server" + i + ":9200";
        }
        final NodeManager nodeManager = new NodeManager(hosts, node -> null);

        // Use reflection to access protected nodes field
        final Field nodesField = NodeManager.class.getDeclaredField("nodes");
        nodesField.setAccessible(true);
        final Node[] nodes = (Node[]) nodesField.get(nodeManager);

        // Mark first 99 nodes as unavailable
        for (int i = 0; i < 99; i++) {
            nodes[i].setAvailable(false);
        }

        final FesenRequest request = new FesenRequest(Curl.get(null), nodeManager, "/test");

        // Should find the 100th node without stack overflow
        final Optional<Node> node = request.getNode();
        assertTrue(node.isPresent());
        assertTrue(node.get().toString().contains("server99"));
    }

    @Test
    void test_isReadOnly() {
        final NodeManager nodeManager = new NodeManager(new String[] { "http://server1:9200" }, node -> null);
        for (final String path : new String[] { "/_search", "/_all/_search", "/a,b/_search", "/%3Cx%3E/_count", "/_msearch", "/_mget",
                "/a/_explain/1", "/a/_analyze", "/a/_validate/query", "/views/v/_search", "/_cluster/allocation/explain" }) {
            assertTrue(new FesenRequest(Curl.post(null), nodeManager, path).isReadOnly(), path);
        }
        for (final String path : new String[] { "/_bulk", "/a/_doc", "/a/_update/_search", "/_scripts/_search", "/_search/scroll",
                "/_reindex", "/a/_update_by_query", "/a/_create/_count", "/a/_refresh" }) {
            assertFalse(new FesenRequest(Curl.post(null), nodeManager, path).isReadOnly(), path);
        }
        assertTrue(new FesenRequest(Curl.get(null), nodeManager, "/x").isReadOnly());
        assertFalse(new FesenRequest(Curl.put(null), nodeManager, "/x").isReadOnly());
        assertFalse(new FesenRequest(Curl.delete(null), nodeManager, "/x").isReadOnly());
    }

    /** A server that reads a request, and then answers it or closes the connection. */
    private static class RawServer implements AutoCloseable {

        final ServerSocket socket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());

        final List<String> bodies = new CopyOnWriteArrayList<>();

        final String response;

        volatile boolean closeAfterResponse = false;

        RawServer(final String response) throws IOException {
            this.response = response;
            final Thread acceptor = new Thread(() -> {
                try {
                    while (true) {
                        final Socket s = socket.accept();
                        final Thread t = new Thread(() -> serve(s));
                        t.setDaemon(true);
                        t.start();
                    }
                } catch (final IOException e) {
                    // closed
                }
            });
            acceptor.setDaemon(true);
            acceptor.start();
        }

        private void serve(final Socket s) {
            try (s) {
                final InputStream in = s.getInputStream();
                while (true) {
                    final StringBuilder head = new StringBuilder();
                    while (head.indexOf("\r\n\r\n") < 0) {
                        final int c = in.read();
                        if (c < 0) {
                            return;
                        }
                        head.append((char) c);
                    }
                    final Matcher m = Pattern.compile("(?i)content-length: *(\\d+)").matcher(head);
                    bodies.add(new String(in.readNBytes(m.find() ? Integer.parseInt(m.group(1)) : 0), StandardCharsets.UTF_8));
                    if (response == null) {
                        return;
                    }
                    s.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                    if (closeAfterResponse) {
                        return;
                    }
                }
            } catch (final IOException e) {
                // the client has gone
            }
        }

        String url() {
            return "http://127.0.0.1:" + socket.getLocalPort();
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    private static final String OK = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}";

    private static NodeManager nodes(final String... hosts) {
        return new NodeManager(hosts, (Function<Node, CurlRequest>) null);
    }

    private static String outcome(final CurlRequest request) {
        final StringBuffer buf = new StringBuffer();
        request.execute(response -> buf.append(response.getHttpStatusCode()), e -> buf.append("error"));
        return buf.toString();
    }

    @Test
    void test_execute_writeIsSentOnce() throws Exception {
        for (final String body : new String[] { "\u65e5\u672c", null }) {
            try (RawServer broken = new RawServer(null); RawServer other = new RawServer(null)) {
                final NodeManager nodeManager = nodes(broken.url(), other.url());
                final CurlRequest request = new FesenRequest(Curl.post(null), nodeManager, "/_bulk");
                if (body != null) {
                    request.body(body);
                }
                assertEquals("error", outcome(request));
                final List<String> bodies = new ArrayList<>(broken.bodies);
                bodies.addAll(other.bodies);
                assertEquals(List.of(body == null ? "" : body), bodies);
                assertEquals(2, nodeManager.toNodeString().split("\\[red\\]", -1).length, nodeManager.toNodeString());
            }
        }
    }

    @Test
    void test_execute_writeIsSentOnce_sync() throws Exception {
        try (RawServer broken = new RawServer(null); RawServer other = new RawServer(null)) {
            final NodeManager nodeManager = nodes(broken.url(), other.url());
            assertThrows(CurlException.class, () -> new FesenRequest(Curl.post(null), nodeManager, "/_bulk").body("x").execute());
            assertEquals(1, broken.bodies.size() + other.bodies.size());
        }
    }

    @Test
    void test_execute_readIsSentToAnotherNode() throws Exception {
        // the first node alternates, so one of the two requests starts at the broken node
        for (int i = 0; i < 2; i++) {
            try (RawServer broken = new RawServer(null); RawServer other = new RawServer(OK)) {
                final NodeManager nodeManager = nodes(broken.url(), other.url());
                assertEquals("200", outcome(new FesenRequest(Curl.post(null), nodeManager, "/_search").body("{}")));
                assertEquals(List.of("{}"), other.bodies);
            }
        }
    }

    @Test
    void test_execute_writeIsSentToAnotherNodeIfNotConnected() throws Exception {
        final RawServer closed = new RawServer(OK);
        closed.close();
        for (int i = 0; i < 2; i++) {
            try (RawServer other = new RawServer(OK)) {
                final NodeManager nodeManager = nodes(closed.url(), other.url());
                assertEquals("200", outcome(new FesenRequest(Curl.post(null), nodeManager, "/_bulk").body("x")));
                assertEquals(List.of("x"), other.bodies);
            }
        }
    }

    @Test
    void test_execute_bodyWrittenOnConnect() throws Exception {
        try (RawServer server = new RawServer(OK)) {
            final NodeManager nodeManager = nodes(server.url());
            for (final String path : new String[] { "/_bulk", "/_search" }) {
                assertEquals("200", outcome(new FesenRequest(Curl.post(null), nodeManager, path).onConnect((req, con) -> {
                    con.setDoOutput(true);
                    try (OutputStream out = con.getOutputStream()) {
                        out.write("body".getBytes(StandardCharsets.UTF_8));
                    } catch (final IOException e) {
                        throw new UncheckedIOException(e);
                    }
                })), path);
            }
            assertEquals(List.of("body", "body"), server.bodies);
        }
    }

    @Test
    void test_execute_writeOnClosedPooledConnection() throws Exception {
        try (RawServer server = new RawServer(OK)) {
            final NodeManager nodeManager = nodes(server.url());
            server.closeAfterResponse = true;
            for (int i = 0; i < 5; i++) {
                assertEquals("200", outcome(new FesenRequest(Curl.post(null), nodeManager, "/_bulk").body("x")));
                Thread.sleep(50);
            }
            assertEquals(5, server.bodies.size());
        }
    }

    @Test
    void test_execute_listenerFailureIsNotRetried() throws Exception {
        try (RawServer server1 = new RawServer(OK); RawServer server2 = new RawServer(OK)) {
            final NodeManager nodeManager = nodes(server1.url(), server2.url());
            final List<Exception> failures = new ArrayList<>();
            new FesenRequest(Curl.get(null), nodeManager, "/").execute(response -> {
                throw new IllegalStateException("listener", new IOException());
            }, failures::add);
            assertEquals(1, failures.size());
            assertEquals(1, server1.bodies.size() + server2.bodies.size());
            assertFalse(nodeManager.toNodeString().contains("[red]"), nodeManager.toNodeString());
        }
    }

    @Test
    void test_execute_unauthorizedWrite() throws Exception {
        try (RawServer server = new RawServer("HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Basic\r\nContent-Length: 2\r\n\r\n{}")) {
            final NodeManager nodeManager = nodes(server.url());
            assertEquals("401", outcome(new FesenRequest(Curl.post(null), nodeManager, "/_bulk").body("x")));
        }
    }
}
