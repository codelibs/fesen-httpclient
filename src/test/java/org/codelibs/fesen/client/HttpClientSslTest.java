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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;

import org.codelibs.curl.Curl;
import org.codelibs.curl.CurlException;
import org.codelibs.curl.CurlResponse;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;

/**
 * Connects to a server that requires a client certificate.
 */
class HttpClientSslTest {

    private static final String PASSWORD = "changeit";

    @TempDir
    static Path dir;

    private static HttpsServer server;

    @BeforeAll
    static void setUpAll() throws Exception {
        createKeyStore("server");
        createKeyStore("client");
        createKeyStore("other");
        // the certificate of the server is not the first one
        Files.writeString(dir.resolve("bundle.pem"), pem("other") + pem("server"));
        Files.writeString(dir.resolve("with-key.pem"),
                pem("other") + pem("server") + toPem("PRIVATE KEY", load("server").getKey("server", PASSWORD.toCharArray()).getEncoded()));
        Files.writeString(dir.resolve("other.pem"), pem("other"));
        Files.writeString(dir.resolve("empty.pem"), "");

        final KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keys.init(load("server"), PASSWORD.toCharArray());
        final KeyStore trusted = KeyStore.getInstance("PKCS12");
        trusted.load(null, null);
        trusted.setCertificateEntry("client", load("client").getCertificate("client"));
        final TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(trusted);
        final SSLContext context = SSLContext.getInstance("TLS");
        context.init(keys.getKeyManagers(), trust.getTrustManagers(), null);

        server = HttpsServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(context) {
            @Override
            public void configure(final HttpsParameters params) {
                final SSLParameters sslParameters = getSSLContext().getDefaultSSLParameters();
                sslParameters.setNeedClientAuth(true);
                params.setSSLParameters(sslParameters);
            }
        });
        server.createContext("/", exchange -> {
            final byte[] body = "{}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
    }

    @AfterAll
    static void tearDownAll() {
        if (server != null) {
            server.stop(0);
        }
    }

    private static void createKeyStore(final String name) throws Exception {
        final Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(), "-genkeypair",
                "-alias", name, "-dname", "CN=" + name, "-ext", "san=dns:localhost", "-keyalg", "EC", "-validity", "2", "-storetype",
                "PKCS12", "-storepass", PASSWORD, "-keystore", dir.resolve(name + ".p12").toString()).inheritIO().start();
        if (!process.waitFor(60, TimeUnit.SECONDS)) {
            process.destroyForcibly();
        }
        assertEquals(0, process.waitFor());
    }

    private static KeyStore load(final String name) throws Exception {
        return KeyStore.getInstance(dir.resolve(name + ".p12").toFile(), PASSWORD.toCharArray());
    }

    private static String pem(final String name) throws Exception {
        return toPem("CERTIFICATE", load(name).getCertificate(name).getEncoded());
    }

    private static String toPem(final String type, final byte[] content) {
        return "-----BEGIN " + type + "-----\n" + java.util.Base64.getMimeEncoder(64, new byte[] { '\n' }).encodeToString(content)
                + "\n-----END " + type + "-----\n";
    }

    private static HttpClient createClient(final String authorities, final String keyStore, final String password) {
        final Settings.Builder builder =
                Settings.builder().putList("http.hosts", "https://localhost:" + (server == null ? 0 : server.getAddress().getPort()));
        if (authorities != null) {
            builder.put("http.ssl.certificate_authorities", dir.resolve(authorities).toString());
        }
        if (keyStore != null) {
            builder.put("http.ssl.keystore.path", dir.resolve(keyStore).toString()).put("http.ssl.keystore.password", password);
        }
        return new HttpClient(builder.build(), null);
    }

    private static int send(final HttpClient client) throws IOException {
        try (client; CurlResponse response = client.getCurlRequest(Curl::get, "/").execute()) {
            return response.getHttpStatusCode();
        }
    }

    @Test
    void test_bundleAndClientCertificate() throws Exception {
        assertEquals(200, send(createClient("bundle.pem", "client.p12", PASSWORD)));
    }

    @Test
    void test_bundleWithPrivateKey() throws Exception {
        assertEquals(200, send(createClient("with-key.pem", "client.p12", PASSWORD)));
    }

    @Test
    void test_unreadableAuthorities() throws Exception {
        for (final String name : new String[] { "missing.pem", "empty.pem" }) {
            final Settings settings = Settings.builder().put("http.ssl.certificate_authorities", dir.resolve(name).toString()).build();
            try (HttpClient client = createClient(name, null, null)) {
                assertNull(client.createSSLSocketFactory(settings), name);
            }
            // the server is verified with the default certificates of the JVM
            assertThrows(CurlException.class, () -> send(createClient(name, "client.p12", PASSWORD)), name);
        }
    }

    @Test
    void test_missingOrUntrustedCertificate() {
        assertThrows(CurlException.class, () -> send(createClient("bundle.pem", null, null)));
        assertThrows(CurlException.class, () -> send(createClient("other.pem", "client.p12", PASSWORD)));
        assertThrows(CurlException.class, () -> send(createClient(null, "client.p12", PASSWORD)));
    }

    @Test
    void test_untrustedCertificate_reportsCause() {
        try (HttpClient client = createClient("other.pem", "client.p12", PASSWORD)) {
            final Exception e = assertThrows(Exception.class, () -> client.admin().cluster().prepareHealth().execute().actionGet(10_000L));
            EngineDetectionFailureTest.assertCause(SSLHandshakeException.class, e);
        }
    }

    @Test
    void test_unreadableKeyStore() {
        final Set<Thread> timers = getTimers();
        assertThrows(OpenSearchException.class, () -> createClient(null, "missing.p12", PASSWORD));
        assertThrows(OpenSearchException.class, () -> createClient(null, "client.p12", "wrong"));
        final Set<Thread> newTimers = getTimers();
        newTimers.removeAll(timers);
        assertEquals(Set.of(), newTimers, "the timer of the nodes");
    }

    private static Set<Thread> getTimers() {
        return Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().startsWith("FesenNodeManager"))
                .collect(Collectors.toSet());
    }
}
