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

import java.io.IOException;
import java.net.ConnectException;
import java.net.HttpURLConnection;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.net.UnknownHostException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import javax.net.ssl.SSLHandshakeException;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.curl.Curl.Method;
import org.codelibs.curl.CurlRequest;
import org.codelibs.curl.CurlResponse;
import org.codelibs.fesen.client.node.Node;
import org.codelibs.fesen.client.node.NodeIterator;
import org.codelibs.fesen.client.node.NodeManager;
import org.codelibs.fesen.client.node.NodeUnavailableException;

/**
 * A {@link CurlRequest} that targets a cluster of nodes managed by a {@link NodeManager}.
 * The request is executed against an available node, and if the node cannot be accessed, the
 * node is marked as unavailable. The request is then sent to the next available node, unless
 * the first node may have processed it and the request has side effects.
 */
public class FesenRequest extends CurlRequest {

    private static final Logger logger = LogManager.getLogger(FesenRequest.class);

    /** The POST endpoints that only read, so that a request can be sent again without a side effect. */
    private static final Pattern READ_ONLY_POST_PATH = Pattern.compile("(/(_all|[^_/][^/]*))?/(_search|_count|_msearch|_mget|_field_caps"
            + "|_analyze|_mtermvectors|_validate/query|(_explain|_termvectors)/[^/]+)|/views/[^/]+/_search|/_cluster/allocation/explain");

    /** The node manager that provides the nodes to send requests to. */
    protected final NodeManager nodeManager;

    /** The request path appended to the node URL. */
    protected final String path;

    /** The iterator over the nodes used for failover. */
    protected final NodeIterator nodeIter;

    private boolean hasConnectionBuilder;

    /**
     * Creates a new request for the given path using nodes from the node manager.
     *
     * @param request the original request whose HTTP method is reused
     * @param nodeManager the node manager that provides target nodes
     * @param path the request path appended to the node URL
     */
    public FesenRequest(final CurlRequest request, final NodeManager nodeManager, final String path) {
        super(request.method(), null);
        this.nodeManager = nodeManager;
        this.path = path;
        this.nodeIter = nodeManager.getNodeIterator();
    }

    @Override
    public void execute(final Consumer<CurlResponse> actionListener, final Consumer<Exception> exceptionListener) {
        execute(actionListener, exceptionListener, null);
    }

    /**
     * Executes the request asynchronously against the next available node. If the node cannot be
     * accessed, the request is sent to another node, provided that {@link #isRetryable(Exception)}
     * allows it. Once a response has arrived, the request is never sent again, whatever the listener does.
     *
     * @param actionListener the listener invoked with the response on success
     * @param exceptionListener the listener invoked when no node can process the request
     * @param previous the exception from the previous attempt, or {@code null} for the first attempt
     */
    protected void execute(final Consumer<CurlResponse> actionListener, final Consumer<Exception> exceptionListener,
            final Exception previous) {
        getNode().ifPresentOrElse(node -> {
            url = node.getUrl(path);
            final AtomicBoolean responded = new AtomicBoolean();
            super.execute(response -> {
                responded.set(true);
                actionListener.accept(response);
            }, e -> {
                if (!responded.get() && handleFailure(node, e)) {
                    execute(actionListener, exceptionListener, e);
                } else {
                    exceptionListener.accept(e);
                }
            });
        }, () -> {
            if (previous != null) {
                exceptionListener.accept(previous);
            } else {
                exceptionListener.accept(new NodeUnavailableException("All nodes are unavailable: " + nodeManager.toNodeString()));
            }
        });
    }

    @Override
    public CurlResponse execute() {
        return execute(null);
    }

    /**
     * Executes the request synchronously against the next available node. If the node cannot be
     * accessed, the request is sent to another node, provided that {@link #isRetryable(Exception)}
     * allows it.
     *
     * @param previous the exception from the previous attempt, or {@code null} for the first attempt
     * @return the response from the first node that processed the request
     * @throws NodeUnavailableException if all nodes are unavailable and there is no previous exception
     */
    protected CurlResponse execute(final RuntimeException previous) {
        return getNode().map(node -> {
            url = node.getUrl(path);
            try {
                return super.execute();
            } catch (final RuntimeException e) {
                if (handleFailure(node, e)) {
                    return execute(e);
                }
                throw e;
            }
        }).orElseThrow(() -> {
            if (previous != null) {
                return previous;
            }
            return new NodeUnavailableException("All nodes are unavailable: " + nodeManager.toNodeString());
        });
    }

    /**
     * Marks the node as unavailable if it could not be accessed.
     *
     * @param node the node the request was sent to
     * @param e the exception to inspect
     * @return {@code true} if the request should be sent to another node
     */
    private boolean handleFailure(final Node node, final Exception e) {
        if (!hasCause(e, IOException.class::isInstance)) {
            return false;
        }
        if (logger.isDebugEnabled()) {
            logger.debug("Failed to access {}.", url, e);
        }
        node.setAvailable(false);
        return isRetryable(e);
    }

    /**
     * Determines whether the request can be sent to another node after a node could not be accessed.
     * A request that did not reach the node can always be sent again. Otherwise the node may have
     * processed it, so only a request without side effects is sent again.
     *
     * @param e the exception to inspect
     * @return {@code true} if the request can be sent again
     */
    protected boolean isRetryable(final Exception e) {
        return isReadOnly() || hasCause(e, FesenRequest::isConnectFailure);
    }

    /**
     * Returns whether the request only reads.
     *
     * @return {@code true} if the request has no side effects
     */
    protected boolean isReadOnly() {
        return switch (method) {
        case GET, HEAD -> true;
        case POST -> READ_ONLY_POST_PATH.matcher(path).matches();
        default -> false;
        };
    }

    private static boolean isConnectFailure(final Throwable t) {
        return t instanceof ConnectException || t instanceof NoRouteToHostException || t instanceof UnknownHostException
                || t instanceof SSLHandshakeException
                // the JDK has no other way to tell it from a read timeout
                || t instanceof SocketTimeoutException && "Connect timed out".equalsIgnoreCase(t.getMessage());
    }

    private static boolean hasCause(final Throwable t, final Predicate<Throwable> condition) {
        Throwable current = t;
        for (int i = 0; current != null && i < 10; i++) {
            if (condition.test(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    @Override
    public CurlRequest onConnect(final BiConsumer<CurlRequest, HttpURLConnection> connectionBuilder) {
        hasConnectionBuilder = connectionBuilder != null;
        return super.onConnect(connectionBuilder);
    }

    /**
     * Opens a connection to the given URL. The JDK silently sends a POST request again when the
     * connection is closed before a response arrives, unless the length of the body is fixed. In
     * that mode it checks a pooled connection before it is used instead. The length is not known if
     * the callback of {@link #onConnect(BiConsumer)} may write the body; it can fix the length itself.
     */
    @Override
    protected HttpURLConnection open(final URL u) throws IOException {
        final HttpURLConnection connection = super.open(u);
        if (method == Method.POST && !isReadOnly() && bodyStream == null && (body != null || !hasConnectionBuilder)) {
            connection.setDoOutput(true);
            connection.setFixedLengthStreamingMode(body == null ? 0 : body.getBytes(encoding).length);
        }
        return connection;
    }

    /**
     * Returns the next available node from the node iterator.
     *
     * @return an {@link Optional} containing the next available node, or empty if none is available
     */
    protected Optional<Node> getNode() {
        while (nodeIter.hasNext()) {
            final Node node = nodeIter.next();
            if (node.isAvailable()) {
                return Optional.of(node);
            }

            if (logger.isDebugEnabled()) {
                logger.debug("{} is not available.", node);
            }
        }
        return Optional.empty();
    }

}
