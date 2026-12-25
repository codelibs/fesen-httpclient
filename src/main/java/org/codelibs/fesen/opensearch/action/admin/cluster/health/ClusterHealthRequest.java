/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.health;

import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.action.IndicesRequest;
import org.codelibs.fesen.opensearch.action.support.ActiveShardCount;
import org.codelibs.fesen.opensearch.action.support.IndicesOptions;
import org.codelibs.fesen.opensearch.action.support.clustermanager.ClusterManagerNodeReadRequest;
import org.codelibs.fesen.opensearch.cluster.health.ClusterHealthStatus;
import org.codelibs.fesen.opensearch.common.Priority;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.codelibs.fesen.opensearch.action.ValidateActions.addValidationError;

/**
 * Transport request for requesting cluster health
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class ClusterHealthRequest extends ClusterManagerNodeReadRequest<ClusterHealthRequest> implements IndicesRequest.Replaceable {

    private String[] indices;
    private String awarenessAttribute;
    private IndicesOptions indicesOptions = IndicesOptions.lenientExpandHidden();
    private TimeValue timeout = new TimeValue(30, TimeUnit.SECONDS);
    private ClusterHealthStatus waitForStatus;
    private boolean waitForNoRelocatingShards = false;
    private boolean waitForNoInitializingShards = false;
    private ActiveShardCount waitForActiveShards = ActiveShardCount.NONE;
    private String waitForNodes = "";
    private Priority waitForEvents = null;
    private boolean ensureNodeWeighedIn = false;
    /**
     * Only used by the high-level REST Client. Controls the details level of the health information returned.
     * The default value is 'cluster'.
     */
    private Level level = Level.CLUSTER;

    /**
     * This flag will be used by the TransportClusterHealthAction to decide if indices/shards info is required in the ClusterHealthResponse or not.
     * When the flag is disabled - indices/shard info will be returned in ClusterHealthResponse regardless of the health level requested.
     * When the flag is enabled - indices/shards info will be set according to health level requested.
     *                  For Level.CLUSTER (or) Level.AWARENESS_ATTRIBUTES - information on indices/shards will NOT be returned to the transport client
     *                  For Level.INDICES - information on indices will be returned to the transport client.
     *                  For Level.SHARDS - information on indices and shards will be returned to the transport client
     * By default, the flag is disabled.
     */
    private boolean applyLevelAtTransportLayer = false;

    /**
     * Creates a new ClusterHealthRequest.
     */
    public ClusterHealthRequest() {}

    /**
     * Creates a new ClusterHealthRequest.
     *
     * @param indices the indices
     */
    public ClusterHealthRequest(String... indices) {
        this.indices = indices;
    }

    /**
     * Sets the timeout.
     *
     * @param timeout the timeout
     * @return the value
     */
    public ClusterHealthRequest timeout(TimeValue timeout) {
        this.timeout = timeout;
        if (clusterManagerNodeTimeout == DEFAULT_CLUSTER_MANAGER_NODE_TIMEOUT) {
            clusterManagerNodeTimeout = timeout;
        }
        return this;
    }

    /**
     * Sets the timeout.
     *
     * @param timeout the timeout
     * @return the value
     */
    public ClusterHealthRequest timeout(String timeout) {
        return this.timeout(TimeValue.parseTimeValue(timeout, null, getClass().getSimpleName() + ".timeout"));
    }

    /**
     * Returns the wait for green status.
     *
     * @return the value
     */
    public ClusterHealthRequest waitForGreenStatus() {
        return waitForStatus(ClusterHealthStatus.GREEN);
    }

    /**
     * Sets whether the request should wait for there to be no relocating shards before
     * retrieving the cluster health status.  Defaults to {@code false}, meaning the
     * operation does not wait on there being no more relocating shards.  Set to <code>true</code>
     * to wait until the number of relocating shards in the cluster is 0.
     *
     * @param waitForNoRelocatingShards the wait for no relocating shards
     * @return this instance
     */
    public ClusterHealthRequest waitForNoRelocatingShards(boolean waitForNoRelocatingShards) {
        this.waitForNoRelocatingShards = waitForNoRelocatingShards;
        return this;
    }

    /**
     * Sets whether the request should wait for there to be no initializing shards before
     * retrieving the cluster health status.  Defaults to {@code false}, meaning the
     * operation does not wait on there being no more initializing shards.  Set to <code>true</code>
     * to wait until the number of initializing shards in the cluster is 0.
     *
     * @param waitForNoInitializingShards the wait for no initializing shards
     * @return this instance
     */
    public ClusterHealthRequest waitForNoInitializingShards(boolean waitForNoInitializingShards) {
        this.waitForNoInitializingShards = waitForNoInitializingShards;
        return this;
    }

    /**
     * Sets the number of shard copies that must be active across all indices before getting the
     * health status. Defaults to {@link ActiveShardCount#NONE}, meaning we don't wait on any active shards.
     * Set this value to {@link ActiveShardCount#ALL} to wait for all shards (primary and
     * all replicas) to be active across all indices in the cluster. Otherwise, use
     * {@link ActiveShardCount#from(int)} to set this value to any non-negative integer, up to the
     * total number of shard copies to wait for.
     *
     * @param waitForActiveShards the wait for active shards
     * @return the wait for active shards
     */
    public ClusterHealthRequest waitForActiveShards(ActiveShardCount waitForActiveShards) {
        if (waitForActiveShards.equals(ActiveShardCount.DEFAULT)) {
            // the default for cluster health request is 0, not 1
            this.waitForActiveShards = ActiveShardCount.NONE;
        } else {
            this.waitForActiveShards = waitForActiveShards;
        }
        return this;
    }

    /**
     * A shortcut for {@link #waitForActiveShards(ActiveShardCount)} where the numerical
     * shard count is passed in, instead of having to first call {@link ActiveShardCount#from(int)}
     * to get the ActiveShardCount.
     *
     * @param waitForActiveShards the wait for active shards
     * @return the wait for active shards
     */
    public ClusterHealthRequest waitForActiveShards(final int waitForActiveShards) {
        return waitForActiveShards(ActiveShardCount.from(waitForActiveShards));
    }

    /**
     * Waits for N number of nodes. Use "12" for exact mapping, "&gt;12" and "&lt;12" for range.
     *
     * @param waitForNodes the wait for nodes
     * @return this instance
     */
    public ClusterHealthRequest waitForNodes(String waitForNodes) {
        this.waitForNodes = waitForNodes;
        return this;
    }

    /**
     * Sets the wait for events.
     *
     * @param waitForEvents the wait for events
     * @return the value
     */
    public ClusterHealthRequest waitForEvents(Priority waitForEvents) {
        this.waitForEvents = waitForEvents;
        return this;
    }

    /**
     * Set the level of detail for the health information to be returned.
     * Only used by the high-level REST Client.
     *
     * @param level the level
     */
    public void level(Level level) {
        this.level = Objects.requireNonNull(level, "level must not be null");
    }

    /**
     * Sets the level.
     *
     * @param level the level
     */
    public void setLevel(String level) {
        switch (level) {
            case "indices":
                level(ClusterHealthRequest.Level.INDICES);
                break;
            case "shards":
                level(ClusterHealthRequest.Level.SHARDS);
                break;
            case "awareness_attributes":
                level(ClusterHealthRequest.Level.AWARENESS_ATTRIBUTES);
                break;
            default:
                level(ClusterHealthRequest.Level.CLUSTER);
        }
    }

    /**
     * Sets the awareness attribute.
     *
     * @param awarenessAttribute the awareness attribute
     * @return the value
     */
    public ClusterHealthRequest setAwarenessAttribute(String awarenessAttribute) {
        this.awarenessAttribute = awarenessAttribute;
        return this;
    }

    /**
     * Returns the awareness attribute.
     *
     * @return the awareness attribute
     */
    public String getAwarenessAttribute() {
        return awarenessAttribute;
    }

    /**
     * Sets the ensure node weighed in.
     *
     * @param ensureNodeWeighedIn the ensure node weighed in
     * @return the value
     */
    public final ClusterHealthRequest ensureNodeWeighedIn(boolean ensureNodeWeighedIn) {
        this.ensureNodeWeighedIn = ensureNodeWeighedIn;
        return this;
    }

    /**
     * For a given local request, checks if the local node is commissioned or not (default: false).
     * @return <code>true</code> if local information is to be returned only when local node is also commissioned
     * <code>false</code> to not check local node if commissioned or not for a local request
     */
    public final boolean ensureNodeWeighedIn() {
        return ensureNodeWeighedIn;
    }


    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        if (indices == null) {
            out.writeVInt(0);
        } else {
            out.writeStringArray(indices);
        }
        out.writeTimeValue(timeout);
        if (waitForStatus == null) {
            out.writeBoolean(false);
        } else {
            out.writeBoolean(true);
            out.writeByte(waitForStatus.value());
        }
        out.writeBoolean(waitForNoRelocatingShards);
        waitForActiveShards.writeTo(out);
        out.writeString(waitForNodes);
        if (waitForEvents == null) {
            out.writeBoolean(false);
        } else {
            out.writeBoolean(true);
            Priority.writeTo(waitForEvents, out);
        }
        out.writeBoolean(waitForNoInitializingShards);
        indicesOptions.writeIndicesOptions(out);
        if (out.getVersion().onOrAfter(Version.V_2_5_0)) {
            out.writeOptionalString(awarenessAttribute);
            out.writeEnum(level);
        }
        if (out.getVersion().onOrAfter(Version.V_2_6_0)) {
            out.writeBoolean(ensureNodeWeighedIn);
        }
        if (out.getVersion().onOrAfter(Version.V_2_17_0)) {
            out.writeBoolean(applyLevelAtTransportLayer);
        }
    }

    @Override
    public String[] indices() {
        return indices;
    }

    @Override
    public ClusterHealthRequest indices(String... indices) {
        this.indices = indices;
        return this;
    }

    @Override
    public IndicesOptions indicesOptions() {
        return indicesOptions;
    }

    @Override
    public boolean includeDataStreams() {
        return true;
    }

    /**
     * Returns the timeout.
     *
     * @return the timeout
     */
    public TimeValue timeout() {
        return timeout;
    }

    /**
     * Waits the for status.
     *
     * @return this instance
     */
    public ClusterHealthStatus waitForStatus() {
        return waitForStatus;
    }

    /**
     * Waits the for status.
     *
     * @param waitForStatus the wait for status
     * @return this instance
     */
    public ClusterHealthRequest waitForStatus(ClusterHealthStatus waitForStatus) {
        this.waitForStatus = waitForStatus;
        return this;
    }

    /**
     * Waits the for yellow status.
     *
     * @return this instance
     */
    public ClusterHealthRequest waitForYellowStatus() {
        return waitForStatus(ClusterHealthStatus.YELLOW);
    }

    /**
     * Waits the for no relocating shards.
     *
     * @return this instance
     */
    public boolean waitForNoRelocatingShards() {
        return waitForNoRelocatingShards;
    }

    /**
     * Waits the for no initializing shards.
     *
     * @return this instance
     */
    public boolean waitForNoInitializingShards() {
        return waitForNoInitializingShards;
    }

    /**
     * Waits the for active shards.
     *
     * @return this instance
     */
    public ActiveShardCount waitForActiveShards() {
        return waitForActiveShards;
    }

    /**
     * Waits the for nodes.
     *
     * @return this instance
     */
    public String waitForNodes() {
        return waitForNodes;
    }

    /**
     * Waits the for events.
     *
     * @return this instance
     */
    public Priority waitForEvents() {
        return this.waitForEvents;
    }

    /**
     * Get the level of detail for the health information to be returned.
     * Only used by the high-level REST Client.
     *
     * @return the level
     */
    public Level level() {
        return level;
    }

    /**
     * Returns the apply level at transport layer flag.
     *
     * @return the apply level at transport layer flag
     */
    public boolean isApplyLevelAtTransportLayer() {
        return applyLevelAtTransportLayer;
    }

    @Override
    public ActionRequestValidationException validate() {
        if (level.equals(Level.AWARENESS_ATTRIBUTES) && indices.length > 0) {
            return addValidationError("awareness_attribute is not a supported parameter with index health", null);
        } else if (!level.equals(Level.AWARENESS_ATTRIBUTES) && awarenessAttribute != null) {
            return addValidationError("level=awareness_attributes is required with awareness_attribute parameter", null);
        }
        if (ensureNodeWeighedIn && local == false) {
            return addValidationError("not a local request to ensure local node commissioned or weighed in", null);
        }
        return null;
    }

    /**
     * The level of the health request.
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public enum Level {
        /**
         * The CLUSTER value.
         */
        CLUSTER,
        /**
         * The INDICES value.
         */
        INDICES,
        /**
         * The SHARDS value.
         */
        SHARDS,
        /**
         * The awareness attributes.
         */
        AWARENESS_ATTRIBUTES
    }

    /**
     * Sets the indices options.
     *
     * @param indicesOptions the indices options
     * @return the value
     */
    public ClusterHealthRequest indicesOptions(final IndicesOptions indicesOptions) {
        this.indicesOptions = indicesOptions;
        return this;
    }
}
