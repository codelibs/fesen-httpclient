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

package org.codelibs.fesen.opensearch.action.admin.indices.readonly;

import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.client.util.NodesResponseUtils;
import java.util.ArrayList;
import org.codelibs.fesen.opensearch.action.support.clustermanager.ShardsAcknowledgedResponse;
import org.codelibs.fesen.opensearch.cluster.metadata.IndexMetadata;
import org.codelibs.fesen.opensearch.common.Nullable;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.core.action.support.DefaultShardOperationFailedException;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.Writeable;
import org.codelibs.fesen.opensearch.core.common.util.CollectionUtils;
import org.codelibs.fesen.opensearch.core.index.Index;
import org.codelibs.fesen.opensearch.core.xcontent.MediaTypeRegistry;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentFragment;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static java.util.Collections.unmodifiableList;

/**
 * Transport response to open an index.
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class AddIndexBlockResponse extends ShardsAcknowledgedResponse {

    private final List<AddBlockResult> indices;

    AddIndexBlockResponse(StreamInput in) throws IOException {
        super(in, true);
        indices = unmodifiableList(in.readList(AddBlockResult::new));
    }

    /**
     * Creates a new AddIndexBlockResponse.
     *
     * @param acknowledged the acknowledged
     * @param shardsAcknowledged the shards acknowledged
     * @param indices the indices
     */
    public AddIndexBlockResponse(final boolean acknowledged, final boolean shardsAcknowledged, final List<AddBlockResult> indices) {
        super(acknowledged, shardsAcknowledged);
        this.indices = unmodifiableList(Objects.requireNonNull(indices));
    }

    /**
     * Returns the indices.
     *
     * @return the indices
     */
    public List<AddBlockResult> getIndices() {
        return indices;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        writeShardsAcknowledged(out);
        out.writeList(indices);
    }

    @Override
    protected void addCustomFields(final XContentBuilder builder, final Params params) throws IOException {
        super.addCustomFields(builder, params);
        builder.startArray("indices");
        for (AddBlockResult index : indices) {
            index.toXContent(builder, params);
        }
        builder.endArray();
    }

    @Override
    public String toString() {
        return Strings.toString(MediaTypeRegistry.JSON, this);
    }

    /**
     * Result for adding a block
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public static class AddBlockResult implements Writeable, ToXContentFragment {

        private final Index index;
        private final @Nullable Exception exception;
        private final @Nullable AddBlockShardResult[] shards;

        /**
         * Creates a new AddBlockResult.
         *
         * @param index the index
         */
        public AddBlockResult(final Index index) {
            this(index, null, null);
        }

        /**
         * Creates a new AddBlockResult.
         *
         * @param index the index
         * @param failure the failure
         */
        public AddBlockResult(final Index index, final Exception failure) {
            this(index, Objects.requireNonNull(failure), null);
        }

        /**
         * Creates a new AddBlockResult.
         *
         * @param index the index
         * @param shards the shards
         */
        public AddBlockResult(final Index index, final AddBlockShardResult[] shards) {
            this(index, null, Objects.requireNonNull(shards));
        }

        private AddBlockResult(final Index index, @Nullable final Exception exception, @Nullable final AddBlockShardResult[] shards) {
            this.index = Objects.requireNonNull(index);
            this.exception = exception;
            this.shards = shards;
        }

        AddBlockResult(final StreamInput in) throws IOException {
            this.index = new Index(in);
            this.exception = in.readException();
            this.shards = in.readOptionalArray(AddBlockShardResult::new, AddBlockShardResult[]::new);
        }

        @Override
        public void writeTo(final StreamOutput out) throws IOException {
            index.writeTo(out);
            out.writeException(exception);
            out.writeOptionalArray(shards);
        }

        /**
         * Returns the index.
         *
         * @return the index
         */
        public Index getIndex() {
            return index;
        }

        /**
         * Returns the exception.
         *
         * @return the exception
         */
        public Exception getException() {
            return exception;
        }

        /**
         * Returns the shards.
         *
         * @return the shards
         */
        public AddBlockShardResult[] getShards() {
            return shards;
        }

        /**
         * Returns whether there are failures.
         *
         * @return the value
         */
        public boolean hasFailures() {
            if (exception != null) {
                return true;
            }
            if (shards != null) {
                for (AddBlockShardResult shard : shards) {
                    if (shard.hasFailures()) {
                        return true;
                    }
                }
            }
            return false;
        }

        @Override
        public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
            builder.startObject();
            {
                builder.field("name", index.getName());
                if (hasFailures()) {
                    if (exception != null) {
                        builder.startObject("exception");
                        OpenSearchException.generateFailureXContent(builder, params, exception, true);
                        builder.endObject();
                    } else {
                        builder.startArray("failed_shards");
                        for (AddBlockShardResult shard : shards) {
                            if (shard.hasFailures()) {
                                shard.toXContent(builder, params);
                            }
                        }
                        builder.endArray();
                    }
                } else {
                    builder.field("blocked", true);
                }
            }
            return builder.endObject();
        }

        @Override
        public String toString() {
            return Strings.toString(MediaTypeRegistry.JSON, this);
        }
    }

    /**
     * Per shard result for adding a block
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public static class AddBlockShardResult implements Writeable, ToXContentFragment {

        private final int id;
        private final Failure[] failures;

        /**
         * Creates a new AddBlockShardResult.
         *
         * @param id the id
         * @param failures the failures
         */
        public AddBlockShardResult(final int id, final Failure[] failures) {
            this.id = id;
            this.failures = failures;
        }

        AddBlockShardResult(final StreamInput in) throws IOException {
            this.id = in.readVInt();
            this.failures = in.readOptionalArray(Failure::readFailure, Failure[]::new);
        }

        @Override
        public void writeTo(final StreamOutput out) throws IOException {
            out.writeVInt(id);
            out.writeOptionalArray(failures);
        }

        /**
         * Returns whether there are failures.
         *
         * @return the value
         */
        public boolean hasFailures() {
            return CollectionUtils.isEmpty(failures) == false;
        }

        /**
         * Returns the id.
         *
         * @return the id
         */
        public int getId() {
            return id;
        }

        /**
         * Returns the failures.
         *
         * @return the failures
         */
        public Failure[] getFailures() {
            return failures;
        }

        @Override
        public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
            builder.startObject();
            {
                builder.field("id", String.valueOf(id));
                builder.startArray("failures");
                if (failures != null) {
                    for (Failure failure : failures) {
                        failure.toXContent(builder, params);
                    }
                }
                builder.endArray();
            }
            return builder.endObject();
        }

        @Override
        public String toString() {
            return Strings.toString(MediaTypeRegistry.JSON, this);
        }

        /**
         * Contains failure information
         *
         * @opensearch.api
         */
        @PublicApi(since = "1.0.0")
        public static class Failure extends DefaultShardOperationFailedException {

            private @Nullable String nodeId;

            private Failure(StreamInput in) throws IOException {
                super(in);
                nodeId = in.readOptionalString();
            }

            /**
             * Creates a new Failure.
             *
             * @param index the index
             * @param shardId the shard id
             * @param reason the reason
             */
            public Failure(final String index, final int shardId, final Throwable reason) {
                this(index, shardId, reason, null);
            }

            /**
             * Creates a new Failure.
             *
             * @param index the index
             * @param shardId the shard id
             * @param reason the reason
             * @param nodeId the node id
             */
            public Failure(final String index, final int shardId, final Throwable reason, final String nodeId) {
                super(index, shardId, reason);
                this.nodeId = nodeId;
            }

            /**
             * Returns the node id.
             *
             * @return the node id
             */
            public String getNodeId() {
                return nodeId;
            }

            @Override
            public void writeTo(final StreamOutput out) throws IOException {
                super.writeTo(out);
                out.writeOptionalString(nodeId);
            }

            @Override
            public XContentBuilder innerToXContent(final XContentBuilder builder, final Params params) throws IOException {
                if (nodeId != null) {
                    builder.field("node", nodeId);
                }
                return super.innerToXContent(builder, params);
            }

            @Override
            public String toString() {
                return Strings.toString(MediaTypeRegistry.JSON, this);
            }

            static Failure readFailure(final StreamInput in) throws IOException {
                return new Failure(in);
            }
        }
    }

    /**
     * Parses the response of the API.
     *
     * @param parser the parser of the response
     * @return the response
     * @throws IOException if the response cannot be parsed
     */
    public static AddIndexBlockResponse fromXContent(final XContentParser parser) throws IOException {
        final Map<String, Object> response = parser.map();
        final List<AddBlockResult> results = new ArrayList<>();
        if (response.get("indices") instanceof final List<?> indices) {
            for (final Object item : indices) {
                results.add(result((Map<?, ?>) item));
            }
        }
        return new AddIndexBlockResponse(Boolean.TRUE.equals(response.get("acknowledged")),
                Boolean.TRUE.equals(response.get("shards_acknowledged")), results);
    }

    private static AddBlockResult result(final Map<?, ?> properties) {
        // the response does not have the UUID
        final Index index = new Index(properties.get("name").toString(), IndexMetadata.INDEX_UUID_NA_VALUE);
        if (properties.get("exception") != null) {
            return new AddBlockResult(index, NodesResponseUtils.cause(properties.get("exception")));
        }
        if (properties.get("failed_shards") instanceof final List<?> list) {
            final List<AddBlockShardResult> shards = new ArrayList<>();
            for (final Object item : list) {
                final Map<?, ?> shard = (Map<?, ?>) item;
                final int id = Integer.parseInt(shard.get("id").toString());
                final List<AddBlockShardResult.Failure> failures = new ArrayList<>();
                for (final Object value : (List<?>) shard.get("failures")) {
                    final Map<?, ?> failure = (Map<?, ?>) value;
                    failures.add(new AddBlockShardResult.Failure(index.getName(), id, NodesResponseUtils.cause(failure.get("reason")),
                            (String) failure.get("node")));
                }
                shards.add(new AddBlockShardResult(id, failures.toArray(new AddBlockShardResult.Failure[0])));
            }
            return new AddBlockResult(index, shards.toArray(new AddBlockShardResult[0]));
        }
        return new AddBlockResult(index);
    }
}
