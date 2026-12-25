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

package org.codelibs.fesen.opensearch.action.bulk;

import org.codelibs.fesen.opensearch.ExceptionsHelper;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.action.DocWriteRequest.OpType;
import org.codelibs.fesen.opensearch.action.DocWriteResponse;
import org.codelibs.fesen.opensearch.action.delete.DeleteResponse;
import org.codelibs.fesen.opensearch.action.index.IndexResponse;
import org.codelibs.fesen.opensearch.action.update.UpdateResponse;
import org.codelibs.fesen.opensearch.common.CheckedConsumer;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.common.xcontent.StatusToXContentObject;
import org.codelibs.fesen.opensearch.core.ParseField;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.Writeable;
import org.codelibs.fesen.opensearch.core.index.shard.ShardId;
import org.codelibs.fesen.opensearch.core.rest.RestStatus;
import org.codelibs.fesen.opensearch.core.xcontent.ConstructingObjectParser;
import org.codelibs.fesen.opensearch.core.xcontent.MediaTypeRegistry;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentFragment;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.index.mapper.MapperService;
import org.codelibs.fesen.opensearch.index.seqno.SequenceNumbers;

import java.io.IOException;

import static org.codelibs.fesen.opensearch.core.xcontent.ConstructingObjectParser.constructorArg;
import static org.codelibs.fesen.opensearch.core.xcontent.ConstructingObjectParser.optionalConstructorArg;
import static org.codelibs.fesen.opensearch.core.xcontent.XContentParserUtils.ensureExpectedToken;
import static org.codelibs.fesen.opensearch.core.xcontent.XContentParserUtils.throwUnknownField;

/**
 * Represents a single item response for an action executed as part of the bulk API. Holds the index/type/id
 * of the relevant action, and if it has failed or not (with the failure message in case it failed).
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class BulkItemResponse implements Writeable, StatusToXContentObject {

    private static final String _INDEX = "_index";
    private static final String _ID = "_id";
    private static final String STATUS = "status";
    private static final String ERROR = "error";

    /**
     * The numeric order of the item matching the same request order in the bulk request.
     *
     * @return the item id
     */
    public int getItemId() {
        return id;
    }

    /**
     * The operation type ("index", "create" or "delete").
     *
     * @return the op type
     */
    public OpType getOpType() {
        return this.opType;
    }

    /**
     * The version of the action.
     *
     * @return the version
     */
    public long getVersion() {
        if (failure != null) {
            return -1;
        }
        return response.getVersion();
    }

    /**
     * The actual response ({@link IndexResponse} or {@link DeleteResponse}). {@code null} in
     * case of failure.
     *
     * @param <T> the t
     * @return the response
     */
    public <T extends DocWriteResponse> T getResponse() {
        return (T) response;
    }

    /**
     * Sets the write thin.
     *
     * @param out the out
     * @throws IOException if an I/O error occurs
     */
    public void writeThin(StreamOutput out) throws IOException {
        out.writeVInt(id);
        out.writeByte(opType.getId());

        if (response == null) {
            out.writeByte((byte) 2);
        } else {
            writeResponseType(out);
            response.writeThin(out);
        }
        if (failure == null) {
            out.writeBoolean(false);
        } else {
            out.writeBoolean(true);
            failure.writeTo(out);
        }
    }


    @Override
    public RestStatus status() {
        return failure == null ? response.status() : failure.getStatus();
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.startObject(opType.getLowercase());
        if (failure == null) {
            response.innerToXContent(builder, params);
            builder.field(STATUS, response.status().getStatus());
        } else {
            builder.field(_INDEX, failure.getIndex());
            builder.field(_ID, failure.getId());
            builder.field(STATUS, failure.getStatus().getStatus());
            builder.startObject(ERROR);
            OpenSearchException.generateThrowableXContent(builder, params, failure.getCause());
            builder.endObject();
        }
        builder.endObject();
        builder.endObject();
        return builder;
    }

    /**
     * Represents a failure.
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public static class Failure implements Writeable, ToXContentFragment {
        /**
         * The INDEX_FIELD constant.
         */
        public static final String INDEX_FIELD = "index";
        /**
         * The ID_FIELD constant.
         */
        public static final String ID_FIELD = "id";
        /**
         * The CAUSE_FIELD constant.
         */
        public static final String CAUSE_FIELD = "cause";
        /**
         * The STATUS_FIELD constant.
         */
        public static final String STATUS_FIELD = "status";

        private final String index;
        private final String id;
        private final Exception cause;
        private final RestStatus status;
        private final long seqNo;
        private final long term;
        private final boolean aborted;
        private final FailureSource source;

        /**
         * The source of the failure, denotes which step has failure during the bulk processing.
         */
        @PublicApi(since = "3.0.0")
        public enum FailureSource {
            /**
             * The UNKNOWN value.
             */
            UNKNOWN((byte) 0),
            // Pipeline execution failure
            /**
             * The PIPELINE value.
             */
            PIPELINE((byte) 1),
            /**
             * The VALIDATION value.
             */
            VALIDATION((byte) 2),
            /**
             * The WRITE_PROCESSING value.
             */
            WRITE_PROCESSING((byte) 3);

            private final byte sourceType;

            FailureSource(byte sourceType) {
                this.sourceType = sourceType;
            }

            /**
             * Returns the source type.
             *
             * @return the source type
             */
            public byte getSourceType() {
                return sourceType;
            }

            /**
             * Creates an instance from source type.
             *
             * @param sourceType the source type
             * @return the new source type
             */
            public static FailureSource fromSourceType(byte sourceType) {
                return switch (sourceType) {
                    case 0 -> UNKNOWN;
                    case 1 -> PIPELINE;
                    case 2 -> VALIDATION;
                    case 3 -> WRITE_PROCESSING;
                    default -> throw new IllegalArgumentException("Unknown failure source: [" + sourceType + "]");
                };
            }
        }

        /**
         * The PARSER constant.
         */
        public static final ConstructingObjectParser<Failure, Void> PARSER = new ConstructingObjectParser<>(
            "bulk_failures",
            true,
            a -> new Failure((String) a[0], (String) a[1], (Exception) a[2], RestStatus.fromCode((int) a[3]))
        );
        static {
            PARSER.declareString(constructorArg(), new ParseField(INDEX_FIELD));
            PARSER.declareString(optionalConstructorArg(), new ParseField(ID_FIELD));
            PARSER.declareObject(constructorArg(), (p, c) -> OpenSearchException.fromXContent(p), new ParseField(CAUSE_FIELD));
            PARSER.declareInt(constructorArg(), new ParseField(STATUS_FIELD));
        }

        /**
         * Creates a new Failure.
         *
         * @param index the index
         * @param id the identifier
         * @param cause the cause
         * @param status the status
         */
        public Failure(String index, String id, Exception cause, RestStatus status) {
            this(
                index,
                id,
                cause,
                status,
                SequenceNumbers.UNASSIGNED_SEQ_NO,
                SequenceNumbers.UNASSIGNED_PRIMARY_TERM,
                false,
                FailureSource.UNKNOWN
            );
        }

        private Failure(
            String index,
            String id,
            Exception cause,
            RestStatus status,
            long seqNo,
            long term,
            boolean aborted,
            FailureSource source
        ) {
            this.index = index;
            this.id = id;
            this.cause = cause;
            this.status = status;
            this.seqNo = seqNo;
            this.term = term;
            this.aborted = aborted;
            this.source = source;
        }

        /**
         * Read from a stream.
         *
         * @param in the input to read from
         * @throws IOException if an I/O error occurs
         */
        public Failure(StreamInput in) throws IOException {
            index = in.readString();
            if (in.getVersion().before(Version.V_2_0_0)) {
                in.readString();
                // can't make an assertion about type names here because too many tests still set their own
                // types bypassing various checks
            }
            id = in.readOptionalString();
            cause = in.readException();
            status = ExceptionsHelper.status(cause);
            seqNo = in.readZLong();
            term = in.readVLong();
            aborted = in.readBoolean();
            if (in.getVersion().onOrAfter(Version.V_3_0_0)) {
                source = FailureSource.fromSourceType(in.readByte());
            } else {
                source = FailureSource.UNKNOWN;
            }
        }

        /**
         * The operation sequence number generated by primary
         * NOTE: {@link SequenceNumbers#UNASSIGNED_SEQ_NO}
         * indicates sequence number was not generated by primary
         *
         * @return the seq no
         */
        public long getSeqNo() {
            return seqNo;
        }

        /**
         * The operation primary term of the primary
         * NOTE: {@link SequenceNumbers#UNASSIGNED_PRIMARY_TERM}
         * indicates primary term was not assigned by primary
         *
         * @return the term
         */
        public long getTerm() {
            return term;
        }

        /**
         * Whether this failure is the result of an <em>abort</em>.
         * If {@code true}, the request to which this failure relates should never be retried, regardless of the {@link #getCause() cause}.
         *
         * @return whether aborted is set
         */
        public boolean isAborted() {
            return aborted;
        }

        /**
         * Returns the source.
         *
         * @return the source
         */
        public FailureSource getSource() {
            return source;
        }


        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(index);
            if (out.getVersion().before(Version.V_2_0_0)) {
                out.writeString(MapperService.SINGLE_MAPPING_NAME);
            }
            out.writeOptionalString(id);
            out.writeException(cause);
            out.writeZLong(seqNo);
            out.writeVLong(term);
            out.writeBoolean(aborted);
            if (out.getVersion().onOrAfter(Version.V_3_0_0)) {
                out.writeByte(source.getSourceType());
            }
        }

        /**
         * The index name of the action.
         *
         * @return the index
         */
        public String getIndex() {
            return this.index;
        }

        /**
         * The id of the action.
         *
         * @return the identifier
         */
        public String getId() {
            return id;
        }

        /**
         * The failure message.
         *
         * @return the message
         */
        public String getMessage() {
            return this.cause.toString();
        }

        /**
         * The rest status.
         *
         * @return the status
         */
        public RestStatus getStatus() {
            return this.status;
        }

        /**
         * The actual cause of the failure.
         *
         * @return the cause
         */
        public Exception getCause() {
            return cause;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.field(INDEX_FIELD, index);
            if (id != null) {
                builder.field(ID_FIELD, id);
            }
            builder.startObject(CAUSE_FIELD);
            OpenSearchException.generateThrowableXContent(builder, params, cause);
            builder.endObject();
            builder.field(STATUS_FIELD, status.getStatus());
            return builder;
        }

        @Override
        public String toString() {
            return Strings.toString(MediaTypeRegistry.JSON, this);
        }
    }

    private int id;

    private OpType opType;

    private DocWriteResponse response;

    private Failure failure;

    BulkItemResponse() {}

    BulkItemResponse(StreamInput in) throws IOException {
        id = in.readVInt();
        opType = OpType.fromId(in.readByte());

        byte type = in.readByte();
        if (type == 0) {
            response = new IndexResponse(in);
        } else if (type == 1) {
            response = new DeleteResponse(in);
        } else if (type == 3) { // make 3 instead of 2, because 2 is already in use for 'no responses'
            response = new UpdateResponse(in);
        } else if (type != 2) {
            throw new IllegalArgumentException("Unexpected type [" + type + "]");
        }

        if (in.readBoolean()) {
            failure = new Failure(in);
        }
    }

    /**
     * Creates a new BulkItemResponse.
     *
     * @param id the identifier
     * @param opType the op type
     * @param response the response
     */
    public BulkItemResponse(int id, OpType opType, DocWriteResponse response) {
        this.id = id;
        this.response = response;
        this.opType = opType;
    }

    /**
     * Creates a new BulkItemResponse.
     *
     * @param id the identifier
     * @param opType the op type
     * @param failure the failure
     */
    public BulkItemResponse(int id, OpType opType, Failure failure) {
        this.id = id;
        this.opType = opType;
        this.failure = failure;
    }

    /**
     * The index name of the action.
     *
     * @return the index
     */
    public String getIndex() {
        if (failure != null) {
            return failure.getIndex();
        }
        return response.getIndex();
    }

    /**
     * The id of the action.
     *
     * @return the identifier
     */
    public String getId() {
        if (failure != null) {
            return failure.getId();
        }
        return response.getId();
    }

    /**
     * Is this a failed execution of an operation.
     *
     * @return the failed flag
     */
    public boolean isFailed() {
        return failure != null;
    }

    /**
     * The failure message, {@code null} if it did not fail.
     *
     * @return the failure message
     */
    public String getFailureMessage() {
        if (failure != null) {
            return failure.getMessage();
        }
        return null;
    }

    /**
     * The actual failure object if there was a failure.
     *
     * @return the failure
     */
    public Failure getFailure() {
        return this.failure;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVInt(id);
        out.writeByte(opType.getId());

        if (response == null) {
            out.writeByte((byte) 2);
        } else {
            writeResponseType(out);
            response.writeTo(out);
        }
        if (failure == null) {
            out.writeBoolean(false);
        } else {
            out.writeBoolean(true);
            failure.writeTo(out);
        }
    }

    private void writeResponseType(StreamOutput out) throws IOException {
        switch (response) {
            case IndexResponse ignored -> out.writeByte((byte) 0);
            case DeleteResponse ignored -> out.writeByte((byte) 1);
            case UpdateResponse ignored -> out.writeByte((byte) 3); // make 3 instead of 2, because 2 is already in use for 'no responses'
            default -> throw new IllegalStateException("Unexpected response type found [" + response.getClass() + "]");
        }
    }
}
