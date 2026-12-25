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

package org.codelibs.fesen.opensearch.action.admin.indices.datastream;

import org.codelibs.fesen.opensearch.core.index.Index;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import java.util.ArrayList;
import java.util.Map;
import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.action.ActionType;
import org.codelibs.fesen.opensearch.action.IndicesRequest;
import org.codelibs.fesen.opensearch.action.support.IndicesOptions;
import org.codelibs.fesen.opensearch.action.support.clustermanager.ClusterManagerNodeReadRequest;
import org.codelibs.fesen.opensearch.cluster.AbstractDiffable;
import org.codelibs.fesen.opensearch.cluster.health.ClusterHealthStatus;
import org.codelibs.fesen.opensearch.cluster.metadata.DataStream;
import org.codelibs.fesen.opensearch.common.Nullable;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.core.ParseField;
import org.codelibs.fesen.opensearch.core.action.ActionResponse;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentObject;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Transport action for getting a datastream
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class GetDataStreamAction extends ActionType<GetDataStreamAction.Response> {

    /**
     * Creates a new GetDataStreamAction.
     */
    public static final GetDataStreamAction INSTANCE = new GetDataStreamAction();
    /**
     * The NAME constant.
     */
    public static final String NAME = "indices:admin/data_stream/get";

    private GetDataStreamAction() {
        super(NAME, Response::new);
    }

    /**
     * Request for getting data streams
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public static class Request extends ClusterManagerNodeReadRequest<Request> implements IndicesRequest.Replaceable {

        private String[] names;

        /**
         * Creates a new Request.
         *
         * @param names the names
         */
        public Request(String[] names) {
            this.names = names;
        }

        @Override
        public ActionRequestValidationException validate() {
            return null;
        }



        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Request request = (Request) o;
            return Arrays.equals(names, request.names);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(names);
        }

        @Override
        public String[] indices() {
            return names;
        }

        @Override
        public IndicesOptions indicesOptions() {
            // this doesn't really matter since data stream name resolution isn't affected by IndicesOptions and
            // a data stream's backing indices are retrieved from its metadata
            return IndicesOptions.fromOptions(false, true, true, true, false, false, true, false);
        }

        @Override
        public boolean includeDataStreams() {
            return true;
        }

        @Override
        public IndicesRequest indices(String... indices) {
            this.names = indices;
            return this;
        }
    }

    /**
     * Response for getting data streams
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public static class Response extends ActionResponse implements ToXContentObject {
        /** The data_streams field. */
        public static final ParseField DATASTREAMS_FIELD = new ParseField("data_streams");

        /**
         * Data streams information
         *
         * @opensearch.api
         */
        @PublicApi(since = "1.0.0")
        public static class DataStreamInfo extends AbstractDiffable<DataStreamInfo> implements ToXContentObject {

            /** The status field. */
            public static final ParseField STATUS_FIELD = new ParseField("status");
            /** The template field. */
            public static final ParseField INDEX_TEMPLATE_FIELD = new ParseField("template");

            DataStream dataStream;
            ClusterHealthStatus dataStreamStatus;
            @Nullable
            String indexTemplate;

            /**
             * Creates a new DataStreamInfo.
             *
             * @param dataStream the data stream
             * @param dataStreamStatus the data stream status
             * @param indexTemplate the index template
             */
            public DataStreamInfo(DataStream dataStream, ClusterHealthStatus dataStreamStatus, @Nullable String indexTemplate) {
                this.dataStream = dataStream;
                this.dataStreamStatus = dataStreamStatus;
                this.indexTemplate = indexTemplate;
            }

            /**
             * Creates a new DataStreamInfo.
             *
             * @param in the in
             * @throws IOException if an I/O error occurs
             */
            public DataStreamInfo(StreamInput in) throws IOException {
                this(new DataStream(in), ClusterHealthStatus.readFrom(in), in.readOptionalString());
            }

            /**
             * Parses the information of a data stream.
             *
             * @param parser the parser, at the start of the object
             * @return the information
             * @throws IOException if the information cannot be parsed
             */
            @SuppressWarnings("unchecked")
            public static DataStreamInfo fromXContent(XContentParser parser) throws IOException {
                Map<String, Object> info = parser.map();
                List<Index> indices = new ArrayList<>();
                for (Map<String, Object> index : (List<Map<String, Object>>) info.get(DataStream.INDICES_FIELD.getPreferredName())) {
                    indices.add(new Index((String) index.get("index_name"), (String) index.get("index_uuid")));
                }
                Map<String, Object> timestampField = (Map<String, Object>) info.get(DataStream.TIMESTAMP_FIELD_FIELD.getPreferredName());
                return new DataStreamInfo(
                    new DataStream(
                        (String) info.get(DataStream.NAME_FIELD.getPreferredName()),
                        new DataStream.TimestampField((String) timestampField.get("name")),
                        indices,
                        ((Number) info.get(DataStream.GENERATION_FIELD.getPreferredName())).longValue()
                    ),
                    ClusterHealthStatus.fromString((String) info.get(STATUS_FIELD.getPreferredName())),
                    (String) info.get(INDEX_TEMPLATE_FIELD.getPreferredName())
                );
            }

            /**
             * Returns the data stream.
             *
             * @return the data stream
             */
            public DataStream getDataStream() {
                return dataStream;
            }

            /**
             * Returns the data stream status.
             *
             * @return the data stream status
             */
            public ClusterHealthStatus getDataStreamStatus() {
                return dataStreamStatus;
            }

            /**
             * Returns the index template.
             *
             * @return the index template
             */
            @Nullable
            public String getIndexTemplate() {
                return indexTemplate;
            }

            @Override
            public void writeTo(StreamOutput out) throws IOException {
                dataStream.writeTo(out);
                dataStreamStatus.writeTo(out);
                out.writeOptionalString(indexTemplate);
            }

            @Override
            public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
                builder.startObject();
                builder.field(DataStream.NAME_FIELD.getPreferredName(), dataStream.getName());
                builder.field(DataStream.TIMESTAMP_FIELD_FIELD.getPreferredName(), dataStream.getTimeStampField());
                builder.field(DataStream.INDICES_FIELD.getPreferredName(), dataStream.getIndices());
                builder.field(DataStream.GENERATION_FIELD.getPreferredName(), dataStream.getGeneration());
                builder.field(STATUS_FIELD.getPreferredName(), dataStreamStatus);
                if (indexTemplate != null) {
                    builder.field(INDEX_TEMPLATE_FIELD.getPreferredName(), indexTemplate);
                }
                builder.endObject();
                return builder;
            }

            @Override
            public boolean equals(Object o) {
                if (this == o) return true;
                if (o == null || getClass() != o.getClass()) return false;
                DataStreamInfo that = (DataStreamInfo) o;
                return dataStream.equals(that.dataStream)
                    && dataStreamStatus == that.dataStreamStatus
                    && Objects.equals(indexTemplate, that.indexTemplate);
            }

            @Override
            public int hashCode() {
                return Objects.hash(dataStream, dataStreamStatus, indexTemplate);
            }
        }

        private final List<DataStreamInfo> dataStreams;

        /**
         * Creates a new Response.
         *
         * @param dataStreams the data streams
         */
        public Response(List<DataStreamInfo> dataStreams) {
            this.dataStreams = dataStreams;
        }

        /**
         * Creates a new Response.
         *
         * @param in the in
         * @throws IOException if an I/O error occurs
         */
        public Response(StreamInput in) throws IOException {
            this(in.readList(DataStreamInfo::new));
        }

        /**
         * Returns the data streams.
         *
         * @return the data streams
         */
        public List<DataStreamInfo> getDataStreams() {
            return dataStreams;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeList(dataStreams);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.startArray(DATASTREAMS_FIELD.getPreferredName());
            for (DataStreamInfo dataStream : dataStreams) {
                dataStream.toXContent(builder, params);
            }
            builder.endArray();
            builder.endObject();
            return builder;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Response response = (Response) o;
            return dataStreams.equals(response.dataStreams);
        }

        @Override
        public int hashCode() {
            return Objects.hash(dataStreams);
        }
    }


}
