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

package org.codelibs.fesen.opensearch.cluster.metadata;

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PointValues;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.cluster.AbstractDiffable;
import org.codelibs.fesen.opensearch.cluster.Diff;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.core.ParseField;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.Writeable;
import org.codelibs.fesen.opensearch.core.index.Index;
import org.codelibs.fesen.opensearch.core.xcontent.ConstructingObjectParser;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentObject;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Primary DataStream class
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public final class DataStream extends AbstractDiffable<DataStream> implements ToXContentObject {

    /**
     * The BACKING_INDEX_PREFIX constant.
     */
    public static final String BACKING_INDEX_PREFIX = ".ds-";
    /**
     * The TIMESERIES_FIELDNAME constant.
     */
    public static final String TIMESERIES_FIELDNAME = "@timestamp";
    /**
     * The TIMESERIES_LEAF_SORTER constant.
     */
    public static final Comparator<LeafReader> TIMESERIES_LEAF_SORTER = Comparator.comparingLong((LeafReader r) -> {
        try {
            PointValues points = r.getPointValues(TIMESERIES_FIELDNAME);
            if (points != null) {
                // could be a multipoint (probably not) but get the maximum time value anyway
                byte[] sortValue = points.getMaxPackedValue();
                // decode the first dimension because this should not be a multi dimension field
                // it's a bug in the date field if it is
                return LongPoint.decodeDimension(sortValue, 0);
            } else {
                // segment does not have a timestamp field, just return the minimum value
                return Long.MIN_VALUE;
            }
        } catch (IOException e) {
            throw new OpenSearchException("Not a timeseries Index! Field [{}] not found!", TIMESERIES_FIELDNAME);
        }
    }).reversed();

    private final String name;
    private final TimestampField timeStampField;
    private final List<Index> indices;
    private final long generation;

    /**
     * Creates a new DataStream.
     *
     * @param name the name
     * @param timeStampField the time stamp field
     * @param indices the indices
     * @param generation the generation
     */
    public DataStream(String name, TimestampField timeStampField, List<Index> indices, long generation) {
        this.name = name;
        this.timeStampField = timeStampField;
        this.indices = Collections.unmodifiableList(indices);
        this.generation = generation;
        assert indices.size() > 0;
    }

    /**
     * Returns the name.
     *
     * @return the name
     */
    public String getName() {
        return name;
    }

    /**
     * Returns the indices.
     *
     * @return the indices
     */
    public List<Index> getIndices() {
        return indices;
    }

    /**
     * Returns the generation.
     *
     * @return the generation
     */
    public long getGeneration() {
        return generation;
    }

    /**
     * Returns the generation counter of a backing index named {@code .ds-<dataStreamName>-NNNNNN}, or
     * {@link Long#MIN_VALUE} for any other name so that non-convention indices sort before convention-named ones and
     * never become the write index.
     */
    static long backingIndexCounterOrMin(String dataStreamName, String indexName) {
        if (dataStreamName.equals(parseDataStreamName(indexName)) == false) {
            return Long.MIN_VALUE;
        }
        return Long.parseLong(indexName.substring(indexName.lastIndexOf('-') + 1));
    }

    /**
     * If {@code indexName} follows the data stream backing-index naming convention {@code .ds-<dataStream>-NNNNNN}
     * (a numeric counter suffix), returns the {@code <dataStream>} portion; otherwise returns {@code null}.
     *
     * @param indexName the index name
     * @return this instance
     */
    public static String parseDataStreamName(String indexName) {
        if (indexName.startsWith(BACKING_INDEX_PREFIX) == false) {
            return null;
        }
        int counterDash = indexName.lastIndexOf('-');
        if (counterDash <= BACKING_INDEX_PREFIX.length()) {
            return null;
        }
        String counter = indexName.substring(counterDash + 1);
        if (counter.isEmpty()) {
            return null;
        }
        for (int i = 0; i < counter.length(); i++) {
            if (Character.isDigit(counter.charAt(i)) == false) {
                return null;
            }
        }
        return indexName.substring(BACKING_INDEX_PREFIX.length(), counterDash);
    }

    /**
     * Generates the name of the index that conforms to the default naming convention for backing indices
     * on data streams given the specified data stream name and generation.
     *
     * @param dataStreamName name of the data stream
     * @param generation generation of the data stream
     * @return backing index name
     */
    public static String getDefaultBackingIndexName(String dataStreamName, long generation) {
        return String.format(Locale.ROOT, BACKING_INDEX_PREFIX + "%s-%06d", dataStreamName, generation);
    }

    /**
     * Creates a new DataStream by reading it from the given input.
     *
     * @param in the input to read from
     * @throws IOException if an I/O error occurs
     */
    public DataStream(StreamInput in) throws IOException {
        this(in.readString(), new TimestampField(in), in.readList(Index::new), in.readVLong());
    }

    /**
     * Reads the diff from.
     *
     * @param in the input to read from
     * @return the diff from
     * @throws IOException if an I/O error occurs
     */
    public static Diff<DataStream> readDiffFrom(StreamInput in) throws IOException {
        return readDiffFrom(DataStream::new, in);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(name);
        timeStampField.writeTo(out);
        out.writeList(indices);
        out.writeVLong(generation);
    }

    /**
     * The NAME_FIELD constant.
     */
    public static final ParseField NAME_FIELD = new ParseField("name");
    /**
     * The TIMESTAMP_FIELD_FIELD constant.
     */
    public static final ParseField TIMESTAMP_FIELD_FIELD = new ParseField("timestamp_field");
    /**
     * The INDICES_FIELD constant.
     */
    public static final ParseField INDICES_FIELD = new ParseField("indices");
    /**
     * The GENERATION_FIELD constant.
     */
    public static final ParseField GENERATION_FIELD = new ParseField("generation");

    @SuppressWarnings("unchecked")
    private static final ConstructingObjectParser<DataStream, Void> PARSER = new ConstructingObjectParser<>(
        "data_stream",
        args -> new DataStream((String) args[0], (TimestampField) args[1], (List<Index>) args[2], (Long) args[3])
    );

    static {
        PARSER.declareString(ConstructingObjectParser.constructorArg(), NAME_FIELD);
        PARSER.declareObject(ConstructingObjectParser.constructorArg(), TimestampField.PARSER, TIMESTAMP_FIELD_FIELD);
        PARSER.declareObjectArray(ConstructingObjectParser.constructorArg(), (p, c) -> Index.fromXContent(p), INDICES_FIELD);
        PARSER.declareLong(ConstructingObjectParser.constructorArg(), GENERATION_FIELD);
    }

    /**
     * Parses an instance from the given parser.
     *
     * @param parser the parser
     * @return the new XContent
     * @throws IOException if an I/O error occurs
     */
    public static DataStream fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(NAME_FIELD.getPreferredName(), name);
        builder.field(TIMESTAMP_FIELD_FIELD.getPreferredName(), timeStampField);
        builder.field(INDICES_FIELD.getPreferredName(), indices);
        builder.field(GENERATION_FIELD.getPreferredName(), generation);
        builder.endObject();
        return builder;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        DataStream that = (DataStream) o;
        return name.equals(that.name)
            && timeStampField.equals(that.timeStampField)
            && indices.equals(that.indices)
            && generation == that.generation;
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, timeStampField, indices, generation);
    }

    /**
     * A timestamp field.
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public static final class TimestampField implements Writeable, ToXContentObject {

        static ParseField NAME_FIELD = new ParseField("name");

        /**
         * The PARSER constant.
         */
        @SuppressWarnings("unchecked")
        public static final ConstructingObjectParser<TimestampField, Void> PARSER = new ConstructingObjectParser<>(
            "timestamp_field",
            args -> new TimestampField((String) args[0])
        );

        static {
            PARSER.declareString(ConstructingObjectParser.constructorArg(), NAME_FIELD);
        }

        private final String name;

        /**
         * Creates a new TimestampField.
         *
         * @param name the name
         */
        public TimestampField(String name) {
            this.name = name;
        }

        /**
         * Creates a new TimestampField by reading it from the given input.
         *
         * @param in the input to read from
         * @throws IOException if an I/O error occurs
         */
        public TimestampField(StreamInput in) throws IOException {
            this.name = in.readString();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(name);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field(NAME_FIELD.getPreferredName(), name);
            builder.endObject();
            return builder;
        }

        /**
         * Returns this instance as map.
         *
         * @return the map
         */
        public Map<String, Object> toMap() {
            return Collections.singletonMap(NAME_FIELD.getPreferredName(), name);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            TimestampField that = (TimestampField) o;
            return name.equals(that.name);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name);
        }
    }

    /**
     * Returns the time stamp field.
     *
     * @return the time stamp field
     */
    public TimestampField getTimeStampField() {
        return timeStampField;
    }
}
