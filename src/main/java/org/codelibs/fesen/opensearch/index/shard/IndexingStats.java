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
 *    http://www.apache.org/licenses/LICENSE-2.0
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

package org.codelibs.fesen.opensearch.index.shard;

import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.common.annotation.DeprecatedApi;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.Writeable;
import org.codelibs.fesen.opensearch.core.rest.RestStatus;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentFragment;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.index.mapper.MapperService;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks indexing statistics
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class IndexingStats implements Writeable, ToXContentFragment {

    /**
     * Internal statistics for indexing
     *
     * @opensearch.api
     */
    @PublicApi(since = "1.0.0")
    public static class Stats implements Writeable, ToXContentFragment {

        /**
         * Tracks item level rest category class codes during indexing
         *
         * @opensearch.api
         */
        @PublicApi(since = "1.0.0")
        @DeprecatedApi(since = "3.4.0")
        public static class DocStatusStats implements Writeable, ToXContentFragment {

            final AtomicLong[] docStatusCounter;

            /**
             * Creates a new DocStatusStats.
             */
            public DocStatusStats() {
                docStatusCounter = new AtomicLong[5];
                for (int i = 0; i < docStatusCounter.length; ++i) {
                    docStatusCounter[i] = new AtomicLong(0);
                }
            }

            /**
             * Creates a new DocStatusStats by reading it from the given input.
             *
             * @param in the input to read from
             * @throws IOException if an I/O error occurs
             */
            public DocStatusStats(StreamInput in) throws IOException {
                docStatusCounter = in.readArray(i -> new AtomicLong(i.readLong()), AtomicLong[]::new);

                assert docStatusCounter.length == 5 : "Length of incoming array should be 5! Got " + docStatusCounter.length;
            }

            /**
             * Accumulate stats from the passed Object
             *
             * @param stats Instance storing {@link DocStatusStats}
             */
            public void add(final DocStatusStats stats) {
                if (null == stats) {
                    return;
                }

                for (int i = 0; i < docStatusCounter.length; ++i) {
                    docStatusCounter[i].addAndGet(stats.docStatusCounter[i].longValue());
                }
            }

            @Override
            public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
                builder.startObject(Fields.DOC_STATUS);

                for (int i = 0; i < docStatusCounter.length; ++i) {
                    long value = docStatusCounter[i].longValue();

                    if (value > 0) {
                        String key = i + 1 + "xx";
                        builder.field(key, value);
                    }
                }

                return builder.endObject();
            }

            @Override
            public void writeTo(StreamOutput out) throws IOException {
                out.writeArray((o, v) -> o.writeLong(v.longValue()), docStatusCounter);
            }

        }

        private long indexCount;
        private long indexTimeInMillis;
        private long indexCurrent;
        private long indexFailedCount;
        private long deleteCount;
        private long deleteTimeInMillis;
        private long deleteCurrent;
        private long noopUpdateCount;
        private long throttleTimeInMillis;
        private boolean isThrottled;
        private final DocStatusStats docStatusStats;
        private long maxLastIndexRequestTimestamp;

        Stats() {
            docStatusStats = null;
        }

        /**
         * Private constructor that takes a builder.
         * This is the sole entry point for creating a new Stats object.
         * @param builder The builder instance containing all the values.
         */
        private Stats(Builder builder) {
            this.indexCount = builder.indexCount;
            this.indexTimeInMillis = builder.indexTimeInMillis;
            this.indexCurrent = builder.indexCurrent;
            this.indexFailedCount = builder.indexFailedCount;
            this.deleteCount = builder.deleteCount;
            this.deleteTimeInMillis = builder.deleteTimeInMillis;
            this.deleteCurrent = builder.deleteCurrent;
            this.noopUpdateCount = builder.noopUpdateCount;
            this.throttleTimeInMillis = builder.throttleTimeInMillis;
            this.isThrottled = builder.isThrottled;
            this.docStatusStats = builder.docStatusStats;
            this.maxLastIndexRequestTimestamp = builder.maxLastIndexRequestTimestamp;
        }

        /**
         * Creates a new Stats by reading it from the given input.
         *
         * @param in the input to read from
         * @throws IOException if an I/O error occurs
         */
        public Stats(StreamInput in) throws IOException {
            indexCount = in.readVLong();
            indexTimeInMillis = in.readVLong();
            indexCurrent = in.readVLong();
            indexFailedCount = in.readVLong();
            deleteCount = in.readVLong();
            deleteTimeInMillis = in.readVLong();
            deleteCurrent = in.readVLong();
            noopUpdateCount = in.readVLong();
            isThrottled = in.readBoolean();
            throttleTimeInMillis = in.readLong();
            if (in.getVersion().onOrAfter(Version.V_3_2_0)) {
                maxLastIndexRequestTimestamp = in.readLong();
            } else {
                maxLastIndexRequestTimestamp = 0L;
            }
            if (in.getVersion().onOrAfter(Version.V_2_11_0) && in.getVersion().before(Version.V_3_4_0)) {
                docStatusStats = in.readOptionalWriteable(DocStatusStats::new);
            } else {
                docStatusStats = null;
            }
        }

        /**
         * This constructor will be deprecated starting in version 3.4.0.
         * Use {@link Builder} instead.
         *
         * @param indexCount the index count
         * @param indexTimeInMillis the index time in milliseconds
         * @param indexCurrent the index current
         * @param indexFailedCount the index failed count
         * @param deleteCount the delete count
         * @param deleteTimeInMillis the delete time in milliseconds
         * @param deleteCurrent the delete current
         * @param noopUpdateCount the noop update count
         * @param isThrottled the is throttled
         * @param throttleTimeInMillis the throttle time in milliseconds
         * @param docStatusStats the doc status stats
         */
        @Deprecated(since = "3.4.0")
        public Stats(
            long indexCount,
            long indexTimeInMillis,
            long indexCurrent,
            long indexFailedCount,
            long deleteCount,
            long deleteTimeInMillis,
            long deleteCurrent,
            long noopUpdateCount,
            boolean isThrottled,
            long throttleTimeInMillis,
            DocStatusStats docStatusStats
        ) {
            this(
                indexCount,
                indexTimeInMillis,
                indexCurrent,
                indexFailedCount,
                deleteCount,
                deleteTimeInMillis,
                deleteCurrent,
                noopUpdateCount,
                isThrottled,
                throttleTimeInMillis,
                docStatusStats,
                0L
            );
        }

        /**
         * This constructor will be deprecated starting in version 3.4.0.
         * Use {@link Builder} instead.
         *
         * @param indexCount the index count
         * @param indexTimeInMillis the index time in milliseconds
         * @param indexCurrent the index current
         * @param indexFailedCount the index failed count
         * @param deleteCount the delete count
         * @param deleteTimeInMillis the delete time in milliseconds
         * @param deleteCurrent the delete current
         * @param noopUpdateCount the noop update count
         * @param isThrottled the is throttled
         * @param throttleTimeInMillis the throttle time in milliseconds
         * @param docStatusStats the doc status stats
         * @param maxLastIndexRequestTimestamp the max last index request timestamp
         */
        @Deprecated(since = "3.4.0")
        public Stats(
            long indexCount,
            long indexTimeInMillis,
            long indexCurrent,
            long indexFailedCount,
            long deleteCount,
            long deleteTimeInMillis,
            long deleteCurrent,
            long noopUpdateCount,
            boolean isThrottled,
            long throttleTimeInMillis,
            DocStatusStats docStatusStats,
            long maxLastIndexRequestTimestamp
        ) {
            this.indexCount = indexCount;
            this.indexTimeInMillis = indexTimeInMillis;
            this.indexCurrent = indexCurrent;
            this.indexFailedCount = indexFailedCount;
            this.deleteCount = deleteCount;
            this.deleteTimeInMillis = deleteTimeInMillis;
            this.deleteCurrent = deleteCurrent;
            this.noopUpdateCount = noopUpdateCount;
            this.isThrottled = isThrottled;
            this.throttleTimeInMillis = throttleTimeInMillis;
            this.docStatusStats = docStatusStats;
            this.maxLastIndexRequestTimestamp = maxLastIndexRequestTimestamp;
        }

        /**
         * Adds this instance.
         *
         * @param stats the stats
         */
        public void add(Stats stats) {
            indexCount += stats.indexCount;
            indexTimeInMillis += stats.indexTimeInMillis;
            indexCurrent += stats.indexCurrent;
            indexFailedCount += stats.indexFailedCount;

            deleteCount += stats.deleteCount;
            deleteTimeInMillis += stats.deleteTimeInMillis;
            deleteCurrent += stats.deleteCurrent;

            noopUpdateCount += stats.noopUpdateCount;
            throttleTimeInMillis += stats.throttleTimeInMillis;
            isThrottled |= stats.isThrottled; // When combining if one is throttled set result to throttled.

            if (getDocStatusStats() != null) {
                getDocStatusStats().add(stats.getDocStatusStats());
            }

            maxLastIndexRequestTimestamp = Math.max(maxLastIndexRequestTimestamp, stats.maxLastIndexRequestTimestamp);
        }

        /**
         * The total amount of time spend on executing index operations.
         *
         * @return the index time
         */
        public TimeValue getIndexTime() {
            return new TimeValue(indexTimeInMillis);
        }

        /**
         * Gets the amount of time in a TimeValue that the index has been under merge throttling control
         *
         * @return the throttle time
         */
        public TimeValue getThrottleTime() {
            return new TimeValue(throttleTimeInMillis);
        }

        /**
         * The total amount of time spend on executing delete operations.
         *
         * @return the delete time
         */
        public TimeValue getDeleteTime() {
            return new TimeValue(deleteTimeInMillis);
        }

        /**
         * Returns the doc status stats.
         *
         * @return the doc status stats
         */
        public DocStatusStats getDocStatusStats() {
            return docStatusStats;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(indexCount);
            out.writeVLong(indexTimeInMillis);
            out.writeVLong(indexCurrent);
            out.writeVLong(indexFailedCount);
            out.writeVLong(deleteCount);
            out.writeVLong(deleteTimeInMillis);
            out.writeVLong(deleteCurrent);
            out.writeVLong(noopUpdateCount);
            out.writeBoolean(isThrottled);
            out.writeLong(throttleTimeInMillis);
            if (out.getVersion().onOrAfter(Version.V_3_2_0)) {
                out.writeLong(maxLastIndexRequestTimestamp);
            }
            if (out.getVersion().onOrAfter(Version.V_2_11_0) && out.getVersion().before(Version.V_3_4_0)) {
                out.writeOptionalWriteable(docStatusStats);
            }
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.field(Fields.INDEX_TOTAL, indexCount);
            builder.humanReadableField(Fields.INDEX_TIME_IN_MILLIS, Fields.INDEX_TIME, getIndexTime());
            builder.field(Fields.INDEX_CURRENT, indexCurrent);
            builder.field(Fields.INDEX_FAILED, indexFailedCount);

            builder.field(Fields.DELETE_TOTAL, deleteCount);
            builder.humanReadableField(Fields.DELETE_TIME_IN_MILLIS, Fields.DELETE_TIME, getDeleteTime());
            builder.field(Fields.DELETE_CURRENT, deleteCurrent);

            builder.field(Fields.NOOP_UPDATE_TOTAL, noopUpdateCount);

            builder.field(Fields.IS_THROTTLED, isThrottled);
            builder.humanReadableField(Fields.THROTTLED_TIME_IN_MILLIS, Fields.THROTTLED_TIME, getThrottleTime());

            if (getDocStatusStats() != null) {
                getDocStatusStats().toXContent(builder, params);
            }

            builder.field(Fields.MAX_LAST_INDEX_REQUEST_TIMESTAMP, maxLastIndexRequestTimestamp);

            return builder;
        }

        /**
         * Builder for the {@link Stats} class.
         * Provides a fluent API for constructing a Stats object.
         */
        public static class Builder {
            private long indexCount = 0;
            private long indexTimeInMillis = 0;
            private long indexCurrent = 0;
            private long indexFailedCount = 0;
            private long deleteCount = 0;
            private long deleteTimeInMillis = 0;
            private long deleteCurrent = 0;
            private long noopUpdateCount = 0;
            private long throttleTimeInMillis = 0;
            private boolean isThrottled = false;
            private DocStatusStats docStatusStats = null;
            private long maxLastIndexRequestTimestamp = 0;

            /**
             * Creates a new Builder.
             */
            public Builder() {}

            /**
             * Indexes the count.
             *
             * @param count the count
             * @return this instance
             */
            public Builder indexCount(long count) {
                this.indexCount = count;
                return this;
            }

            /**
             * Indexes the time in milliseconds.
             *
             * @param time the time
             * @return this instance
             */
            public Builder indexTimeInMillis(long time) {
                this.indexTimeInMillis = time;
                return this;
            }

            /**
             * Indexes the current.
             *
             * @param current the current
             * @return this instance
             */
            public Builder indexCurrent(long current) {
                this.indexCurrent = current;
                return this;
            }

            /**
             * Indexes the failed count.
             *
             * @param count the count
             * @return this instance
             */
            public Builder indexFailedCount(long count) {
                this.indexFailedCount = count;
                return this;
            }

            /**
             * Deletes the count.
             *
             * @param count the count
             * @return this instance
             */
            public Builder deleteCount(long count) {
                this.deleteCount = count;
                return this;
            }

            /**
             * Deletes the time in milliseconds.
             *
             * @param time the time
             * @return this instance
             */
            public Builder deleteTimeInMillis(long time) {
                this.deleteTimeInMillis = time;
                return this;
            }

            /**
             * Deletes the current.
             *
             * @param current the current
             * @return this instance
             */
            public Builder deleteCurrent(long current) {
                this.deleteCurrent = current;
                return this;
            }

            /**
             * Returns the noop update count.
             *
             * @param count the count
             * @return the noop update count
             */
            public Builder noopUpdateCount(long count) {
                this.noopUpdateCount = count;
                return this;
            }

            /**
             * Throttles the time in milliseconds.
             *
             * @param time the time
             * @return this instance
             */
            public Builder throttleTimeInMillis(long time) {
                this.throttleTimeInMillis = time;
                return this;
            }

            /**
             * Returns the throttled flag.
             *
             * @param throttled the throttled
             * @return the throttled flag
             */
            public Builder isThrottled(boolean throttled) {
                this.isThrottled = throttled;
                return this;
            }

            // To be removed soon
            /**
             * Returns the doc status stats.
             *
             * @param stats the stats
             * @return the doc status stats
             */
            public Builder docStatusStats(DocStatusStats stats) {
                this.docStatusStats = stats;
                return this;
            }

            /**
             * Returns the max last index request timestamp.
             *
             * @param timestamp the timestamp
             * @return the max last index request timestamp
             */
            public Builder maxLastIndexRequestTimestamp(long timestamp) {
                this.maxLastIndexRequestTimestamp = timestamp;
                return this;
            }

            /**
             * Creates a {@link Stats} object from the builder's current state.
             * @return A new Stats instance.
             */
            public Stats build() {
                return new Stats(this);
            }
        }

        /**
         * Returns the index count.
         *
         * @return the index count
         */
        public long getIndexCount() {
            return indexCount;
        }

        /**
         * Returns the index failed count.
         *
         * @return the index failed count
         */
        public long getIndexFailedCount() {
            return indexFailedCount;
        }

        /**
         * Returns the index current.
         *
         * @return the index current
         */
        public long getIndexCurrent() {
            return indexCurrent;
        }

        /**
         * Returns the delete count.
         *
         * @return the delete count
         */
        public long getDeleteCount() {
            return deleteCount;
        }

        /**
         * Returns the is throttled.
         *
         * @return the is throttled
         */
        public boolean isThrottled() {
            return isThrottled;
        }

        /**
         * Returns the delete current.
         *
         * @return the delete current
         */
        public long getDeleteCurrent() {
            return deleteCurrent;
        }

        /**
         * Returns the noop update count.
         *
         * @return the noop update count
         */
        public long getNoopUpdateCount() {
            return noopUpdateCount;
        }

        /**
         * Returns the max last index request timestamp.
         *
         * @return the max last index request timestamp
         */
        public long getMaxLastIndexRequestTimestamp() {
            return maxLastIndexRequestTimestamp;
        }
    }

    private final Stats totalStats;

    /**
     * Creates a new IndexingStats.
     */
    public IndexingStats() {
        totalStats = new Stats();
    }

    /**
     * Creates a new IndexingStats by reading it from the given input.
     *
     * @param in the input to read from
     * @throws IOException if an I/O error occurs
     */
    public IndexingStats(StreamInput in) throws IOException {
        totalStats = new Stats(in);
        if (in.getVersion().before(Version.V_2_0_0)) {
            if (in.readBoolean()) {
                Map<String, Stats> typeStats = in.readMap(StreamInput::readString, Stats::new);
                assert typeStats.size() == 1;
                assert typeStats.containsKey(MapperService.SINGLE_MAPPING_NAME);
            }
        }
    }

    /**
     * Creates a new IndexingStats.
     *
     * @param totalStats the total stats
     */
    public IndexingStats(Stats totalStats) {
        this.totalStats = totalStats;
    }

    /**
     * Adds this instance.
     *
     * @param indexingStats the indexing stats
     */
    public void add(IndexingStats indexingStats) {
        if (indexingStats == null) {
            return;
        }
        addTotals(indexingStats);
    }

    /**
     * Adds the totals.
     *
     * @param indexingStats the indexing stats
     */
    public void addTotals(IndexingStats indexingStats) {
        if (indexingStats == null) {
            return;
        }
        totalStats.add(indexingStats.totalStats);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, ToXContent.Params params) throws IOException {
        builder.startObject(Fields.INDEXING);
        totalStats.toXContent(builder, params);
        builder.endObject();
        return builder;
    }

    /**
     * Fields for indexing statistics
     *
     * @opensearch.internal
     */
    private static final class Fields {
        static final String INDEXING = "indexing";
        static final String INDEX_TOTAL = "index_total";
        static final String INDEX_TIME = "index_time";
        static final String INDEX_TIME_IN_MILLIS = "index_time_in_millis";
        static final String INDEX_CURRENT = "index_current";
        static final String INDEX_FAILED = "index_failed";
        static final String DELETE_TOTAL = "delete_total";
        static final String DELETE_TIME = "delete_time";
        static final String DELETE_TIME_IN_MILLIS = "delete_time_in_millis";
        static final String DELETE_CURRENT = "delete_current";
        static final String NOOP_UPDATE_TOTAL = "noop_update_total";
        static final String IS_THROTTLED = "is_throttled";
        static final String THROTTLED_TIME_IN_MILLIS = "throttle_time_in_millis";
        static final String THROTTLED_TIME = "throttle_time";
        static final String DOC_STATUS = "doc_status";
        static final String MAX_LAST_INDEX_REQUEST_TIMESTAMP = "max_last_index_request_timestamp";
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        totalStats.writeTo(out);
        if (out.getVersion().before(Version.V_2_0_0)) {
            out.writeBoolean(false);
        }
    }


    /**
     * Returns the total.
     *
     * @return the total
     */
    public IndexingStats.Stats getTotal() {
        return totalStats;
    }
}
