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

package org.codelibs.fesen.opensearch.index.cache.request;

import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.Writeable;
import org.codelibs.fesen.opensearch.core.common.unit.ByteSizeValue;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentFragment;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;

import java.io.IOException;

/**
 * Request for the query cache statistics
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class RequestCacheStats implements Writeable, ToXContentFragment {

    private long memorySize;
    private long evictions;
    private long hitCount;
    private long missCount;

    /**
     * Creates a new RequestCacheStats.
     */
    public RequestCacheStats() {}

    /**
     * Private constructor that takes a builder.
     * This is the sole entry point for creating a new RequestCacheStats object.
     * @param builder The builder instance containing all the values.
     */
    private RequestCacheStats(Builder builder) {
        this.memorySize = builder.memorySize;
        this.evictions = builder.evictions;
        this.hitCount = builder.hitCount;
        this.missCount = builder.missCount;
    }

    /**
     * Creates a new RequestCacheStats by reading it from the given input.
     *
     * @param in the input to read from
     * @throws IOException if an I/O error occurs
     */
    public RequestCacheStats(StreamInput in) throws IOException {
        memorySize = in.readVLong();
        evictions = in.readVLong();
        hitCount = in.readVLong();
        missCount = in.readVLong();
    }

    /**
     * This constructor will be deprecated starting in version 3.4.0.
     * Use {@link Builder} instead.
     *
     * @param memorySize the memory size
     * @param evictions the evictions
     * @param hitCount the hit count
     * @param missCount the miss count
     */
    @Deprecated
    public RequestCacheStats(long memorySize, long evictions, long hitCount, long missCount) {
        this.memorySize = memorySize;
        this.evictions = evictions;
        this.hitCount = hitCount;
        this.missCount = missCount;
    }

    /**
     * Adds this instance.
     *
     * @param stats the stats
     */
    public void add(RequestCacheStats stats) {
        this.memorySize += stats.memorySize;
        this.evictions += stats.evictions;
        this.hitCount += stats.hitCount;
        this.missCount += stats.missCount;
    }

    /**
     * Returns the memory size.
     *
     * @return the memory size
     */
    public ByteSizeValue getMemorySize() {
        return new ByteSizeValue(memorySize);
    }

    /**
     * Returns the evictions.
     *
     * @return the evictions
     */
    public long getEvictions() {
        return this.evictions;
    }

    /**
     * Returns the hit count.
     *
     * @return the hit count
     */
    public long getHitCount() {
        return this.hitCount;
    }

    /**
     * Returns the miss count.
     *
     * @return the miss count
     */
    public long getMissCount() {
        return this.missCount;
    }

    /**
     * Builder for the {@link RequestCacheStats} class.
     * Provides a fluent API for constructing a RequestCacheStats object.
     */
    public static class Builder {
        private long memorySize = 0;
        private long evictions = 0;
        private long hitCount = 0;
        private long missCount = 0;

        /**
         * Creates a new Builder.
         */
        public Builder() {}

        /**
         * Returns the memory size.
         *
         * @param count the count
         * @return the memory size
         */
        public Builder memorySize(long count) {
            this.memorySize = count;
            return this;
        }

        /**
         * Returns the evictions.
         *
         * @param count the count
         * @return the evictions
         */
        public Builder evictions(long count) {
            this.evictions = count;
            return this;
        }

        /**
         * Returns the hit count.
         *
         * @param count the count
         * @return the hit count
         */
        public Builder hitCount(long count) {
            this.hitCount = count;
            return this;
        }

        /**
         * Returns the miss count.
         *
         * @param count the count
         * @return the miss count
         */
        public Builder missCount(long count) {
            this.missCount = count;
            return this;
        }

        /**
         * Creates a {@link RequestCacheStats} object from the builder's current state.
         * @return A new RequestCacheStats instance.
         */
        public RequestCacheStats build() {
            return new RequestCacheStats(this);
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVLong(memorySize);
        out.writeVLong(evictions);
        out.writeVLong(hitCount);
        out.writeVLong(missCount);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(Fields.REQUEST_CACHE_STATS);
        builder.humanReadableField(Fields.MEMORY_SIZE_IN_BYTES, Fields.MEMORY_SIZE, getMemorySize());
        builder.field(Fields.EVICTIONS, getEvictions());
        builder.field(Fields.HIT_COUNT, getHitCount());
        builder.field(Fields.MISS_COUNT, getMissCount());
        builder.endObject();
        return builder;
    }

    /**
     * Fields used for parsing and toXContent
     *
     * @opensearch.internal
     */
    static final class Fields {
        static final String REQUEST_CACHE_STATS = "request_cache";
        static final String MEMORY_SIZE = "memory_size";
        static final String MEMORY_SIZE_IN_BYTES = "memory_size_in_bytes";
        static final String EVICTIONS = "evictions";
        static final String HIT_COUNT = "hit_count";
        static final String MISS_COUNT = "miss_count";
    }

    /**
     * Returns the memory size in bytes.
     *
     * @return the memory size in bytes
     */
    public long getMemorySizeInBytes() {
        return memorySize;
    }
}
