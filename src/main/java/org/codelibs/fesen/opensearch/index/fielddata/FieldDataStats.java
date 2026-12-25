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

package org.codelibs.fesen.opensearch.index.fielddata;

import org.codelibs.fesen.opensearch.common.FieldMemoryStats;
import org.codelibs.fesen.opensearch.common.Nullable;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.Writeable;
import org.codelibs.fesen.opensearch.core.common.unit.ByteSizeValue;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentFragment;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Objects;

/**
 * Encapsulates heap usage for field data
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class FieldDataStats implements Writeable, ToXContentFragment {

    private static final String FIELDDATA = "fielddata";
    private static final String MEMORY_SIZE = "memory_size";
    private static final String MEMORY_SIZE_IN_BYTES = "memory_size_in_bytes";
    private static final String EVICTIONS = "evictions";
    private static final String FIELDS = "fields";
    private long memorySize;
    private long evictions;
    @Nullable
    private FieldMemoryStats fields;

    /**
     * Creates a new FieldDataStats.
     */
    public FieldDataStats() {

    }

    /**
     * Private constructor that takes a builder.
     * This is the sole entry point for creating a new FieldDataStats object.
     * @param builder The builder instance containing all the values.
     */
    private FieldDataStats(Builder builder) {
        this.memorySize = builder.memorySize;
        this.evictions = builder.evictions;
        this.fields = builder.fields;
    }

    /**
     * Creates a new FieldDataStats by reading it from the given input.
     *
     * @param in the input to read from
     * @throws IOException if an I/O error occurs
     */
    public FieldDataStats(StreamInput in) throws IOException {
        memorySize = in.readVLong();
        evictions = in.readVLong();
        fields = in.readOptionalWriteable(FieldMemoryStats::new);
    }

    /**
     * This constructor will be deprecated starting in version 3.4.0.
     * Use {@link FieldDataStats.Builder} instead.
     *
     * @param memorySize the memory size
     * @param evictions the evictions
     * @param fields the fields
     */
    @Deprecated
    public FieldDataStats(long memorySize, long evictions, @Nullable FieldMemoryStats fields) {
        this.memorySize = memorySize;
        this.evictions = evictions;
        this.fields = fields;
    }

    /**
     * Adds this instance.
     *
     * @param stats the stats
     */
    public void add(FieldDataStats stats) {
        if (stats == null) {
            return;
        }
        this.memorySize += stats.memorySize;
        this.evictions += stats.evictions;
        if (stats.fields != null) {
            if (fields == null) {
                fields = stats.fields.copy();
            } else {
                fields.add(stats.fields);
            }
        }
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
     * Builder for the {@link FieldDataStats} class.
     * Provides a fluent API for constructing a FieldDataStats object.
     */
    public static class Builder {
        private long memorySize = 0;
        private long evictions = 0;
        private FieldMemoryStats fields = null;

        /**
         * Creates a new Builder.
         */
        public Builder() {}

        /**
         * Returns the memory size.
         *
         * @param memorySize the memory size
         * @return the memory size
         */
        public Builder memorySize(long memorySize) {
            this.memorySize = memorySize;
            return this;
        }

        /**
         * Returns the evictions.
         *
         * @param evictions the evictions
         * @return the evictions
         */
        public Builder evictions(long evictions) {
            this.evictions = evictions;
            return this;
        }

        /**
         * Returns the field memory stats.
         *
         * @param fields the fields
         * @return the field memory stats
         */
        public Builder fieldMemoryStats(@Nullable FieldMemoryStats fields) {
            this.fields = fields;
            return this;
        }

        /**
         * Creates a {@link FieldDataStats} object from the builder's current state.
         * @return A new FieldDataStats instance.
         */
        public FieldDataStats build() {
            return new FieldDataStats(this);
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVLong(memorySize);
        out.writeVLong(evictions);
        out.writeOptionalWriteable(fields);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(FIELDDATA);
        builder.humanReadableField(MEMORY_SIZE_IN_BYTES, MEMORY_SIZE, getMemorySize());
        builder.field(EVICTIONS, getEvictions());
        if (fields != null) {
            fields.toXContent(builder, FIELDS, MEMORY_SIZE_IN_BYTES, MEMORY_SIZE);
        }
        builder.endObject();
        return builder;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        FieldDataStats that = (FieldDataStats) o;
        return memorySize == that.memorySize && evictions == that.evictions && Objects.equals(fields, that.fields);
    }

    @Override
    public int hashCode() {
        return Objects.hash(memorySize, evictions, fields);
    }

    /**
     * Returns the memory size in bytes.
     *
     * @return the memory size in bytes
     */
    public long getMemorySizeInBytes() {
        return memorySize;
    }

    /**
     * Returns the fields.
     *
     * @return the fields
     */
    public FieldMemoryStats getFields() {
        return fields;
    }
}
