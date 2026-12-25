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

package org.codelibs.fesen.opensearch.search.suggest.completion;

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

/**
 * Stats for completion suggester
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class CompletionStats implements Writeable, ToXContentFragment {

    private static final String COMPLETION = "completion";
    private static final String SIZE_IN_BYTES = "size_in_bytes";
    private static final String SIZE = "size";
    private static final String FIELDS = "fields";

    private long sizeInBytes;
    @Nullable
    private FieldMemoryStats fields;

    /**
     * Creates a new CompletionStats.
     */
    public CompletionStats() {}

    /**
     * Private constructor that takes a builder.
     * This is the sole entry point for creating a new CompletionStats object.
     * @param builder The builder instance containing all the values.
     */
    private CompletionStats(Builder builder) {
        this.sizeInBytes = builder.sizeInBytes;
        this.fields = builder.fields;
    }

    /**
     * Creates a new CompletionStats by reading it from the given input.
     *
     * @param in the input to read from
     * @throws IOException if an I/O error occurs
     */
    public CompletionStats(StreamInput in) throws IOException {
        sizeInBytes = in.readVLong();
        fields = in.readOptionalWriteable(FieldMemoryStats::new);
    }

    /**
     * This constructor will be deprecated starting in version 3.4.0.
     * Use {@link CompletionStats.Builder} instead.
     *
     * @param size the size
     * @param fields the fields
     */
    @Deprecated
    public CompletionStats(long size, @Nullable FieldMemoryStats fields) {
        this.sizeInBytes = size;
        this.fields = fields;
    }

    /**
     * Returns the size in bytes.
     *
     * @return the size in bytes
     */
    public long getSizeInBytes() {
        return sizeInBytes;
    }

    /**
     * Returns the size.
     *
     * @return the size
     */
    public ByteSizeValue getSize() {
        return new ByteSizeValue(sizeInBytes);
    }

    /**
     * Builder for the {@link CompletionStats} class.
     * Provides a fluent API for constructing a CompletionStats object.
     */
    public static class Builder {
        private long sizeInBytes = 0;
        private FieldMemoryStats fields = null;

        /**
         * Creates a new Builder.
         */
        public Builder() {}

        /**
         * Returns the size in bytes.
         *
         * @param bytes the bytes
         * @return the size in bytes
         */
        public Builder sizeInBytes(long bytes) {
            this.sizeInBytes = bytes;
            return this;
        }

        /**
         * Returns the field memory stats.
         *
         * @param fields the fields
         * @return the field memory stats
         */
        public Builder fieldMemoryStats(FieldMemoryStats fields) {
            this.fields = fields;
            return this;
        }

        /**
         * Creates a {@link CompletionStats} object from the builder's current state.
         * @return A new CompletionStats instance.
         */
        public CompletionStats build() {
            return new CompletionStats(this);
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVLong(sizeInBytes);
        out.writeOptionalWriteable(fields);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(COMPLETION);
        builder.humanReadableField(SIZE_IN_BYTES, SIZE, getSize());
        if (fields != null) {
            fields.toXContent(builder, FIELDS, SIZE_IN_BYTES, SIZE);
        }
        builder.endObject();
        return builder;
    }

    /**
     * Adds this instance.
     *
     * @param completion the completion
     */
    public void add(CompletionStats completion) {
        if (completion == null) {
            return;
        }
        sizeInBytes += completion.getSizeInBytes();
        if (completion.fields != null) {
            if (fields == null) {
                fields = completion.fields.copy();
            } else {
                fields.add(completion.fields);
            }
        }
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
