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

package org.codelibs.fesen.opensearch.index.translog;

import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.core.common.Strings;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.Writeable;
import org.codelibs.fesen.opensearch.core.common.unit.ByteSizeValue;
import org.codelibs.fesen.opensearch.core.xcontent.MediaTypeRegistry;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentFragment;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;

import java.io.IOException;

/**
 * Translog statistics
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class TranslogStats implements Writeable, ToXContentFragment {
    private static final String TRANSLOG = "translog";
    private long translogSizeInBytes;
    private int numberOfOperations;
    private long uncommittedSizeInBytes;
    private int uncommittedOperations;
    private long earliestLastModifiedAge;

    /**
     * Stats related to the Remote Translog Store operations
     */
    private final RemoteTranslogStats remoteTranslogStats;

    /**
     * Creates a new TranslogStats.
     */
    public TranslogStats() {
        remoteTranslogStats = new RemoteTranslogStats();
    }

    /**
     * Private constructor that takes a builder.
     * This is the sole entry point for creating a new TranslogStats object.
     * @param builder The builder instance containing all the values.
     */
    private TranslogStats(Builder builder) {
        this.translogSizeInBytes = builder.translogSizeInBytes;
        this.numberOfOperations = builder.numberOfOperations;
        this.uncommittedSizeInBytes = builder.uncommittedSizeInBytes;
        this.uncommittedOperations = builder.uncommittedOperations;
        this.earliestLastModifiedAge = builder.earliestLastModifiedAge;
        this.remoteTranslogStats = builder.remoteTranslogStats;
    }

    /**
     * Creates a new TranslogStats by reading it from the given input.
     *
     * @param in the input to read from
     * @throws IOException if an I/O error occurs
     */
    public TranslogStats(StreamInput in) throws IOException {
        numberOfOperations = in.readVInt();
        translogSizeInBytes = in.readVLong();
        uncommittedOperations = in.readVInt();
        uncommittedSizeInBytes = in.readVLong();
        earliestLastModifiedAge = in.readVLong();
        remoteTranslogStats = in.getVersion().onOrAfter(Version.V_2_10_0)
            ? in.readOptionalWriteable(RemoteTranslogStats::new)
            : new RemoteTranslogStats();
    }

    /**
     * This constructor will be deprecated starting in version 3.4.0.
     * Use {@link TranslogStats.Builder} instead.
     *
     * @param numberOfOperations the number of operations
     * @param translogSizeInBytes the translog size in bytes
     * @param uncommittedOperations the uncommitted operations
     * @param uncommittedSizeInBytes the uncommitted size in bytes
     * @param earliestLastModifiedAge the earliest last modified age
     */
    @Deprecated
    public TranslogStats(
        int numberOfOperations,
        long translogSizeInBytes,
        int uncommittedOperations,
        long uncommittedSizeInBytes,
        long earliestLastModifiedAge
    ) {
        if (numberOfOperations < 0) {
            throw new IllegalArgumentException("numberOfOperations must be >= 0");
        }
        if (translogSizeInBytes < 0) {
            throw new IllegalArgumentException("translogSizeInBytes must be >= 0");
        }
        if (uncommittedOperations < 0) {
            throw new IllegalArgumentException("uncommittedOperations must be >= 0");
        }
        if (uncommittedSizeInBytes < 0) {
            throw new IllegalArgumentException("uncommittedSizeInBytes must be >= 0");
        }
        if (earliestLastModifiedAge < 0) {
            throw new IllegalArgumentException("earliestLastModifiedAge must be >= 0");
        }

        this.numberOfOperations = numberOfOperations;
        this.translogSizeInBytes = translogSizeInBytes;
        this.uncommittedSizeInBytes = uncommittedSizeInBytes;
        this.uncommittedOperations = uncommittedOperations;
        this.earliestLastModifiedAge = earliestLastModifiedAge;
        this.remoteTranslogStats = new RemoteTranslogStats();
    }

    /**
     * Adds the remote translog stats.
     *
     * @param remoteTranslogStats the remote translog stats
     */
    public void addRemoteTranslogStats(RemoteTranslogStats remoteTranslogStats) {
        if (this.remoteTranslogStats != null) {
            this.remoteTranslogStats.add(remoteTranslogStats);
        }
    }

    /**
     * Adds this instance.
     *
     * @param other the other instance
     */
    public void add(TranslogStats other) {
        if (other == null) {
            return;
        }

        this.numberOfOperations += other.numberOfOperations;
        this.translogSizeInBytes += other.translogSizeInBytes;
        this.uncommittedOperations += other.uncommittedOperations;
        this.uncommittedSizeInBytes += other.uncommittedSizeInBytes;
        if (this.earliestLastModifiedAge == 0) {
            this.earliestLastModifiedAge = other.earliestLastModifiedAge;
        } else {
            this.earliestLastModifiedAge = Math.min(this.earliestLastModifiedAge, other.earliestLastModifiedAge);
        }

        addRemoteTranslogStats(other.remoteTranslogStats);
    }

    /**
     * Builder for the {@link TranslogStats} class.
     * Provides a fluent API for constructing a TranslogStats object.
     */
    public static class Builder {
        private int numberOfOperations = 0;
        private long translogSizeInBytes = 0;
        private int uncommittedOperations = 0;
        private long uncommittedSizeInBytes = 0;
        private long earliestLastModifiedAge = 0;
        private final RemoteTranslogStats remoteTranslogStats = new RemoteTranslogStats();

        /**
         * Creates a new Builder.
         */
        public Builder() {}

        /**
         * Returns the number of operations.
         *
         * @param operations the operations
         * @return the number of operations
         */
        public Builder numberOfOperations(int operations) {
            if (operations < 0) {
                throw new IllegalArgumentException("numberOfOperations must be >= 0");
            }
            this.numberOfOperations = operations;
            return this;
        }

        /**
         * Returns the translog size in bytes.
         *
         * @param size the size
         * @return the translog size in bytes
         */
        public Builder translogSizeInBytes(long size) {
            if (size < 0) {
                throw new IllegalArgumentException("translogSizeInBytes must be >= 0");
            }
            this.translogSizeInBytes = size;
            return this;
        }

        /**
         * Returns the uncommitted operations.
         *
         * @param operations the operations
         * @return the uncommitted operations
         */
        public Builder uncommittedOperations(int operations) {
            if (operations < 0) {
                throw new IllegalArgumentException("uncommittedOperations must be >= 0");
            }
            this.uncommittedOperations = operations;
            return this;
        }

        /**
         * Returns the uncommitted size in bytes.
         *
         * @param bytes the bytes
         * @return the uncommitted size in bytes
         */
        public Builder uncommittedSizeInBytes(long bytes) {
            if (bytes < 0) {
                throw new IllegalArgumentException("uncommittedSizeInBytes must be >= 0");
            }
            this.uncommittedSizeInBytes = bytes;
            return this;
        }

        /**
         * Returns the earliest last modified age.
         *
         * @param age the age
         * @return the earliest last modified age
         */
        public Builder earliestLastModifiedAge(long age) {
            if (age < 0) {
                throw new IllegalArgumentException("earliestLastModifiedAge must be >= 0");
            }
            this.earliestLastModifiedAge = age;
            return this;
        }

        /**
         * Creates a {@link TranslogStats} object from the builder's current state.
         * @return A new TranslogStats instance.
         */
        public TranslogStats build() {
            return new TranslogStats(this);
        }
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(TRANSLOG);
        addLocalTranslogStatsXContent(builder);
        if (remoteTranslogStats != null) {
            builder = remoteTranslogStats.toXContent(builder, params);
        }

        builder.endObject();

        return builder;
    }

    @Override
    public String toString() {
        return Strings.toString(MediaTypeRegistry.JSON, this, true, true);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVInt(numberOfOperations);
        out.writeVLong(translogSizeInBytes);
        out.writeVInt(uncommittedOperations);
        out.writeVLong(uncommittedSizeInBytes);
        out.writeVLong(earliestLastModifiedAge);
        if (out.getVersion().onOrAfter(Version.V_2_10_0)) {
            out.writeOptionalWriteable(remoteTranslogStats);
        }
    }

    private void addLocalTranslogStatsXContent(XContentBuilder builder) throws IOException {
        builder.field("operations", numberOfOperations);
        builder.humanReadableField("size_in_bytes", "size", new ByteSizeValue(translogSizeInBytes));
        builder.field("uncommitted_operations", uncommittedOperations);
        builder.humanReadableField("uncommitted_size_in_bytes", "uncommitted_size", new ByteSizeValue(uncommittedSizeInBytes));
        builder.field("earliest_last_modified_age", earliestLastModifiedAge);
    }

    /**
     * Returns the translog size in bytes.
     *
     * @return the translog size in bytes
     */
    public long getTranslogSizeInBytes() {
        return translogSizeInBytes;
    }

    /**
     * Returns the estimated number of operations.
     *
     * @return the estimated number of operations
     */
    public int estimatedNumberOfOperations() {
        return numberOfOperations;
    }

    /**
     * Returns the uncommitted size in bytes.
     *
     * @return the uncommitted size in bytes
     */
    public long getUncommittedSizeInBytes() {
        return uncommittedSizeInBytes;
    }

    /**
     * Returns the uncommitted operations.
     *
     * @return the uncommitted operations
     */
    public int getUncommittedOperations() {
        return uncommittedOperations;
    }

    /**
     * Returns the earliest last modified age.
     *
     * @return the earliest last modified age
     */
    public long getEarliestLastModifiedAge() {
        return earliestLastModifiedAge;
    }

    /**
     * Returns the remote translog stats.
     *
     * @return the remote translog stats
     */
    public RemoteTranslogStats getRemoteTranslogStats() {
        return remoteTranslogStats;
    }
}
