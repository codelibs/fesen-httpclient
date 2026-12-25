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

package org.codelibs.fesen.opensearch.index.warmer;

import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.Writeable;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentFragment;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;

import java.io.IOException;

/**
 * Stats collected about the warmer
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class WarmerStats implements Writeable, ToXContentFragment {

    private long current;

    private long total;

    private long totalTimeInMillis;

    /**
     * Creates a new WarmerStats.
     */
    public WarmerStats() {

    }

    /**
     * Private constructor that takes a builder.
     * This is the sole entry point for creating a new WarmerStats object.
     * @param builder The builder instance containing all the values.
     */
    private WarmerStats(Builder builder) {
        this.current = builder.current;
        this.total = builder.total;
        this.totalTimeInMillis = builder.totalTimeInMillis;
    }

    /**
     * Creates a new WarmerStats by reading it from the given input.
     *
     * @param in the input to read from
     * @throws IOException if an I/O error occurs
     */
    public WarmerStats(StreamInput in) throws IOException {
        current = in.readVLong();
        total = in.readVLong();
        totalTimeInMillis = in.readVLong();
    }

    /**
     * This constructor will be deprecated starting in version 3.4.0.
     * Use {@link Builder} instead.
     *
     * @param current the current
     * @param total the total
     * @param totalTimeInMillis the total time in milliseconds
     */
    @Deprecated
    public WarmerStats(long current, long total, long totalTimeInMillis) {
        this.current = current;
        this.total = total;
        this.totalTimeInMillis = totalTimeInMillis;
    }

    /**
     * Adds this instance.
     *
     * @param warmerStats the warmer stats
     */
    public void add(WarmerStats warmerStats) {
        if (warmerStats == null) {
            return;
        }
        this.current += warmerStats.current;
        this.total += warmerStats.total;
        this.totalTimeInMillis += warmerStats.totalTimeInMillis;
    }

    /**
     * The total time warmer have been executed.
     *
     * @return the total time
     */
    public TimeValue totalTime() {
        return new TimeValue(totalTimeInMillis);
    }

    /**
     * Builder for the {@link WarmerStats} class.
     * Provides a fluent API for constructing a WarmerStats object.
     */
    public static class Builder {
        private long current = 0;
        private long total = 0;
        private long totalTimeInMillis = 0;

        /**
         * Creates a new Builder.
         */
        public Builder() {}

        /**
         * Returns the current.
         *
         * @param current the current
         * @return the current
         */
        public Builder current(long current) {
            this.current = current;
            return this;
        }

        /**
         * Returns the total.
         *
         * @param total the total
         * @return the total
         */
        public Builder total(long total) {
            this.total = total;
            return this;
        }

        /**
         * Returns the total time in milliseconds.
         *
         * @param time the time
         * @return the total time in milliseconds
         */
        public Builder totalTimeInMillis(long time) {
            this.totalTimeInMillis = time;
            return this;
        }

        /**
         * Creates a {@link WarmerStats} object from the builder's current state.
         * @return A new WarmerStats instance.
         */
        public WarmerStats build() {
            return new WarmerStats(this);
        }
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(Fields.WARMER);
        builder.field(Fields.CURRENT, current);
        builder.field(Fields.TOTAL, total);
        builder.humanReadableField(Fields.TOTAL_TIME_IN_MILLIS, Fields.TOTAL_TIME, totalTime());
        builder.endObject();
        return builder;
    }

    /**
     * Fields for warmer statistics
     *
     * @opensearch.internal
     */
    static final class Fields {
        static final String WARMER = "warmer";
        static final String CURRENT = "current";
        static final String TOTAL = "total";
        static final String TOTAL_TIME = "total_time";
        static final String TOTAL_TIME_IN_MILLIS = "total_time_in_millis";
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVLong(current);
        out.writeVLong(total);
        out.writeVLong(totalTimeInMillis);
    }

    /**
     * Returns the current.
     *
     * @return the current
     */
    public long current() {
        return current;
    }

    /**
     * Returns the total.
     *
     * @return the total
     */
    public long total() {
        return total;
    }

    /**
     * Returns the total time in millis.
     *
     * @return the total time in millis
     */
    public long totalTimeInMillis() {
        return totalTimeInMillis;
    }
}
