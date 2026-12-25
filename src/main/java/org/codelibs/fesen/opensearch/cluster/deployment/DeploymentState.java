/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.cluster.deployment;

import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.common.io.stream.Writeable;

import java.io.IOException;
import java.util.Locale;

/**
 * Represents the state of a deployment operation.
 *
 * @opensearch.internal
 */
public enum DeploymentState implements Writeable {
    /**
     * The FINISH constant.
     */
    DRAIN,
    /**
     * The FINISH constant.
     */
    FINISH;

    /**
     * Returns the value with the given name.
     *
     * @param state the state
     * @return the value
     */
    public static DeploymentState fromString(String state) {
        return valueOf(state.toUpperCase(Locale.ROOT));
    }

    /**
     * Reads an instance from the stream.
     *
     * @param in the in
     * @return the value
     * @throws IOException if an I/O error occurs
     */
    public static DeploymentState readFrom(StreamInput in) throws IOException {
        return fromString(in.readString());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(name());
    }
}
