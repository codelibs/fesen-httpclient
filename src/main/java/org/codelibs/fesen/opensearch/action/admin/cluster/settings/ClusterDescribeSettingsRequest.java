/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.settings;

import org.codelibs.fesen.opensearch.action.ActionRequest;
import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.common.regex.Regex;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;

import java.io.IOException;
import java.util.regex.Pattern;

import static org.codelibs.fesen.opensearch.action.ValidateActions.addValidationError;

/** Requests definitions for cluster setting names, given exactly or as a single trailing-wildcard prefix such as
 * {@code cluster.routing.allocation.*}. The whole result is returned in one response, in ascending key order.
 * @opensearch.internal
 */
public class ClusterDescribeSettingsRequest extends ActionRequest {
    /** A valid setting key; the same pattern as the upstream {@code AbstractScopedSettings#isValidKey}, which is not forked. */
    private static final Pattern KEY_PATTERN = Pattern.compile("^(?:[-\\w]+[.])*[-\\w]+$");

    /**
     * The only admitted wildcard shape: one or more literal dotted segments followed by a trailing {@code .*}. The
     * character class is the one a setting key accepts, so a prefix is built from the same
     * characters a real key may contain. {@code *}, {@code *.x}, {@code a.*.b}, {@code a.?.*} and {@code a.**} all fail.
     */
    private static final Pattern PREFIX_WILDCARD = Pattern.compile("^(?:[-\\w]+[.])+\\*$");

    private final String[] names;

    /**
     * Creates a request for the given settings.
     *
     * @param names exact setting names or trailing-wildcard prefixes
     */
    public ClusterDescribeSettingsRequest(String... names) {
        this.names = names.clone();
    }

    /**
     * Reads a request from a stream.
     *
     * @param in the stream to read from
     * @throws IOException if the stream cannot be read
     */
    public ClusterDescribeSettingsRequest(StreamInput in) throws IOException {
        super(in);
        names = in.readStringArray();
    }

    /**
     * Returns the requested setting names.
     *
     * @return a copy of the requested names and prefixes
     */
    public String[] names() {
        return names.clone();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeStringArray(names);
    }

    @Override
    public ActionRequestValidationException validate() {
        ActionRequestValidationException exception = null;
        if (names.length == 0) {
            exception = addValidationError("settings must contain at least one setting name or prefix", exception);
        }
        for (String name : names) {
            if (name == null || name.isBlank()) {
                exception = addValidationError("settings must not contain blank names", exception);
                break;
            }
            boolean wildcard = Regex.isSimpleMatchPattern(name);
            if (wildcard && PREFIX_WILDCARD.matcher(name).matches() == false) {
                exception = addValidationError(
                    "settings may use a single trailing wildcard such as cluster.routing.allocation.*; got [" + name + "]",
                    exception
                );
                break;
            }
            if (wildcard == false && KEY_PATTERN.matcher(name).matches() == false) {
                exception = addValidationError("settings must contain exact setting names; got [" + name + "]", exception);
                break;
            }
        }
        return exception;
    }
}
