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

package org.codelibs.fesen.opensearch.index.query;

import org.codelibs.fesen.opensearch.core.common.Strings;
import java.util.Locale;

/**
 * Flags for the XSimpleQueryString parser
 *
 * @opensearch.internal
 */
public enum SimpleQueryStringFlag {
    /** Enables all of the operators. */
    ALL(-1),
    /** Disables all of the operators. */
    NONE(0),
    /** Enables the and operator. */
    AND(1 << 0),
    /** Enables the not operator. */
    NOT(1 << 1),
    /** Enables the or operator. */
    OR(1 << 2),
    /** Enables the prefix operator. */
    PREFIX(1 << 3),
    /** Enables the phrase operator. */
    PHRASE(1 << 4),
    /** Enables the precedence operator. */
    PRECEDENCE(1 << 5),
    /** Enables the escape operator. */
    ESCAPE(1 << 6),
    /** Enables the whitespace operator. */
    WHITESPACE(1 << 7),
    /** Enables the fuzzy operator. */
    FUZZY(1 << 8),
    // NEAR and SLOP are synonymous, since "slop" is a more familiar term than "near"
    /** Enables the near operator. */
    NEAR(1 << 9),
    /** Enables the slop operator. */
    SLOP(1 << 9);

    final int value;

    SimpleQueryStringFlag(int value) {
        this.value = value;
    }

    /**
     * Returns the value.
     *
     * @return the value
     */
    public int value() {
        return value;
    }

    static int resolveFlags(String flags) {
        if (Strings.hasLength(flags) == false) {
            return ALL.value();
        }
        int magic = NONE.value();
        for (String s : Strings.delimitedListToStringArray(flags, "|")) {
            if (s.isEmpty()) {
                continue;
            }
            try {
                SimpleQueryStringFlag flag = SimpleQueryStringFlag.valueOf(s.toUpperCase(Locale.ROOT));
                switch (flag) {
                    case NONE:
                        return 0;
                    case ALL:
                        return -1;
                    default:
                        magic |= flag.value();
                }
            } catch (IllegalArgumentException iae) {
                throw new IllegalArgumentException("Unknown " + SimpleQueryStringBuilder.NAME + " flag [" + s + "]");
            }
        }
        return magic;
    }
}
