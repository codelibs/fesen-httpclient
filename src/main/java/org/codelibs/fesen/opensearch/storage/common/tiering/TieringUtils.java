/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.storage.common.tiering;

import java.util.Locale;

/**
 * Utility class for tiering operations.
 */
public class TieringUtils {

    private TieringUtils() {}

    /**
     * Represents the target tiers available for tiering requests via REST API.
     * This enum is specifically used during request handling to validate and process
     * the tier parameter in REST endpoints.
     */
    public enum Tier {
        /** Hot tier for frequently accessed data. */
        HOT,
        /** Warm tier for infrequently accessed data. */
        WARM;

        /**
         * Converts a string to a Tier enum value.
         * @param name the string name
         * @return the corresponding Tier enum value
         * @throws IllegalArgumentException if the name is invalid
         */
        public static Tier fromString(final String name) {
            if (name == null) {
                throw new IllegalArgumentException("Tiering type cannot be null");
            }
            String upperCase = name.trim().toUpperCase(Locale.ROOT);
            switch (upperCase) {
                case "HOT":
                    return HOT;
                case "WARM":
                    return WARM;
                default:
                    throw new IllegalArgumentException(
                        "Tiering type [" + name + "] is not supported. Supported types are " + HOT + " and " + WARM
                    );
            }
        }

        /**
         * Returns the lowercase string value of this tier.
         *
         * @return the value
         */
        public String value() {
            return name().toLowerCase(Locale.ROOT);
        }
    }
}
