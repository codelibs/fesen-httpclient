/*
 * Copyright 2012-2025 CodeLibs Project and the Others.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language
 * governing permissions and limitations under the License.
 */
package org.codelibs.fesen.client.util;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.common.CheckedFunction;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.common.xcontent.json.JsonXContent;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

/**
 * Utility methods for the bodies of the requests and the responses.
 */
public final class XContentUtils {

    private XContentUtils() {
        // utility class
    }

    /**
     * Serializes an object as JSON.
     *
     * @param content the object
     * @return the JSON
     */
    public static String toJson(final ToXContent content) {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            if (content.isFragment()) {
                builder.startObject();
            }
            content.toXContent(builder, ToXContent.EMPTY_PARAMS);
            if (content.isFragment()) {
                builder.endObject();
            }
            return builder.toString();
        } catch (final IOException e) {
            throw new OpenSearchException("Failed to build a request.", e);
        }
    }

    /**
     * Parses the array of objects in a field of the response. The other fields are skipped.
     *
     * @param <T> the type of the items
     * @param parser the parser of the response
     * @param field the name of the field
     * @param itemParser the parser of an item, called at the start of the object
     * @return the items
     * @throws IOException if the response cannot be parsed or does not have the field
     */
    public static <T> List<T> parseArray(final XContentParser parser, final String field,
            final CheckedFunction<XContentParser, T, IOException> itemParser) throws IOException {
        List<T> items = null;
        parser.nextToken();
        while (parser.nextToken() == XContentParser.Token.FIELD_NAME) {
            final String name = parser.currentName();
            if (parser.nextToken() == XContentParser.Token.START_ARRAY && field.equals(name)) {
                items = new ArrayList<>();
                while (parser.nextToken() != XContentParser.Token.END_ARRAY) {
                    items.add(itemParser.apply(parser));
                }
            } else {
                parser.skipChildren();
            }
        }
        if (items == null) {
            throw new IOException("[" + field + "] is not found in the response.");
        }
        return items;
    }
}
