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
package org.codelibs.fesen.opensearch.common.xcontent.yaml;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.codelibs.fesen.opensearch.core.xcontent.DeprecationHandler;
import org.codelibs.fesen.opensearch.core.xcontent.NamedXContentRegistry;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.junit.jupiter.api.Test;

class YamlXContentTest {

    @Test
    void test_createParser_inputStream_readsExtendedBooleans() throws IOException {
        final byte[] yaml = "a: yes\nb: off\nc: テスト\n".getBytes(StandardCharsets.UTF_8);
        try (InputStream in = new ByteArrayInputStream(yaml);
                XContentParser parser = YamlXContent.yamlXContent.createParser(NamedXContentRegistry.EMPTY,
                        DeprecationHandler.THROW_UNSUPPORTED_OPERATION, in)) {
            final Map<String, Object> map = parser.map();
            assertEquals(Boolean.TRUE, map.get("a"));
            assertEquals(Boolean.FALSE, map.get("b"));
            assertEquals("テスト", map.get("c"));
        }
    }
}
