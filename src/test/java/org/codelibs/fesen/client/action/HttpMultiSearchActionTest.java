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
package org.codelibs.fesen.client.action;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.codelibs.fesen.client.EngineInfo.EngineType;
import org.codelibs.fesen.opensearch.action.search.MultiSearchAction;
import org.codelibs.fesen.opensearch.action.search.MultiSearchRequest;
import org.codelibs.fesen.opensearch.action.search.SearchRequest;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;

class HttpMultiSearchActionTest {

    private final HttpMultiSearchAction clientAction = new HttpMultiSearchAction(ActionTestUtils.testClient(), MultiSearchAction.INSTANCE);

    @Test
    void test_getCurlRequest_typedKeys() {
        final MultiSearchRequest request = new MultiSearchRequest();
        final Map<String, String> params = ActionTestUtils.params(clientAction.getCurlRequest(request));
        assertEquals("true", params.get("typed_keys"));
    }

    @Test
    void test_writeMultiLineFormat_phaseTook() throws Exception {
        assertTrue(header(EngineType.OPENSEARCH2, true).contains("\"phase_took\":true"));
        assertTrue(header(EngineType.OPENSEARCH2, false).contains("\"phase_took\":false"));
        assertTrue(header(EngineType.OPENSEARCH3, true).contains("\"phase_took\":true"));
        assertFalse(header(EngineType.OPENSEARCH2, null).contains("phase_took"));
        assertFalse(header(EngineType.ELASTICSEARCH9, true).contains("phase_took")); // it rejects unknown keys
    }

    private static String header(final EngineType type, final Boolean phaseTook) throws Exception {
        final SearchRequest request = new SearchRequest("index");
        if (phaseTook != null) {
            request.setPhaseTook(phaseTook);
        }
        final byte[] body = new HttpMultiSearchAction(ActionTestUtils.testClient(type), MultiSearchAction.INSTANCE)
                .writeMultiLineFormat(new MultiSearchRequest().add(request), XContentType.JSON.xContent());
        return new String(body, StandardCharsets.UTF_8).lines().findFirst().orElseThrow();
    }
}
