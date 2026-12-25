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

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.codelibs.fesen.opensearch.action.search.SearchScrollAction;
import org.codelibs.fesen.opensearch.action.search.SearchScrollRequest;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.junit.jupiter.api.Test;

class HttpSearchScrollActionTest {

    @Test
    void test_getCurlRequest_keepsScrollIdOutOfTheUrl() {
        final HttpSearchScrollAction action = new HttpSearchScrollAction(ActionTestUtils.testClient(), SearchScrollAction.INSTANCE);
        final SearchScrollRequest request = new SearchScrollRequest("s1").scroll(TimeValue.timeValueMinutes(1));
        assertTrue(ActionTestUtils.params(action.getCurlRequest(request)).isEmpty());
    }
}
