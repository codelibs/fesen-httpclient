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
package org.codelibs.fesen.client;

import static org.codelibs.fesen.client.TermVectorsChecks.describe;
import static org.codelibs.fesen.client.TermVectorsChecks.fields;
import static org.codelibs.fesen.client.TermVectorsChecks.statistics;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.BoostAttribute;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsItemResponse;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsResponse;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsRequest;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsResponse;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentFactory;
import org.codelibs.fesen.opensearch.common.xcontent.XContentHelper;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesArray;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesReference;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The bodies are the answers of OpenSearch 3.10.1, some of them with fewer terms. */
class HttpTermVectorsTest {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(10);

    private static final String FULL = """
            {"_index":"tv","_id":"1","_version":1,"found":true,"took":12,"term_vectors":{"pay":{"field_statistics":\
            {"sum_doc_freq":2,"doc_count":1,"sum_ttf":3},"terms":{"a":{"doc_freq":1,"ttf":2,"term_freq":2,"tokens":\
            [{"position":0,"payload":"P4AAAA=="},{"position":2}]},"b":{"doc_freq":1,"ttf":1,"term_freq":1,"tokens":\
            [{"position":1,"payload":"QAAAAA=="}]}}},"text":{"field_statistics":{"sum_doc_freq":8,"doc_count":2,"sum_ttf":9},\
            "terms":{"café":{"doc_freq":1,"ttf":1,"term_freq":1,"tokens":[{"position":6,"start_offset":22,"end_offset":26}]},\
            "fox":{"doc_freq":2,"ttf":3,"term_freq":2,"tokens":[{"position":0,"start_offset":0,"end_offset":3},\
            {"position":3,"start_offset":15,"end_offset":18}]},"東":{"doc_freq":1,"ttf":1,"term_freq":1,"tokens":\
            [{"position":4,"start_offset":19,"end_offset":20}]},"😀":{"doc_freq":1,"ttf":1,"term_freq":1,"tokens":\
            [{"position":7,"start_offset":27,"end_offset":29}]}}}}}""";

    private static final String NOT_FOUND = "{\"_index\":\"tv\",\"_id\":\"none\",\"_version\":0,\"found\":false,\"took\":0}";

    private static StubServer server;

    private static HttpClient client;

    @BeforeAll
    static void setUp() throws Exception {
        server = new StubServer();
        client = server.newClient();
    }

    @AfterAll
    static void tearDown() {
        client.close();
        server.close();
    }

    private static TermVectorsResponse get(final String body) {
        server.respond(200, body);
        return client.prepareTermVectors("tv", "1").execute().actionGet(TIMEOUT);
    }

    private static Map<String, Object> toMap(final ToXContent response) throws Exception {
        return toMap(BytesReference.bytes(response.toXContent(XContentFactory.jsonBuilder(), ToXContent.EMPTY_PARAMS)).utf8ToString());
    }

    private static Map<String, Object> toMap(final String body) {
        return XContentHelper.convertToMap(new BytesArray(body), false, XContentType.JSON).v2();
    }

    @Test
    void test_allValues() throws Exception {
        final TermVectorsResponse response = get(FULL);
        assertEquals("tv", response.getIndex());
        assertEquals("1", response.getId());
        assertTrue(response.isExists());
        assertFalse(response.isArtificial());
        assertEquals(12, response.getTook().millis());
        assertEquals(Set.of("pay", "text"), fields(response));
        assertEquals(List.of("café df=1 ttf=1 [6 22-26]", "fox df=2 ttf=3 [0 0-3] [3 15-18]", "東 df=1 ttf=1 [4 19-20]",
                "😀 df=1 ttf=1 [7 27-29]"), describe(response, "text"));
        assertEquals(List.of(2L, 8L, 9L), statistics(response, "text"));
        assertEquals(List.of("a df=1 ttf=2 [0 -1--1 [3f 80 0 0]] [2 -1--1]", "b df=1 ttf=1 [1 -1--1 [40 0 0 0]]"),
                describe(response, "pay"));
        assertEquals(List.of(1L, 2L, 3L), statistics(response, "pay"));
        assertTrue(response.getFields().terms("pay").hasPayloads());
        assertFalse(response.getFields().terms("pay").hasOffsets());
        assertFalse(response.getFields().terms("text").hasPayloads());
        assertEquals(toMap(FULL), toMap(response)); // the version has no getter
    }

    @Test
    void test_optionalValues() throws Exception {
        final String bare = "{\"_index\":\"tv\",\"_id\":\"1\",\"_version\":1,\"found\":true,\"took\":0,\"term_vectors\":{\"pay\":"
                + "{\"terms\":{\"a\":{\"term_freq\":2},\"b\":{\"term_freq\":1}}}}}";
        TermVectorsResponse response = get(bare);
        assertEquals(List.of("a df=-1 ttf=-1 [-1 -1--1] [-1 -1--1]", "b df=-1 ttf=-1 [-1 -1--1]"), describe(response, "pay"));
        assertEquals(List.of(-1L, -1L, -1L), statistics(response, "pay"));
        assertFalse(response.getFields().terms("pay").hasPositions());
        assertEquals(toMap(bare), toMap(response));

        // without the positions, a token has only the payload, or nothing
        response = get("{\"_index\":\"tv\",\"_id\":\"1\",\"_version\":1,\"found\":true,\"took\":0,\"term_vectors\":{\"pay\":"
                + "{\"field_statistics\":{\"sum_doc_freq\":2,\"doc_count\":1,\"sum_ttf\":3},\"terms\":{\"a\":{\"term_freq\":2,"
                + "\"tokens\":[{\"payload\":\"P4AAAA==\"},{}]},\"b\":{\"term_freq\":1,\"tokens\":[{\"payload\":\"QAAAAA==\"}]}}}}}");
        assertEquals(List.of("a df=-1 ttf=-1 [-1 -1--1 [3f 80 0 0]] [-1 -1--1]", "b df=-1 ttf=-1 [-1 -1--1 [40 0 0 0]]"),
                describe(response, "pay"));

        response = get("{\"_index\":\"tv\",\"_id\":\"1\",\"_version\":1,\"found\":true,\"took\":0,\"term_vectors\":{}}");
        assertTrue(response.isExists());
        assertEquals(Set.of(), fields(response));

        // Elasticsearch 7 adds the type; no engine sends the other two
        response = get("{\"_index\":\"tv\",\"_type\":\"_doc\",\"_id\":\"1\",\"new_object\":{\"a\":[1]},\"new_array\":[{}],\"_version\":1,"
                + "\"found\":true,\"took\":3}");
        assertEquals(3, response.getTook().millis());
        assertEquals(Set.of(), fields(response));
    }

    @Test
    void test_missingDocument() throws Exception {
        final TermVectorsResponse response = get(NOT_FOUND);
        assertEquals("none", response.getId());
        assertFalse(response.isExists());
        assertFalse(response.isArtificial());
        assertEquals(Set.of(), fields(response));
    }

    @Test
    void test_artificialDocument() throws Exception {
        final TermVectorsResponse response = get("{\"_index\":\"tv\",\"_version\":0,\"found\":true,\"took\":1,\"term_vectors\":{\"text\":"
                + "{\"field_statistics\":{\"sum_doc_freq\":8,\"doc_count\":2,\"sum_ttf\":9},\"terms\":{\"fox\":{\"doc_freq\":2,"
                + "\"ttf\":3,\"term_freq\":1,\"tokens\":[{\"position\":0,\"start_offset\":0,\"end_offset\":3}]},\"unknownword\":"
                + "{\"doc_freq\":0,\"ttf\":0,\"term_freq\":1,\"tokens\":[{\"position\":1,\"start_offset\":4,\"end_offset\":15}]}}}}}");
        assertTrue(response.isExists());
        assertTrue(response.isArtificial());
        assertEquals("", response.getId());
        assertEquals(List.of("fox df=2 ttf=3 [0 0-3]", "unknownword df=0 ttf=0 [1 4-15]"), describe(response, "text"));

        client.prepareTermVectors().setIndex("tv").setDoc(XContentFactory.jsonBuilder().startObject().field("text", "fox").endObject())
                .execute().actionGet(TIMEOUT);
        final StubServer.Request request = server.requests.get(1);
        assertEquals("/tv/_termvectors", request.uri());
        assertEquals("{\"doc\":{\"text\":\"fox\"}}", request.body());
    }

    @Test
    void test_scores() throws Exception {
        final TermVectorsResponse response = get("{\"_index\":\"tv\",\"_id\":\"1\",\"_version\":1,\"found\":true,\"took\":2,"
                + "\"term_vectors\":{\"text\":{\"field_statistics\":{\"sum_doc_freq\":8,\"doc_count\":2,\"sum_ttf\":9},\"terms\":"
                + "{\"café\":{\"doc_freq\":1,\"ttf\":1,\"term_freq\":1,\"tokens\":[{\"position\":6,\"start_offset\":22,"
                + "\"end_offset\":26}],\"score\":1.4054651},\"fox\":{\"doc_freq\":2,\"ttf\":3,\"term_freq\":2,\"tokens\":"
                + "[{\"position\":0,\"start_offset\":0,\"end_offset\":3},{\"position\":3,\"start_offset\":15,\"end_offset\":18}],"
                + "\"score\":2.0}}}}}");
        final TermsEnum terms = response.getFields().terms("text").iterator();
        final BoostAttribute boost = terms.attributes().getAttribute(BoostAttribute.class);
        assertEquals("café", terms.next().utf8ToString());
        assertEquals(1.4054651f, boost.getBoost());
        assertEquals("fox", terms.next().utf8ToString());
        assertEquals(2.0f, boost.getBoost());
        assertEquals(2, terms.docFreq());
    }

    @Test
    void test_multi() throws Exception {
        server.respond(200, "{\"docs\":[" + FULL + ",{\"_index\":\"none\",\"_id\":\"1\",\"error\":{\"root_cause\":[{\"type\":"
                + "\"index_not_found_exception\",\"reason\":\"no such index [none]\",\"index\":\"none\",\"index_uuid\":\"_na_\"}],"
                + "\"type\":\"index_not_found_exception\",\"reason\":\"no such index [none]\",\"index\":\"none\",\"index_uuid\":\"_na_\"}},"
                + NOT_FOUND + "]}");
        final MultiTermVectorsItemResponse[] items =
                client.prepareMultiTermVectors().add(new TermVectorsRequest("tv", "1")).add(new TermVectorsRequest("none", "1"))
                        .add(new TermVectorsRequest("tv", "none")).execute().actionGet(TIMEOUT).getResponses();
        assertEquals(3, items.length);
        assertFalse(items[0].isFailed());
        assertEquals(toMap(FULL), toMap(items[0].getResponse()));

        assertTrue(items[1].isFailed());
        final MultiTermVectorsResponse.Failure failure = items[1].getFailure();
        assertEquals("none", failure.getIndex());
        assertEquals("1", failure.getId());
        assertEquals("exception: OpenSearch exception [type=index_not_found_exception, reason=no such index [none]]",
                failure.getCause().getMessage());

        assertFalse(items[2].isFailed());
        assertEquals("none", items[2].getId());
        assertFalse(items[2].getResponse().isExists());
    }
}
