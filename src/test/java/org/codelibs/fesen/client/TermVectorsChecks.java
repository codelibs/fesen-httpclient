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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.util.BytesRef;
import org.codelibs.fesen.client.EngineInfo.EngineType;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsItemResponse;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsRequest;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsResponse;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentFactory;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;

/**
 * Checks, shared by the integration tests of every engine, of the term vectors APIs.
 */
final class TermVectorsChecks {

    private static final TimeValue TIMEOUT = TimeValue.timeValueMinutes(1);

    private static final String INDEX = "test_term_vectors_values";

    private TermVectorsChecks() {
    }

    /**
     * Describes the terms of a field in their order, one string for each term: the term, the document frequency, the
     * total term frequency and, for each token, the position, the offsets and the payload in hexadecimal.
     */
    static List<String> describe(final TermVectorsResponse response, final String field) throws IOException {
        final List<String> result = new ArrayList<>();
        final Terms terms = response.getFields().terms(field);
        final TermsEnum termsEnum = terms.iterator();
        for (BytesRef term = termsEnum.next(); term != null; term = termsEnum.next()) {
            final StringBuilder buf = new StringBuilder(term.utf8ToString());
            buf.append(" df=").append(termsEnum.docFreq()).append(" ttf=").append(termsEnum.totalTermFreq());
            final PostingsEnum postings = termsEnum.postings(null, PostingsEnum.ALL);
            assertEquals(0, postings.nextDoc());
            for (int i = 0; i < postings.freq(); i++) {
                buf.append(" [").append(postings.nextPosition()).append(' ').append(postings.startOffset()).append('-')
                        .append(postings.endOffset());
                final BytesRef payload = postings.getPayload();
                if (payload != null && payload.length > 0) {
                    buf.append(' ').append(payload);
                }
                buf.append(']');
            }
            result.add(buf.toString());
        }
        assertEquals(terms.size(), result.size());
        return result;
    }

    /** Returns the number of the documents, the sum of the document frequencies and the sum of the term frequencies. */
    static List<Long> statistics(final TermVectorsResponse response, final String field) throws IOException {
        final Terms terms = response.getFields().terms(field);
        return List.of((long) terms.getDocCount(), terms.getSumDocFreq(), terms.getSumTotalTermFreq());
    }

    static Set<String> fields(final TermVectorsResponse response) throws IOException {
        final Set<String> names = new HashSet<>();
        response.getFields().forEach(names::add);
        assertEquals(names.size(), response.getFields().size());
        return names;
    }

    static void check(final HttpClient client) throws IOException {
        client.admin().indices().prepareCreate(INDEX)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0)
                        .put("index.analysis.filter.weight.type", "delimited_payload")
                        .put("index.analysis.analyzer.weighted.tokenizer", "whitespace")
                        .putList("index.analysis.analyzer.weighted.filter", "weight"))
                .setMapping("{\"properties\":{\"text\":{\"type\":\"text\",\"term_vector\":\"with_positions_offsets\"},"
                        + "\"title\":{\"type\":\"text\"},\"weighted\":{\"type\":\"text\",\"analyzer\":\"weighted\","
                        + "\"term_vector\":\"with_positions_payloads\"}}}")
                .execute().actionGet(TIMEOUT);
        try {
            client.prepareIndex().setIndex(INDEX).setId("1")
                    .setSource("{\"text\":\"fox jumps over fox 東京 café 😀\",\"title\":\"Hello world\",\"weighted\":\"a|1 b|2 a\"}",
                            XContentType.JSON)
                    .execute().actionGet(TIMEOUT);
            client.prepareIndex().setIndex(INDEX).setId("2").setSource("{\"text\":\"fox\",\"title\":\"world\"}", XContentType.JSON)
                    .setRefreshPolicy(RefreshPolicy.IMMEDIATE).execute().actionGet(TIMEOUT);
            checkSingle(client);
            checkMulti(client);
        } finally {
            client.admin().indices().prepareDelete(INDEX).execute().actionGet(TIMEOUT);
        }
    }

    private static void checkSingle(final HttpClient client) throws IOException {
        final TermVectorsResponse response = client.prepareTermVectors(INDEX, "1").setSelectedFields("text", "title", "weighted")
                .setTermStatistics(true).execute().actionGet(TIMEOUT);
        assertEquals(INDEX, response.getIndex());
        assertEquals("1", response.getId());
        assertTrue(response.isExists());
        assertFalse(response.isArtificial());
        assertEquals(Set.of("text", "title", "weighted"), fields(response));
        assertEquals(
                List.of("café df=1 ttf=1 [6 22-26]", "fox df=2 ttf=3 [0 0-3] [3 15-18]", "jumps df=1 ttf=1 [1 4-9]",
                        "over df=1 ttf=1 [2 10-14]", "京 df=1 ttf=1 [5 20-21]", "東 df=1 ttf=1 [4 19-20]", "😀 df=1 ttf=1 [7 27-29]"),
                describe(response, "text"));
        assertEquals(List.of(2L, 8L, 9L), statistics(response, "text"));
        assertEquals(List.of("hello df=1 ttf=1 [0 0-5]", "world df=2 ttf=2 [1 6-11]"), describe(response, "title"));
        assertEquals(List.of(2L, 3L, 3L), statistics(response, "title"));
        assertEquals(List.of("a df=1 ttf=2 [0 -1--1 [3f 80 0 0]] [2 -1--1]", "b df=1 ttf=1 [1 -1--1 [40 0 0 0]]"),
                describe(response, "weighted"));

        final TermVectorsResponse bare = client.prepareTermVectors(INDEX, "1").setSelectedFields("text", "weighted").setPositions(false)
                .setOffsets(false).setPayloads(false).setFieldStatistics(false).execute().actionGet(TIMEOUT);
        assertEquals(List.of("a df=-1 ttf=-1 [-1 -1--1] [-1 -1--1]", "b df=-1 ttf=-1 [-1 -1--1]"), describe(bare, "weighted"));
        assertEquals(List.of(-1L, -1L, -1L), statistics(bare, "text"));

        final TermVectorsResponse missing = client.prepareTermVectors(INDEX, "none").execute().actionGet(TIMEOUT);
        assertEquals("none", missing.getId());
        assertFalse(missing.isExists());
        assertFalse(missing.isArtificial());
        assertEquals(Set.of(), fields(missing));

        final TermVectorsResponse artificial = client.prepareTermVectors().setIndex(INDEX)
                .setDoc(XContentFactory.jsonBuilder().startObject().field("text", "fox unknown").endObject()).setTermStatistics(true)
                .execute().actionGet(TIMEOUT);
        assertTrue(artificial.isExists());
        assertTrue(artificial.isArtificial());
        // the other engines leave the statistics out if the term is not in the index
        final int unknown = client.getEngineInfo().getType() == EngineType.OPENSEARCH3 ? 0 : -1;
        assertEquals(List.of("fox df=2 ttf=3 [0 0-3]", "unknown df=" + unknown + " ttf=" + unknown + " [1 4-11]"),
                describe(artificial, "text"));

        assertThrows(OpenSearchException.class, () -> client.prepareTermVectors("unknown_index", "1").execute().actionGet(TIMEOUT));
    }

    private static void checkMulti(final HttpClient client) throws IOException {
        final MultiTermVectorsItemResponse[] items =
                client.prepareMultiTermVectors().add(new TermVectorsRequest(INDEX, "1").selectedFields("title").termStatistics(true))
                        .add(new TermVectorsRequest("unknown_index", "1")).add(new TermVectorsRequest(INDEX, "none")).execute()
                        .actionGet(TIMEOUT).getResponses();
        assertEquals(3, items.length);
        assertFalse(items[0].isFailed());
        assertEquals(List.of("hello df=1 ttf=1 [0 0-5]", "world df=2 ttf=2 [1 6-11]"), describe(items[0].getResponse(), "title"));
        assertEquals(List.of(2L, 3L, 3L), statistics(items[0].getResponse(), "title"));
        assertTrue(items[1].isFailed());
        assertEquals("unknown_index", items[1].getIndex());
        assertEquals("1", items[1].getId());
        assertTrue(items[1].getFailure().getCause().getMessage().contains("no such index [unknown_index]"),
                items[1].getFailure().getCause().getMessage());
        assertFalse(items[2].isFailed());
        assertEquals("none", items[2].getId());
        assertFalse(items[2].getResponse().isExists());
    }
}
