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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.codelibs.fesen.client.EngineInfo.EngineType;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.admin.cluster.health.ClusterHealthResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsResponse;
import org.codelibs.fesen.opensearch.action.search.MultiSearchResponse;
import org.codelibs.fesen.opensearch.action.search.SearchRequestBuilder;
import org.codelibs.fesen.opensearch.action.search.SearchResponse;
import org.codelibs.fesen.opensearch.action.search.SearchType;
import org.codelibs.fesen.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.codelibs.fesen.opensearch.action.update.UpdateRequest;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.index.query.QueryBuilders;
import org.codelibs.fesen.opensearch.index.query.SimpleQueryStringFlag;
import org.codelibs.fesen.opensearch.index.query.functionscore.ScoreFunctionBuilders;
import org.codelibs.fesen.opensearch.index.reindex.ReindexAction;
import org.codelibs.fesen.opensearch.index.reindex.ReindexRequest;
import org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryAction;
import org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryRequest;
import org.codelibs.fesen.opensearch.script.Script;
import org.codelibs.fesen.opensearch.search.collapse.CollapseBuilder;
import org.codelibs.fesen.opensearch.search.slice.SliceBuilder;
import org.codelibs.fesen.opensearch.search.suggest.SuggestBuilder;
import org.codelibs.fesen.opensearch.search.suggest.SuggestBuilders;
import org.codelibs.fesen.opensearch.search.suggest.completion.CompletionSuggestion;
import org.codelibs.fesen.opensearch.search.suggest.phrase.PhraseSuggestion;
import org.codelibs.fesen.opensearch.search.suggest.term.TermSuggestion;

/**
 * Checks, shared by the integration tests of every engine, of the options of the requests.
 */
final class RequestOptionsChecks {

    private static final TimeValue TIMEOUT = TimeValue.timeValueMinutes(1);

    private static final String INDEX = "test_request_options";

    private RequestOptionsChecks() {
    }

    static void check(final HttpClient client) {
        client.admin().indices().prepareCreate(INDEX)
                .setMapping("{\"properties\":{\"t\":{\"type\":\"text\"},\"k\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"},"
                        + "\"c\":{\"type\":\"completion\"}}}")
                .execute().actionGet(TIMEOUT);
        try {
            for (int i = 1; i <= 3; i++) {
                client.prepareIndex().setIndex(INDEX).setId(Integer.toString(i)).setRouting("r")
                        .setSource(Map.of("t", "search engine", "k", "k" + i % 2, "n", i, "c", "engine" + i))
                        .setRefreshPolicy(RefreshPolicy.IMMEDIATE).execute().actionGet(TIMEOUT);
            }
            checkSearch(client);
            checkSuggest(client);
            checkUpdate(client);
            checkAdmin(client);
        } finally {
            client.admin().indices().prepareDelete(INDEX).execute().actionGet(TIMEOUT);
        }
    }

    private static SearchResponse get(final SearchRequestBuilder builder) {
        return builder.execute().actionGet(TIMEOUT);
    }

    private static void checkSearch(final HttpClient client) {
        final SearchResponse response = get(client.prepareSearch(INDEX).setSearchType(SearchType.DFS_QUERY_THEN_FETCH).setRouting("r")
                .setQuery(QueryBuilders.matchAllQuery()).setPostFilter(QueryBuilders.termQuery("n", 2L))
                .addScriptField("doubled", new Script("doc['n'].value * 2")).addDocValueField("k").setFetchSource(false)
                .setTrackScores(true).setProfile(true));
        assertEquals(1, response.getHits().getTotalHits().value());
        assertEquals(4, ((Number) response.getHits().getAt(0).field("doubled").getValue()).intValue());
        assertEquals("k0", response.getHits().getAt(0).field("k").getValue());
        assertFalse(response.getHits().getAt(0).hasSource());
        assertFalse(response.getProfileResults().isEmpty());

        assertEquals(2, get(client.prepareSearch(INDEX).setCollapse(new CollapseBuilder("k"))).getHits().getHits().length);
        int count = 0;
        for (int i = 0; i < 2; i++) {
            count += get(client.prepareSearch(INDEX).setScroll(TimeValue.timeValueMinutes(1)).slice(new SliceBuilder("n", i, 2))).getHits()
                    .getHits().length;
        }
        assertEquals(3, count);

        assertEquals(3,
                get(client.prepareSearch(INDEX).setQuery(QueryBuilders.simpleQueryStringQuery("search + eng*").field("t")
                        .flags(SimpleQueryStringFlag.AND, SimpleQueryStringFlag.PREFIX, SimpleQueryStringFlag.WHITESPACE))).getHits()
                        .getHits().length);
        assertEquals("3", get(client.prepareSearch(INDEX).setQuery(
                QueryBuilders.functionScoreQuery(QueryBuilders.matchAllQuery(), ScoreFunctionBuilders.gaussDecayFunction("n", 3, 1))))
                .getHits().getAt(0).getId());

        final EngineType type = client.getEngineInfo().getType();
        if (type == EngineType.OPENSEARCH2 || type == EngineType.OPENSEARCH3) {
            final SearchRequestBuilder builder = client.prepareSearch(INDEX).setCancelAfterTimeInterval(TimeValue.timeValueSeconds(30));
            builder.request().pipeline("_none").setPhaseTook(true);
            assertEquals(3, get(builder).getHits().getHits().length);

            final SearchRequestBuilder without = client.prepareSearch(INDEX);
            without.request().setPhaseTook(false);
            final MultiSearchResponse.Item[] items =
                    client.prepareMultiSearch().add(builder).add(without).execute().actionGet(TIMEOUT).getResponses();
            assertNotNull(items[0].getResponse().getPhaseTook());
            assertNull(items[1].getResponse().getPhaseTook());
        }
    }

    private static void checkSuggest(final HttpClient client) {
        final SearchResponse response = get(client.prepareSearch(INDEX)
                .suggest(new SuggestBuilder().addSuggestion("term", SuggestBuilders.termSuggestion("t").text("serch"))
                        .addSuggestion("phrase", SuggestBuilders.phraseSuggestion("t").text("serch engine"))
                        .addSuggestion("completion", SuggestBuilders.completionSuggestion("c").prefix("eng"))));
        final TermSuggestion term = assertInstanceOf(TermSuggestion.class, response.getSuggest().getSuggestion("term"));
        assertEquals("search", term.getEntries().get(0).getOptions().get(0).getText().string());
        final PhraseSuggestion phrase = assertInstanceOf(PhraseSuggestion.class, response.getSuggest().getSuggestion("phrase"));
        assertEquals("search engine", phrase.getEntries().get(0).getOptions().get(0).getText().string());
        final CompletionSuggestion completion =
                assertInstanceOf(CompletionSuggestion.class, response.getSuggest().getSuggestion("completion"));
        assertEquals(3, completion.getOptions().size());
        assertEquals("1", completion.getOptions().get(0).getHit().getId());
    }

    private static void checkUpdate(final HttpClient client) {
        client.prepareUpdate().setIndex(INDEX).setId("4").setRouting("r").setDoc(Map.of("n", 5)).setUpsert(Map.of("n", 4)).execute()
                .actionGet(TIMEOUT);
        client.prepareUpdate().setIndex(INDEX).setId("1").setRouting("r").setDoc(Map.of("n", 10)).execute().actionGet(TIMEOUT);
        assertEquals(4,
                client.prepareGet().setIndex(INDEX).setId("4").setRouting("r").execute().actionGet(TIMEOUT).getSourceAsMap().get("n"));
        assertEquals(Map.of("n", 10), client.prepareGet().setIndex(INDEX).setId("1").setRouting("r").setFetchSource("n", null).execute()
                .actionGet(TIMEOUT).getSourceAsMap());

        client.admin().indices().prepareRefresh(INDEX).execute().actionGet(TIMEOUT);
        final UpdateByQueryRequest request = new UpdateByQueryRequest(INDEX);
        request.setBatchSize(1).setScroll(TimeValue.timeValueMinutes(1)).setRefresh(true);
        assertEquals(4, client.execute(UpdateByQueryAction.INSTANCE, request).actionGet(TIMEOUT).getUpdated());

        final ReindexRequest reindex = new ReindexRequest().setSourceIndices(INDEX).setDestIndex(INDEX + "_dest").setRequireAlias(true);
        assertThrows(OpenSearchException.class, () -> client.execute(ReindexAction.INSTANCE, reindex).actionGet(TIMEOUT));
        assertFalse(client.admin().indices().prepareExists(INDEX + "_dest").execute().actionGet(TIMEOUT).isExists());
        final UpdateRequest update = new UpdateRequest(INDEX, "1").routing("r").doc(Map.of("n", 11)).setRequireAlias(true);
        assertThrows(OpenSearchException.class, () -> client.update(update).actionGet(TIMEOUT));
        assertTrue(client.admin().indices().prepareGetIndex().addIndices(INDEX).setLocal(true).execute().actionGet(TIMEOUT)
                .indices().length == 1);
    }

    private static void checkAdmin(final HttpClient client) {
        final ClusterHealthResponse health = client.admin().cluster().prepareHealth(INDEX).setWaitForNodes(">=1").setWaitForYellowStatus()
                .setLevel("indices").execute().actionGet(TIMEOUT);
        assertTrue(health.getIndices().containsKey(INDEX));

        final IndicesStatsResponse stats =
                client.admin().indices().prepareStats(INDEX).clear().setDocs(true).setStore(true).execute().actionGet(TIMEOUT);
        assertTrue(stats.getSuccessfulShards() > 0);

        assertEquals(2, client.admin().indices().prepareAnalyze("A-B").setTokenizer("standard").addTokenFilter("lowercase").execute()
                .actionGet(TIMEOUT).getTokens().size());
    }
}
