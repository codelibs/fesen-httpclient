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

import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.lucene.search.join.ScoreMode;
import org.codelibs.fesen.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.codelibs.fesen.opensearch.common.geo.GeoPoint;
import org.codelibs.fesen.opensearch.common.unit.DistanceUnit;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.index.query.MatchBoolPrefixQueryBuilder;
import org.codelibs.fesen.opensearch.index.query.ConstantScoreQueryBuilder;
import org.codelibs.fesen.opensearch.index.query.BoostingQueryBuilder;
import org.codelibs.fesen.opensearch.index.query.ScriptQueryBuilder;
import org.codelibs.fesen.opensearch.index.query.SpanNearQueryBuilder;
import org.codelibs.fesen.opensearch.index.query.GeoBoundingBoxQueryBuilder;
import org.codelibs.fesen.opensearch.index.query.MultiMatchQueryBuilder;
import org.codelibs.fesen.opensearch.index.query.QueryBuilder;
import org.codelibs.fesen.opensearch.index.query.QueryBuilders;
import org.codelibs.fesen.opensearch.index.query.functionscore.ScoreFunctionBuilders;
import org.codelibs.fesen.opensearch.script.Script;

/**
 * Checks, shared by the integration tests of every engine, that the server accepts the queries.
 */
final class QueryChecks {

    private static final TimeValue TIMEOUT = TimeValue.timeValueMinutes(1);

    private static final String INDEX = "test_query_types";

    private QueryChecks() {
    }

    /**
     * Checks that each query is accepted and gives the expected number of hits.
     *
     * @param client the client
     */
    static void check(final HttpClient client) {
        client.admin().indices().prepareCreate(INDEX)
                .setMapping("{\"properties\":{\"text\":{\"type\":\"text\"},\"key\":{\"type\":\"keyword\"},\"num\":{\"type\":\"integer\"},"
                        + "\"date\":{\"type\":\"date\"},\"geo\":{\"type\":\"geo_point\"},"
                        + "\"nested\":{\"type\":\"nested\",\"properties\":{\"key\":{\"type\":\"keyword\"}}}}}")
                .execute().actionGet(TIMEOUT);
        try {
            client.prepareIndex(INDEX).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                    .setSource("{\"text\":\"quick brown fox\",\"key\":\"abc\",\"num\":5,\"date\":\"2026-01-15\","
                            + "\"geo\":{\"lat\":1,\"lon\":1},\"nested\":[{\"key\":\"n\"}]}", XContentType.JSON)
                    .execute().actionGet(TIMEOUT);

            final Map<QueryBuilder, Long> queries = new LinkedHashMap<>();
            queries.put(QueryBuilders.rangeQuery("num"), 1L);
            queries.put(QueryBuilders.rangeQuery("num").gte(5), 1L);
            queries.put(QueryBuilders.rangeQuery("num").gt(5), 0L);
            queries.put(QueryBuilders.rangeQuery("num").lte(5), 1L);
            queries.put(QueryBuilders.rangeQuery("num").lt(5), 0L);
            queries.put(QueryBuilders.rangeQuery("num").from(4, false).to(6, false), 1L);
            queries.put(QueryBuilders.rangeQuery("date").gte("2026/01/15").lt("2026/01/16").format("yyyy/MM/dd").timeZone("+00:00"), 1L);
            queries.put(QueryBuilders.matchAllQuery(), 1L);
            queries.put(QueryBuilders.matchQuery("text", "quick"), 1L);
            queries.put(QueryBuilders.matchPhraseQuery("text", "quick brown"), 1L);
            queries.put(QueryBuilders.matchPhrasePrefixQuery("text", "quick bro"), 1L);
            queries.put(new MatchBoolPrefixQueryBuilder("text", "quick bro"), 1L);
            queries.put(new MultiMatchQueryBuilder("quick", "text", "key"), 1L);
            queries.put(new MultiMatchQueryBuilder("quick", "text").type(MultiMatchQueryBuilder.Type.PHRASE_PREFIX), 1L);
            queries.put(QueryBuilders.termQuery("key", "abc"), 1L);
            queries.put(QueryBuilders.termsQuery("key", "abc", "x"), 1L);
            queries.put(QueryBuilders.idsQuery().addIds("1"), 1L);
            queries.put(QueryBuilders.existsQuery("key"), 1L);
            queries.put(QueryBuilders.prefixQuery("key", "ab"), 1L);
            queries.put(QueryBuilders.wildcardQuery("key", "a*c"), 1L);
            queries.put(QueryBuilders.regexpQuery("key", "a.c"), 1L);
            queries.put(QueryBuilders.fuzzyQuery("key", "abd"), 1L);
            queries.put(QueryBuilders.queryStringQuery("text:quick AND num:[5 TO 5]"), 1L);
            queries.put(QueryBuilders.boolQuery().must(QueryBuilders.termQuery("key", "abc")).filter(QueryBuilders.termQuery("num", 5))
                    .should(QueryBuilders.matchQuery("text", "fox")).mustNot(QueryBuilders.termQuery("num", 6)).minimumShouldMatch(1), 1L);
            queries.put(QueryBuilders.disMaxQuery().add(QueryBuilders.termQuery("key", "abc")).tieBreaker(0.5f), 1L);
            queries.put(new ConstantScoreQueryBuilder(QueryBuilders.termQuery("key", "abc")), 1L);
            queries.put(
                    new BoostingQueryBuilder(QueryBuilders.termQuery("key", "abc"), QueryBuilders.termQuery("num", 5)).negativeBoost(0.5f),
                    1L);
            queries.put(QueryBuilders.nestedQuery("nested", QueryBuilders.termQuery("nested.key", "n"), ScoreMode.Avg), 1L);
            queries.put(
                    QueryBuilders.functionScoreQuery(QueryBuilders.matchAllQuery(), ScoreFunctionBuilders.fieldValueFactorFunction("num")),
                    1L);
            queries.put(QueryBuilders.functionScoreQuery(ScoreFunctionBuilders.randomFunction()), 1L);
            queries.put(new ScriptQueryBuilder(new Script("doc['num'].value == 5")), 1L);
            queries.put(QueryBuilders.scriptScoreQuery(QueryBuilders.matchAllQuery(), new Script("doc['num'].value")), 1L);
            queries.put(
                    QueryBuilders.moreLikeThisQuery(new String[] { "text" }, new String[] { "quick" }, null).minTermFreq(1).minDocFreq(1),
                    1L);
            queries.put(new SpanNearQueryBuilder(QueryBuilders.spanTermQuery("text", "quick"), 1)
                    .addClause(QueryBuilders.spanTermQuery("text", "fox")), 1L);
            queries.put(QueryBuilders.geoDistanceQuery("geo").point(1, 1).distance(10, DistanceUnit.KILOMETERS), 1L);
            queries.put(new GeoBoundingBoxQueryBuilder("geo").setCorners(new GeoPoint(2, 0), new GeoPoint(0, 2)), 1L);

            final Map<QueryBuilder, Object> actual = new LinkedHashMap<>();
            queries.keySet().forEach(query -> {
                try {
                    actual.put(query,
                            client.prepareSearch(INDEX).setQuery(query).execute().actionGet(TIMEOUT).getHits().getTotalHits().value());
                } catch (final Exception e) {
                    actual.put(query, e.toString());
                }
            });
            assertEquals(queries.toString(), actual.toString());
        } finally {
            client.admin().indices().prepareDelete(INDEX).execute().actionGet(TIMEOUT);
        }
    }
}
