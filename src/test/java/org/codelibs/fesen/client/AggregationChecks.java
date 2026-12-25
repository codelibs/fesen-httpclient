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

import java.util.List;

import org.codelibs.fesen.opensearch.action.bulk.BulkRequest;
import org.codelibs.fesen.opensearch.action.bulk.BulkResponse;
import org.codelibs.fesen.opensearch.action.index.IndexRequest;
import org.codelibs.fesen.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.search.aggregations.Aggregation;
import org.codelibs.fesen.opensearch.search.aggregations.AggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.AutoDateHistogramAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.ParsedAutoDateHistogram;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.ParsedVariableWidthHistogram;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.VariableWidthHistogramAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.MultiTermsAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedLongRareTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedMultiTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedStringRareTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedUnsignedLongTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.RareTermsAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.MedianAbsoluteDeviationAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedMedianAbsoluteDeviation;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedWeightedAvg;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.WeightedAvgAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.support.MultiTermsValuesSourceConfig;
import org.codelibs.fesen.opensearch.search.aggregations.support.MultiValuesSourceFieldConfig;

/**
 * Checks, shared by the integration tests, that the results of the less common aggregations are parsed.
 */
final class AggregationChecks {

    private static final TimeValue TIMEOUT = TimeValue.timeValueMinutes(1);

    private static final String INDEX = "test_aggregation_types";

    private AggregationChecks() {
    }

    /**
     * Runs the aggregations.
     *
     * @param client the client
     * @param multiTerms true if the engine has the multi terms aggregation
     * @param unsignedLongTerms true if the engine has a type of its own for the terms of an unsigned long field
     */
    static void check(final HttpClient client, final boolean multiTerms, final boolean unsignedLongTerms) {
        client.admin().indices().prepareCreate(INDEX)
                .setMapping("{\"properties\":{\"k\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"},\"d\":{\"type\":\"date\"}"
                        + (unsignedLongTerms ? ",\"u\":{\"type\":\"unsigned_long\"}" : "") + "}}")
                .execute().actionGet(TIMEOUT);
        try {
            final BulkRequest request = new BulkRequest().setRefreshPolicy(RefreshPolicy.IMMEDIATE);
            for (int i = 1; i <= 3; i++) {
                request.add(new IndexRequest(INDEX).id(Integer.toString(i)).source("{\"k\":\"k" + i + "\",\"n\":" + i + ",\"d\":\"2026-01-0"
                        + i + "\"" + (unsignedLongTerms ? ",\"u\":18446744073709551615" : "") + "}", XContentType.JSON));
            }
            final BulkResponse response = client.bulk(request).actionGet(TIMEOUT);
            assertFalse(response.hasFailures(), response.buildFailureMessage());

            final ParsedAutoDateHistogram autoDate =
                    run(client, new AutoDateHistogramAggregationBuilder("a").field("d"), ParsedAutoDateHistogram.class);
            assertEquals("2026-01-01T00:00:00.000Z", autoDate.getBuckets().get(0).getKeyAsString());
            assertEquals(3, run(client, new VariableWidthHistogramAggregationBuilder("a").field("n"), ParsedVariableWidthHistogram.class)
                    .getBuckets().size());
            assertEquals(1, run(client, new RareTermsAggregationBuilder("a").field("k"), ParsedStringRareTerms.class).getBucketByKey("k2")
                    .getDocCount());
            assertEquals(2L, run(client, new RareTermsAggregationBuilder("a").field("n"), ParsedLongRareTerms.class).getBucketByKey("2")
                    .getKeyAsNumber());
            final MultiValuesSourceFieldConfig field = new MultiValuesSourceFieldConfig.Builder().setFieldName("n").build();
            assertEquals(14.0 / 6,
                    run(client, new WeightedAvgAggregationBuilder("a").value(field).weight(field), ParsedWeightedAvg.class).getValue(),
                    0.001);
            assertEquals(1.0,
                    run(client, new MedianAbsoluteDeviationAggregationBuilder("a").field("n"), ParsedMedianAbsoluteDeviation.class)
                            .getMedianAbsoluteDeviation(),
                    0.001);
            if (multiTerms) {
                final ParsedMultiTerms terms = run(client,
                        new MultiTermsAggregationBuilder("a")
                                .terms(List.of(new MultiTermsValuesSourceConfig.Builder().setFieldName("k").build(),
                                        new MultiTermsValuesSourceConfig.Builder().setFieldName("n").build())),
                        ParsedMultiTerms.class);
                assertEquals(1, terms.getBucketByKey("k2|2").getDocCount());
            }
            if (unsignedLongTerms) {
                assertEquals(3, run(client, new TermsAggregationBuilder("a").field("u"), ParsedUnsignedLongTerms.class)
                        .getBucketByKey("18446744073709551615").getDocCount());
            }
        } finally {
            client.admin().indices().prepareDelete(INDEX).execute().actionGet(TIMEOUT);
        }
    }

    private static <T extends Aggregation> T run(final HttpClient client, final AggregationBuilder builder, final Class<T> type) {
        return assertInstanceOf(type,
                client.prepareSearch(INDEX).setSize(0).addAggregation(builder).execute().actionGet(TIMEOUT).getAggregations().get("a"));
    }
}
