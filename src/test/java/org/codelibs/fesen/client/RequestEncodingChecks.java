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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.codelibs.fesen.opensearch.action.bulk.BulkRequest;
import org.codelibs.fesen.opensearch.action.bulk.BulkResponse;
import org.codelibs.fesen.opensearch.action.get.GetRequest;
import org.codelibs.fesen.opensearch.action.index.IndexRequest;
import org.codelibs.fesen.opensearch.action.search.SearchResponse;
import org.codelibs.fesen.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.index.VersionType;

/**
 * Checks, shared by the integration tests of every engine, that a server receives what the caller asked for.
 */
final class RequestEncodingChecks {

    private static final TimeValue TIMEOUT = TimeValue.timeValueMinutes(1);

    private RequestEncodingChecks() {
    }

    private static IndexRequest document(final String index, final String id) {
        return new IndexRequest(index).id(id).source("{\"v\":1}", XContentType.JSON);
    }

    /** Stores IDs with special characters one by one and in bulk, and reads them back. */
    static void checkDocumentIds(final HttpClient client) {
        final String index = "test_document_ids";
        final List<String> ids = List.of("a b", "a+b", "a\"b", "a\\nb", "a/b?c#d%20", "\u65E5 \u672C");
        client.admin().indices().prepareCreate(index).execute().actionGet(TIMEOUT);
        try {
            final BulkRequest bulkRequest = new BulkRequest().setRefreshPolicy(RefreshPolicy.IMMEDIATE);
            for (final String id : ids) {
                client.index(document(index, "one " + id)).actionGet(TIMEOUT);
                bulkRequest.add(document(index, "bulk " + id));
            }
            bulkRequest.add(document(index, "external").versionType(VersionType.EXTERNAL).version(42));
            final BulkResponse bulkResponse = client.bulk(bulkRequest).actionGet(TIMEOUT);
            assertFalse(bulkResponse.hasFailures(), bulkResponse.buildFailureMessage());

            final Set<String> expected = new HashSet<>(Set.of("external"));
            for (final String id : ids) {
                for (final String prefix : new String[] { "one ", "bulk " }) {
                    expected.add(prefix + id);
                    assertTrue(client.get(new GetRequest(index, prefix + id)).actionGet(TIMEOUT).isExists(), prefix + id);
                }
            }
            // the same external version again is a conflict
            assertTrue(client.bulk(new BulkRequest().add(document(index, "external").versionType(VersionType.EXTERNAL).version(42)))
                    .actionGet(TIMEOUT).hasFailures());

            final Set<String> actual = new HashSet<>();
            client.prepareSearch(index).setSize(100).execute().actionGet(TIMEOUT).getHits().forEach(hit -> actual.add(hit.getId()));
            assertEquals(expected, actual);
        } finally {
            client.admin().indices().prepareDelete(index).execute().actionGet(TIMEOUT);
        }
    }

    /** Scrolls over an index whose scroll ID is longer than the HTTP request line may be. */
    static void checkLongScrollId(final HttpClient client) {
        final String index = "test_long_scroll_id";
        client.admin().indices().prepareCreate(index)
                .setSettings(Settings.builder().put("index.number_of_shards", 80).put("index.number_of_replicas", 0)).execute()
                .actionGet(TIMEOUT);
        try {
            client.bulk(new BulkRequest().setRefreshPolicy(RefreshPolicy.IMMEDIATE).add(document(index, "1")).add(document(index, "2")))
                    .actionGet(TIMEOUT);
            final SearchResponse first = client.prepareSearch(index).setScroll(TIMEOUT).setSize(1).execute().actionGet(TIMEOUT);
            assertTrue(first.getScrollId().length() > 4096, "length: " + first.getScrollId().length());
            final SearchResponse second = client.prepareSearchScroll(first.getScrollId()).setScroll(TIMEOUT).execute().actionGet(TIMEOUT);
            assertEquals(1, second.getHits().getHits().length);
            assertTrue(client.prepareClearScroll().addScrollId(second.getScrollId()).execute().actionGet(TIMEOUT).isSucceeded());
        } finally {
            client.admin().indices().prepareDelete(index).execute().actionGet(TIMEOUT);
        }
    }
}
