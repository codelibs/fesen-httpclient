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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.codelibs.fesen.opensearch.action.DocWriteRequest;
import org.codelibs.fesen.opensearch.action.bulk.BulkAction;
import org.codelibs.fesen.opensearch.action.bulk.BulkRequest;
import org.codelibs.fesen.opensearch.action.bulk.BulkResponse;
import org.codelibs.fesen.opensearch.action.delete.DeleteRequest;
import org.codelibs.fesen.opensearch.action.index.IndexRequest;
import org.codelibs.fesen.opensearch.action.update.UpdateRequest;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.common.xcontent.json.JsonXContent;
import org.codelibs.fesen.opensearch.core.xcontent.DeprecationHandler;
import org.codelibs.fesen.opensearch.core.xcontent.NamedXContentRegistry;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.index.VersionType;

class HttpBulkActionTest {

    private final HttpBulkAction action = new HttpBulkAction(null, BulkAction.INSTANCE);

    private final HttpBulkAction clientAction = new HttpBulkAction(ActionTestUtils.testClient(), BulkAction.INSTANCE);

    @Test
    void test_getStringfromDocWriteRequest_updateRetryOnConflict() {
        final UpdateRequest request = new UpdateRequest("test-index", "doc1").retryOnConflict(3);
        final String result = action.getStringfromDocWriteRequest(request);
        assertTrue(result.contains("\"update\""));
        assertTrue(result.contains("\"retry_on_conflict\":3"));
    }

    @Test
    void test_getStringfromDocWriteRequest_requireAlias() {
        final IndexRequest request =
                new IndexRequest("test-index").id("doc1").setRequireAlias(true).source("{\"field\":\"value\"}", XContentType.JSON);
        final String result = action.getStringfromDocWriteRequest(request);
        assertTrue(result.contains("\"require_alias\":true"));
    }

    @Test
    void test_getCurlRequest_globalPipelineRoutingRequireAlias() {
        final BulkRequest request = new BulkRequest();
        request.pipeline("my-pipeline");
        request.routing("r1");
        request.requireAlias(true);
        final Map<String, String> params = ActionTestUtils.params(clientAction.getCurlRequest(request));
        assertEquals("my-pipeline", params.get("pipeline"));
        assertEquals("r1", params.get("routing"));
        assertEquals("true", params.get("require_alias"));
    }

    @Test
    void test_getStringfromDocWriteRequest_indexWithId() {
        final IndexRequest request = new IndexRequest("test-index").id("doc1").source("{\"field\":\"value\"}", XContentType.JSON);
        final String result = action.getStringfromDocWriteRequest(request);
        assertTrue(result.contains("\"index\""));
        assertTrue(result.contains("\"_index\":\"test-index\""));
        assertTrue(result.contains("\"_id\":\"doc1\""));
    }

    @Test
    void test_getStringfromDocWriteRequest_indexWithoutId() {
        final IndexRequest request = new IndexRequest("test-index").source("{\"field\":\"value\"}", XContentType.JSON);
        request.id(null);
        final String result = action.getStringfromDocWriteRequest(request);
        assertTrue(result.contains("\"index\"") || result.contains("\"create\""));
        assertTrue(result.contains("\"_index\":\"test-index\""));
        assertFalse(result.contains("\"_id\""));
    }

    @Test
    void test_getStringfromDocWriteRequest_delete() {
        final DeleteRequest request = new DeleteRequest("test-index", "doc1");
        final String result = action.getStringfromDocWriteRequest(request);
        assertTrue(result.contains("\"delete\""));
        assertTrue(result.contains("\"_index\":\"test-index\""));
        assertTrue(result.contains("\"_id\":\"doc1\""));
    }

    @Test
    void test_getStringfromDocWriteRequest_withRouting() {
        final IndexRequest request =
                new IndexRequest("test-index").id("doc1").routing("r1").source("{\"field\":\"value\"}", XContentType.JSON);
        final String result = action.getStringfromDocWriteRequest(request);
        assertTrue(result.contains("\"routing\":\"r1\""));
    }

    @Test
    void test_getStringfromDocWriteRequest_withPipeline() {
        final IndexRequest request =
                new IndexRequest("test-index").id("doc1").setPipeline("my-pipeline").source("{\"field\":\"value\"}", XContentType.JSON);
        final String result = action.getStringfromDocWriteRequest(request);
        assertTrue(result.contains("\"pipeline\":\"my-pipeline\""));
    }

    @Test
    void test_fromXContent_emptyBulkResponse() throws IOException {
        final String json = "{\"took\":10,\"errors\":false,\"items\":[]}";
        try (final XContentParser parser =
                JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY, DeprecationHandler.THROW_UNSUPPORTED_OPERATION, json)) {
            final BulkResponse response = action.fromXContent(parser);
            assertNotNull(response);
            assertEquals(10, response.getTook().millis());
            assertFalse(response.hasFailures());
            assertEquals(0, response.getItems().length);
        }
    }

    @Test
    void test_fromXContent_withIngestTook() throws IOException {
        final String json = "{\"took\":5,\"ingest_took\":3,\"errors\":false,\"items\":[]}";
        try (final XContentParser parser =
                JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY, DeprecationHandler.THROW_UNSUPPORTED_OPERATION, json)) {
            final BulkResponse response = action.fromXContent(parser);
            assertNotNull(response);
            assertEquals(5, response.getTook().millis());
            assertEquals(3, response.getIngestTookInMillis());
        }
    }

    @Test
    void test_fromXContent_withIndexItem() throws IOException {
        final String json = "{\"took\":1,\"errors\":false,\"items\":[{\"index\":{\"_index\":\"test\",\"_id\":\"1\","
                + "\"_version\":1,\"result\":\"created\",\"_shards\":{\"total\":2,\"successful\":1,\"failed\":0},"
                + "\"_seq_no\":0,\"_primary_term\":1,\"status\":201}}]}";
        try (final XContentParser parser =
                JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY, DeprecationHandler.THROW_UNSUPPORTED_OPERATION, json)) {
            final BulkResponse response = action.fromXContent(parser);
            assertNotNull(response);
            assertEquals(1, response.getItems().length);
            assertEquals("test", response.getItems()[0].getIndex());
            assertEquals("1", response.getItems()[0].getId());
            assertFalse(response.getItems()[0].isFailed());
        }
    }

    @Test
    void test_fromXContent_withDeleteItem() throws IOException {
        final String json = "{\"took\":1,\"errors\":false,\"items\":[{\"delete\":{\"_index\":\"test\",\"_id\":\"1\","
                + "\"_version\":2,\"result\":\"deleted\",\"_shards\":{\"total\":2,\"successful\":1,\"failed\":0},"
                + "\"_seq_no\":1,\"_primary_term\":1,\"status\":200}}]}";
        try (final XContentParser parser =
                JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY, DeprecationHandler.THROW_UNSUPPORTED_OPERATION, json)) {
            final BulkResponse response = action.fromXContent(parser);
            assertNotNull(response);
            assertEquals(1, response.getItems().length);
            assertFalse(response.getItems()[0].isFailed());
        }
    }

    @Test
    void test_fromXContent_withFailedItem() throws IOException {
        final String json = "{\"took\":1,\"errors\":true,\"items\":[{\"index\":{\"_index\":\"test\",\"_id\":\"1\","
                + "\"status\":400,\"error\":{\"type\":\"mapper_parsing_exception\"," + "\"reason\":\"failed to parse\"}}}]}";
        try (final XContentParser parser =
                JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY, DeprecationHandler.THROW_UNSUPPORTED_OPERATION, json)) {
            final BulkResponse response = action.fromXContent(parser);
            assertNotNull(response);
            assertTrue(response.hasFailures());
            assertEquals(1, response.getItems().length);
            assertTrue(response.getItems()[0].isFailed());
        }
    }

    private Map<String, Object> metadata(final DocWriteRequest<?> request) throws IOException {
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY,
                DeprecationHandler.THROW_UNSUPPORTED_OPERATION, action.getStringfromDocWriteRequest(request))) {
            return parser.map();
        }
    }

    @Test
    void test_getStringfromDocWriteRequest_escapesValues() throws IOException {
        final IndexRequest request =
                new IndexRequest("test-index").id("a\"b\\n\nc").routing("r\"1").setPipeline("p\"1").source("{}", XContentType.JSON);
        assertEquals(Map.of("index", Map.of("_index", "test-index", "_id", "a\"b\\n\nc", "routing", "r\"1", "pipeline", "p\"1")),
                metadata(request));
        assertFalse(action.getStringfromDocWriteRequest(request).contains("\n"));
    }

    @Test
    void test_getStringfromDocWriteRequest_versionType() throws IOException {
        final IndexRequest external =
                new IndexRequest("test-index").id("1").versionType(VersionType.EXTERNAL).version(42).source("{}", XContentType.JSON);
        assertEquals(Map.of("index", Map.of("_index", "test-index", "_id", "1", "version", 42, "version_type", "external")),
                metadata(external));
        assertEquals(Map.of("delete", Map.of("_index", "test-index", "_id", "1")), metadata(new DeleteRequest("test-index", "1")));
    }
}
