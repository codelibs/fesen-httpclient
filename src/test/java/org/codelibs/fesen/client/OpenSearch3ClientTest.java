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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.codelibs.fesen.opensearch.core.action.ActionListener.wrap;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.logging.ConsoleHandler;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

import org.codelibs.curl.Curl;
import org.codelibs.curl.CurlResponse;
import org.codelibs.fesen.client.action.HttpNodesStatsAction;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.DocWriteResponse.Result;
import org.codelibs.fesen.opensearch.action.admin.cluster.health.ClusterHealthResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.hotthreads.NodesHotThreadsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.stats.NodesStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.get.GetTaskResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.usage.NodesUsageResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.remote.RemoteInfoAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remote.RemoteInfoRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.remote.RemoteInfoResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.get.GetRepositoriesResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.verify.VerifyRepositoryResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.reroute.ClusterRerouteAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.reroute.ClusterRerouteRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.settings.ClusterDescribeSettingsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.settings.ClusterDescribeSettingsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.settings.ClusterDescribeSettingsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.get.GetSnapshotsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.status.SnapshotsStatusResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetStoredScriptResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.tasks.PendingClusterTasksResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.Alias;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.get.GetAliasesResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.analyze.AnalyzeAction;
import org.codelibs.fesen.opensearch.action.admin.indices.cache.clear.ClearIndicesCacheResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.close.CloseIndexResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.create.CreateIndexResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.exists.indices.IndicesExistsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.flush.FlushResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.forcemerge.ForceMergeResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.get.GetIndexResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetFieldMappingsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetFieldMappingsResponse.FieldMappingMetadata;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetMappingsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.open.OpenIndexResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.refresh.RefreshResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.rollover.RolloverResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.upgrade.get.UpgradeStatusResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.validate.query.ValidateQueryResponse;
import org.codelibs.fesen.opensearch.action.bulk.BulkRequestBuilder;
import org.codelibs.fesen.opensearch.action.bulk.BulkResponse;
import org.codelibs.fesen.opensearch.action.delete.DeleteResponse;
import org.codelibs.fesen.opensearch.action.explain.ExplainResponse;
import org.codelibs.fesen.opensearch.action.fieldcaps.FieldCapabilities;
import org.codelibs.fesen.opensearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.codelibs.fesen.opensearch.action.get.GetResponse;
import org.codelibs.fesen.opensearch.action.get.MultiGetRequest;
import org.codelibs.fesen.opensearch.action.get.MultiGetRequestBuilder;
import org.codelibs.fesen.opensearch.action.get.MultiGetResponse;
import org.codelibs.fesen.opensearch.action.index.IndexResponse;
import org.codelibs.fesen.opensearch.action.ingest.GetPipelineResponse;
import org.codelibs.fesen.opensearch.action.main.MainAction;
import org.codelibs.fesen.opensearch.action.main.MainRequest;
import org.codelibs.fesen.opensearch.action.main.MainResponse;
import org.codelibs.fesen.opensearch.action.search.ClearScrollResponse;
import org.codelibs.fesen.opensearch.action.search.MultiSearchResponse;
import org.codelibs.fesen.opensearch.action.search.SearchRequestBuilder;
import org.codelibs.fesen.opensearch.action.search.SearchResponse;
import org.codelibs.fesen.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.action.update.UpdateResponse;
import org.codelibs.fesen.opensearch.cluster.metadata.MappingMetadata;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentFactory;
import org.codelibs.fesen.opensearch.common.xcontent.XContentHelper;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesArray;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesReference;
import org.codelibs.fesen.opensearch.core.common.unit.ByteSizeUnit;
import org.codelibs.fesen.opensearch.core.rest.RestStatus;
import org.codelibs.fesen.opensearch.core.tasks.TaskId;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.index.IndexNotFoundException;
import org.codelibs.fesen.opensearch.index.query.QueryBuilders;
import org.codelibs.fesen.opensearch.indices.recovery.RecoverySettings;
import org.codelibs.fesen.opensearch.search.SearchHit;
import org.codelibs.fesen.opensearch.search.builder.PointInTimeBuilder;
import org.codelibs.fesen.opensearch.tasks.TaskInfo;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

class OpenSearch3ClientTest {
    static final Logger logger = Logger.getLogger(OpenSearch3ClientTest.class.getName());

    static final String version = "3.10.1";

    static final String imageTag = "public.ecr.aws/opensearchproject/opensearch:" + version;

    static String clusterName = "docker-cluster";

    static GenericContainer server;

    private HttpClient client;

    @BeforeAll
    static void setUpAll() {
        setupLogger();
        startServer();
        waitFor();
    }

    static void setupLogger() {
        System.setProperty("java.util.logging.SimpleFormatter.format", "%1$tY-%1$tm-%1$td %1$tH:%1$tM:%1$tS %4$s %2$s %5$s%6$s%n");
        final Logger rootLogger = Logger.getLogger("");
        rootLogger.setLevel(Level.INFO);
        final ConsoleHandler handler = new ConsoleHandler();
        handler.setFormatter(new SimpleFormatter());
        handler.setLevel(Level.INFO);
        rootLogger.addHandler(handler);
    }

    static void startServer() {
        server = new GenericContainer<>(DockerImageName.parse(imageTag))//
                .withEnv("discovery.type", "single-node")//
                .withEnv("DISABLE_INSTALL_DEMO_CONFIG", "true")//
                .withEnv("DISABLE_SECURITY_PLUGIN", "true")//
                .withEnv("path.repo", "/tmp/repo")//
                .withExposedPorts(9200)//
                .withStartupAttempts(3);
        server.start();
    }

    static void waitFor() {
        final String url = "http://" + server.getHost() + ":" + server.getFirstMappedPort();
        logger.info("Opensearch " + version + ": " + url);
        for (int i = 0; i < 10; i++) {
            try (CurlResponse response = Curl.get(url).execute()) {
                if (response.getHttpStatusCode() == 200) {
                    logger.info(url + " is available.");
                    break;
                }
            } catch (final Exception e) {
                logger.fine(e.getLocalizedMessage());
            }
            try {
                logger.info("Waiting for " + url);
                Thread.sleep(1000L);
            } catch (final InterruptedException e) {
                // nothing
            }
        }
    }

    @BeforeEach
    void setUp() {
        final String host = server.getHost() + ":" + server.getFirstMappedPort();
        final Settings settings = Settings.builder().putList("http.hosts", host).put("http.compression", true).build();
        client = new HttpClient(settings, null);
    }

    @AfterEach
    void tearDown() {
        logger.info("Closing client");
        client.close();
    }

    @AfterAll
    static void tearDownAll() {
        server.stop();
    }

    @Test
    void test_query_types() {
        QueryChecks.check(client);
    }

    @Test
    void test_refresh() throws Exception {
        final String index = "test_refresh";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index).execute().actionGet();

        client.admin().indices().prepareRefresh(index).execute(wrap(res -> {
            assertEquals(RestStatus.OK, res.getStatus());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final RefreshResponse refreshResponse = client.admin().indices().prepareRefresh(index).execute().actionGet();
            assertEquals(RestStatus.OK, refreshResponse.getStatus());
        }
    }

    @Test
    void test_analyze() throws Exception {
        final String index = "test_analyze";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index).execute().actionGet();

        client.admin().indices().prepareAnalyze(index, "this is a pen.").setAnalyzer("standard").execute(wrap(res -> {
            assertEquals(4, res.getTokens().size());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final AnalyzeAction.Response analyzeResponse =
                    client.admin().indices().prepareAnalyze(index, "this is a pen.").setAnalyzer("standard").execute().actionGet();
            assertEquals(4, analyzeResponse.getTokens().size());
        }
    }

    @Test
    void test_search() throws Exception {
        final String index = "test_search";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index).execute().actionGet();

        client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).execute(wrap(res -> {
            assertEquals(0, res.getHits().getTotalHits().value());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final SearchResponse searchResponse = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).execute().actionGet();
            assertEquals(0, searchResponse.getHits().getTotalHits().value());
        }
    }

    @Test
    void test_create_index() throws Exception {
        final String index1 = "test_create_index1";
        final String index2 = "test_create_index2";
        final String index3 = "test_create_index3";
        final CountDownLatch latch = new CountDownLatch(1);

        client.admin().indices().prepareCreate(index1).execute(wrap(res -> {
            assertTrue(res.isAcknowledged());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final String settingsSource =
                    "{\"index\":{\"refresh_interval\":\"10s\",\"number_of_shards\":\"1\",\"auto_expand_replicas\":\"0-1\",\"number_of_replicas\":\"0\"}}";
            final String mappingSource = "{\"_source\":{\"includes\":[\"aaa\"],\"excludes\":[\"111\"]},"
                    //                                + "\"dynamic_templates\":[{\"strings\":{\"mapping\":{\"type\":\"keyword\"},\"match\":\"*\",\"match_mapping_type\":\"string\"}}],"
                    + "\"properties\":{\"@timestamp\":{\"type\":\"date\",\"format\":\"epoch_millis\"},\"docFreq\":{\"type\":\"long\"},\"fields\":{\"type\":\"keyword\"},\"kinds\":{\"type\":\"keyword\"},\"queryFreq\":{\"type\":\"long\"},\"roles\":{\"type\":\"keyword\"},\"languages\":{\"type\":\"keyword\"},\"score\":{\"type\":\"double\"},\"tags\":{\"type\":\"keyword\"},\"text\":{\"type\":\"keyword\"},\"userBoost\":{\"type\":\"double\"}}}";
            XContentHelper.convertToMap(new BytesArray(mappingSource), false, XContentType.JSON).v2();
            final CreateIndexResponse createIndexResponse =
                    client.admin().indices().prepareCreate(index2).setSettings(settingsSource, XContentType.JSON)//
                            .setMapping(mappingSource)//
                            //.addMapping("_doc", sourceMap)//
                            .addAlias(new Alias("fess.test2")).execute().actionGet();
            assertTrue(createIndexResponse.isAcknowledged());
            assertEquals(index2, createIndexResponse.index());
        }

        {
            final String source =
                    """
                            {"settings":\
                            {"index":{"refresh_interval":"10s","number_of_shards":"1","auto_expand_replicas":"0-1","number_of_replicas":"0"}}\
                            ,"mappings":{\
                            "_source":\
                            {"includes":["aaa"],"excludes":["111"]}\
                            ,"properties":\
                            {"@timestamp":{"type":"date","format":"epoch_millis"},"docFreq":{"type":"long"},"fields":{"type":"keyword"},"kinds":{"type":"keyword"},"queryFreq":{"type":"long"},"roles":{"type":"keyword"},"languages":{"type":"keyword"},"score":{"type":"double"},"tags":{"type":"keyword"},"text":{"type":"keyword"},"userBoost":{"type":"double"}}\
                            }}""";
            final CreateIndexResponse createIndexResponse = client.admin().indices().prepareCreate(index3)
                    .setSource(source, XContentType.JSON).addAlias(new Alias("fess.test3")).execute().actionGet();
            assertTrue(createIndexResponse.isAcknowledged());
            assertEquals(index3, createIndexResponse.index());
        }
    }

    @Test
    void test_delete_index() throws Exception {
        final String index1 = "test_delete_index1";
        final String index2 = "test_delete_index2";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index1).execute().actionGet();

        client.admin().indices().prepareDelete(index1).execute(wrap(res -> {
            assertTrue(res.isAcknowledged());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            client.admin().indices().prepareCreate(index2).execute().actionGet();
            final AcknowledgedResponse deleteIndexResponse = client.admin().indices().prepareDelete(index2).execute().actionGet();
            assertTrue(deleteIndexResponse.isAcknowledged());
        }
    }

    @Test
    void test_get_index() throws Exception {
        final String index = "test_get_index";
        final String alias = "test_alias";
        final XContentBuilder mappingBuilder = XContentFactory.jsonBuilder()//
                .startObject()//
                .startObject("properties")//
                .startObject("test_prop")//
                .field("type", "text")//
                .endObject()//
                .endObject()//
                .endObject();
        final String source = BytesReference.bytes(mappingBuilder).utf8ToString();
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index).execute().actionGet();
        client.admin().indices().prepareAliases().addAlias(index, alias).execute().actionGet();
        client.admin().indices().preparePutMapping(index).setSource(source, XContentType.JSON).execute().actionGet();

        client.admin().indices().prepareGetIndex().addIndices(index).execute(wrap(res -> {
            try {
                assertEquals(index, res.getIndices()[0]);
                assertTrue(res.getAliases().containsKey(index));
                assertTrue(res.getMappings().containsKey("properties"));
                assertTrue(res.getSettings().containsKey(index));
            } finally {
                latch.countDown();
            }
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final GetIndexResponse getIndexResponse = client.admin().indices().prepareGetIndex().addIndices(index).execute().actionGet();
            assertEquals(index, getIndexResponse.getIndices()[0]);
            assertTrue(getIndexResponse.getAliases().containsKey(index));
            assertTrue(getIndexResponse.getMappings().containsKey("properties"));
            assertTrue(getIndexResponse.getSettings().containsKey(index));
        }
    }

    @Test
    void test_open_index() throws Exception {
        final String index1 = "test_open_index1";
        final String index2 = "test_open_index2";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index1).execute().actionGet();

        client.admin().indices().prepareOpen(index1).execute(wrap(res -> {
            assertTrue(res.isAcknowledged());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            client.admin().indices().prepareCreate(index2).execute().actionGet();
            final OpenIndexResponse openIndexResponse = client.admin().indices().prepareOpen(index2).execute().actionGet();
            assertTrue(openIndexResponse.isAcknowledged());
        }
    }

    @Test
    void test_close_index() throws Exception {
        final String index1 = "test_close_index1";
        final String index2 = "test_close_index2";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index1).execute().actionGet();

        client.admin().indices().prepareClose(index1).execute(wrap(res -> {
            assertTrue(res.isAcknowledged());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            client.admin().indices().prepareCreate(index2).execute().actionGet();
            final CloseIndexResponse closeIndexResponse = client.admin().indices().prepareClose(index2).execute().actionGet();
            assertTrue(closeIndexResponse.isAcknowledged());
            assertTrue(closeIndexResponse.isShardsAcknowledged());
            assertEquals(1, closeIndexResponse.getIndices().size());
        }
        {
            final CloseIndexResponse closeIndexResponse = client.admin().indices().prepareClose(index2).execute().actionGet();
            assertTrue(closeIndexResponse.isAcknowledged());
            assertFalse(closeIndexResponse.isShardsAcknowledged());
            assertEquals(0, closeIndexResponse.getIndices().size());
        }
    }

    @Test
    void test_indices_exists() throws Exception {
        final String index1 = "test_indices_exists1";
        final String index2 = "test_indices_exists2";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index1).execute().actionGet();

        client.admin().indices().prepareExists(index1).execute(wrap(res -> {
            assertTrue(res.isExists());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            IndicesExistsResponse indicesExistsResponse = client.admin().indices().prepareExists(index1).execute().actionGet();
            assertTrue(indicesExistsResponse.isExists());
            indicesExistsResponse = client.admin().indices().prepareExists(index2).execute().actionGet();
            assertFalse(indicesExistsResponse.isExists());
        }
    }

    @Test
    void test_aggregation_types() {
        AggregationChecks.check(client, true, true);
    }

    @Test
    void test_indices_aliases() throws Exception {
        final String index = "test_indices_aliases";
        final String alias1 = "test_alias1";
        final String alias2 = "test_alias2";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index).execute().actionGet();

        client.admin().indices().prepareAliases().addAlias(index, alias1).execute(wrap(res -> {
            assertTrue(res.isAcknowledged());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final AcknowledgedResponse indicesAliasesResponse =
                    client.admin().indices().prepareAliases().addAlias(index, alias2).execute().actionGet();
            assertTrue(indicesAliasesResponse.isAcknowledged());
        }
    }

    @Test
    void test_put_mapping() throws Exception {
        final String index1 = "test_put_mapping1";
        final String index2 = "test_put_mapping2";
        final String index3 = "test_put_mapping3";
        final XContentBuilder mappingBuilder = XContentFactory.jsonBuilder().startObject().startObject("properties")
                .startObject("test_prop").field("type", "text").endObject().endObject().endObject();
        final String source = BytesReference.bytes(mappingBuilder).utf8ToString();
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index1).execute().actionGet();

        client.admin().indices().preparePutMapping(index1).setSource(source, XContentType.JSON).execute(wrap(res -> {
            assertTrue(res.isAcknowledged());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final String mappingSource =
                    "{\"dynamic_templates\":[{\"strings\":{\"mapping\":{\"type\":\"keyword\"},\"match\":\"*\",\"match_mapping_type\":\"string\"}}],"
                            + "\"properties\":{\"@timestamp\":{\"type\":\"date\",\"format\":\"epoch_millis\"},\"docFreq\":{\"type\":\"long\"},\"fields\":{\"type\":\"keyword\"},\"kinds\":{\"type\":\"keyword\"},\"queryFreq\":{\"type\":\"long\"},\"roles\":{\"type\":\"keyword\"},\"languages\":{\"type\":\"keyword\"},\"score\":{\"type\":\"double\"},\"tags\":{\"type\":\"keyword\"},\"text\":{\"type\":\"keyword\"},\"userBoost\":{\"type\":\"double\"}}}";
            client.admin().indices().prepareCreate(index2).execute().actionGet();
            final AcknowledgedResponse putMappingResponse =
                    client.admin().indices().preparePutMapping(index2).setSource(mappingSource, XContentType.JSON).execute().actionGet();
            assertTrue(putMappingResponse.isAcknowledged());
        }

        {
            client.admin().indices().prepareCreate(index3).execute().actionGet();
            final AcknowledgedResponse putMappingResponse = client
                    .admin().indices().preparePutMapping(index3).setSource(XContentFactory.jsonBuilder().startObject()
                            .startObject("properties").startObject("key").field("type", "keyword").endObject().endObject().endObject())
                    .execute().actionGet();
            assertTrue(putMappingResponse.isAcknowledged());
        }
    }

    @Test
    void test_get_mappings() throws Exception {
        final String index = "test_get_mappings1";

        try {
            client.admin().indices().prepareGetMappings("not_exists").execute().actionGet();
            fail();
        } catch (final IndexNotFoundException e) {
            // ok
        } catch (final Exception e) {
            e.printStackTrace();
            fail();
        }

        final XContentBuilder mappingBuilder = XContentFactory.jsonBuilder().startObject().startObject("properties")
                .startObject("test_prop").field("type", "text").endObject().endObject().endObject();
        final String source = BytesReference.bytes(mappingBuilder).utf8ToString();
        XContentHelper.convertToMap(BytesReference.bytes(mappingBuilder), true, XContentType.JSON).v2();
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index).execute().actionGet();
        client.admin().indices().preparePutMapping(index).setSource(source, XContentType.JSON).execute().actionGet();

        client.admin().indices().prepareGetMappings(index).execute(wrap(res -> {
            try {
                final Map<String, MappingMetadata> mappings = res.getMappings();
                assertTrue(mappings.containsKey("properties"));
            } finally {
                latch.countDown();
            }
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final GetMappingsResponse getMappingsResponse = client.admin().indices().prepareGetMappings(index).execute().actionGet();
            final Map<String, MappingMetadata> mappings = getMappingsResponse.getMappings();
            assertTrue(mappings.containsKey("properties"));
        }
    }

    @Test
    void test_flush() throws Exception {
        final String index = "test_flush";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index).execute().actionGet();

        client.admin().indices().prepareFlush(index).execute(wrap(res -> {
            assertEquals(RestStatus.OK, res.getStatus());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final FlushResponse res = client.admin().indices().prepareFlush(index).execute().actionGet();
            assertEquals(RestStatus.OK, res.getStatus());
        }
    }

    @Test
    void test_scroll() throws Exception {
        final long NUM = 2;
        final String index = "test_scroll";
        final BulkRequestBuilder bulkRequestBuilder1 = client.prepareBulk();
        for (int i = 1; i <= NUM; i++) {
            bulkRequestBuilder1.add(client.prepareIndex().setIndex(index).setId(String.valueOf(i))
                    .setSource("{ \"test\" :" + "\"test" + String.valueOf(i) + "\" }", XContentType.JSON));
        }
        bulkRequestBuilder1.execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();
        SearchResponse scrollResponse = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setScroll(new TimeValue(60000))
                .setSize(1).execute().actionGet();
        final String id = scrollResponse.getScrollId();
        SearchHit[] hits = scrollResponse.getHits().getHits();
        while (hits.length != 0) {
            assertEquals(1, hits.length);
            scrollResponse = client.prepareSearchScroll(id).setScroll(new TimeValue(60000)).execute().actionGet();
            hits = scrollResponse.getHits().getHits();
        }

        // Test Clear Scroll API
        final ClearScrollResponse clearScrollResponse = client.prepareClearScroll().addScrollId(id).execute().actionGet();
        assertTrue(clearScrollResponse.isSucceeded());
    }

    @Test
    void test_multi_search() throws Exception {
        final SearchRequestBuilder srb1 = client.prepareSearch().setQuery(QueryBuilders.queryStringQuery("word")).setSize(1);
        final SearchRequestBuilder srb2 = client.prepareSearch().setQuery(QueryBuilders.matchQuery("name", "test")).setSize(1);
        final CountDownLatch latch = new CountDownLatch(1);

        client.prepareMultiSearch().add(srb1).add(srb2).execute(wrap(res -> {
            long nbHits = 0;
            for (final MultiSearchResponse.Item item : res.getResponses()) {
                final SearchResponse searchResponse = item.getResponse();
                nbHits += searchResponse.getHits().getTotalHits().value();
            }
            assertEquals(0, nbHits);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            latch.countDown();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final MultiSearchResponse res = client.prepareMultiSearch().add(srb1).add(srb2).execute().actionGet();
            long nbHits = 0;
            for (final MultiSearchResponse.Item item : res.getResponses()) {
                final SearchResponse searchResponse = item.getResponse();
                nbHits += searchResponse.getHits().getTotalHits().value();
            }
            assertEquals(0, nbHits);
        }
    }

    @Test
    void test_crud_index0() throws Exception {
        final String index = "test_crud_index";
        final String id = "1";

        // Get the document
        try {
            client.prepareGet().setIndex(index).setId(id).execute().actionGet();
            fail();
        } catch (final IndexNotFoundException e) {
            // ok
        }

        // Create a document
        final IndexResponse indexResponse = client.prepareIndex().setIndex(index).setId(id).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{" + "\"user\":\"user_" + id + "\"," + "\"postDate\":\"2018-07-30\"," + "\"text\":\"test\"" + "}",
                        XContentType.JSON)
                .execute().actionGet();
        assertTrue((Result.CREATED == indexResponse.getResult()) || (Result.UPDATED == indexResponse.getResult()));

        // Refresh index to search
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        // Search the document
        final SearchResponse searchResponse =
                client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).execute().actionGet();
        assertEquals(1, searchResponse.getHits().getTotalHits().value());

        // Get the document
        final GetResponse getResponse2 = client.prepareGet().setIndex(index).setId(id).execute().actionGet();
        assertTrue(getResponse2.isExists());

        // Update the document
        final UpdateResponse updateResponse = client.prepareUpdate().setIndex(index).setId(id).setDoc("foo", "bar").execute().actionGet();
        assertEquals(Result.UPDATED, updateResponse.getResult());

        // Delete the document
        final DeleteResponse deleteResponse = client.prepareDelete().setIndex(index).setId(id).execute().actionGet();
        assertEquals(RestStatus.OK, deleteResponse.status());

        // make sure the document was deleted
        final GetResponse response = client.prepareGet().setIndex(index).setId(id).execute().actionGet();
        assertFalse(response.isExists());
    }

    @Test
    void test_crud_index1() throws Exception {
        final long NUM = 10;
        final String index = "test_bulk_multi";

        // Create documents with Bulk API
        final BulkRequestBuilder bulkRequestBuilder1 = client.prepareBulk();
        for (int i = 1; i <= NUM; i++) {
            bulkRequestBuilder1.add(client.prepareIndex().setIndex(index).setId(String.valueOf(i))
                    .setSource("{ \"test\" :" + "\"test" + i + "\" }", XContentType.JSON));
        }
        final BulkResponse bulkResponse1 = bulkRequestBuilder1.execute().actionGet();
        assertFalse(bulkResponse1.hasFailures());
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        // Search the documents
        final SearchResponse searchResponse1 = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).execute().actionGet();
        assertEquals(NUM, searchResponse1.getHits().getTotalHits().value());

        // Get the documents with MultiGet API
        final MultiGetRequestBuilder mgetRequestBuilder = client.prepareMultiGet();
        for (int i = 1; i <= NUM; i++) {
            mgetRequestBuilder.add(new MultiGetRequest.Item(index, String.valueOf(i)));
        }
        final MultiGetResponse mgetResponse = mgetRequestBuilder.execute().actionGet();
        assertEquals(NUM, mgetResponse.getResponses().length);

        // Delete a document
        final DeleteResponse deleteResponse = client.prepareDelete().setIndex(index).setId("1").execute().actionGet();
        assertEquals(RestStatus.OK, deleteResponse.status());

        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final SearchResponse searchResponse2 = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).execute().actionGet();
        assertEquals(NUM - 1, searchResponse2.getHits().getTotalHits().value());

        // Delete all the documents with Bulk API
        final BulkRequestBuilder bulkRequestBuilder2 = client.prepareBulk();
        for (int i = 2; i <= NUM; i++) {
            bulkRequestBuilder2.add(client.prepareDelete().setIndex(index).setId(String.valueOf(i)));
        }
        final BulkResponse bulkResponse2 = bulkRequestBuilder2.setRefreshPolicy(RefreshPolicy.IMMEDIATE).execute().actionGet();
        assertFalse(bulkResponse2.hasFailures());

        // Search the documents
        final SearchResponse searchResponse3 = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).execute().actionGet();
        assertEquals(0, searchResponse3.getHits().getTotalHits().value());
    }

    @Test
    void test_crud_index_and_update_doc() throws Exception {
        final String index = "test_crud_index2";
        final String id = "1";

        // Get the document
        try {
            client.prepareGet().setIndex(index).setId(id).execute().actionGet();
            fail();
        } catch (final IndexNotFoundException e) {
            // ok
        }

        // Create a document
        final IndexResponse indexResponse = client.prepareIndex().setIndex(index).setId(id).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{" + "\"user\":\"user_" + id + "\"," + "\"postDate\":\"2018-07-30\"," + "\"text\":\"test\"" + "}",
                        XContentType.JSON)
                .execute().actionGet();
        assertTrue((Result.CREATED == indexResponse.getResult()) || (Result.UPDATED == indexResponse.getResult()));

        // Update the same document
        final IndexResponse indexResponse2 = client.prepareIndex().setIndex(index).setId(id).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{" + "\"user\":\"user_" + id + "\"," + "\"postDate\":\"2024-04-04\"," + "\"text\":\"test\"" + "}",
                        XContentType.JSON)
                .execute().actionGet();
        assertTrue(Result.UPDATED == indexResponse2.getResult());
    }

    @Test
    void test_explain() throws Exception {
        final String index = "test_explain";
        final String id = "1";
        final CountDownLatch latch = new CountDownLatch(1);
        client.prepareIndex(index).setId(id).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{" + "\"user\":\"user_" + id + "\"," + "\"postDate\":\"2018-07-30\"," + "\"text\":\"test\"" + "}",
                        XContentType.JSON)
                .execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        client.prepareExplain(index, id).setQuery(QueryBuilders.termQuery("text", "test")).execute(wrap(res -> {
            assertTrue(res.hasExplanation());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final ExplainResponse explainResponse =
                    client.prepareExplain(index, id).setQuery(QueryBuilders.termQuery("text", "test")).execute().actionGet();
            assertTrue(explainResponse.hasExplanation());
        }
    }

    @Test
    void test_field_caps() throws Exception {
        final String index0 = "test_field_caps0";
        final String index1 = "test_field_caps1";
        final String id = "1";
        final String field0 = "user";
        final String field1 = "content";
        final CountDownLatch latch = new CountDownLatch(1);
        client.prepareIndex().setIndex(index0).setId(id).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{" + "\"user\":\"user_" + id + "\"," + "\"postDate\":\"2018-07-30\"," + "\"" + field1 + "\":1" + "}",
                        XContentType.JSON)
                .execute().actionGet();
        client.prepareIndex().setIndex(index1).setId(id).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{" + "\"user\":\"user_" + id + "\"," + "\"postDate\":\"2018-07-30\"," + "\"" + field1 + "\":\"test\"" + "}",
                        XContentType.JSON)
                .execute().actionGet();

        client.admin().indices().prepareRefresh(index0).execute().actionGet();
        client.admin().indices().prepareRefresh(index1).execute().actionGet();

        client.prepareFieldCaps().setFields(field0).execute(wrap(res -> {
            assertTrue(res.getField(field0) != null);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final FieldCapabilitiesResponse fieldCapabilitiesResponse =
                    client.prepareFieldCaps().setFields(field0, field1).execute().actionGet();
            final FieldCapabilities capabilities0 = fieldCapabilitiesResponse.getField(field0).get("text");
            assertEquals(field0, capabilities0.getName());
            final FieldCapabilities capabilities1 = fieldCapabilitiesResponse.getField(field1).get("long");
            assertEquals(1, capabilities1.indices().length);
            final FieldCapabilities capabilities2 = fieldCapabilitiesResponse.getField(field1).get("text");
            assertEquals(1, capabilities2.indices().length);
        }
    }

    @Test
    void test_update_settings() throws Exception {
        final String index = "test_update_settings";
        final String id = "1";
        final CountDownLatch latch = new CountDownLatch(1);
        client.prepareIndex().setIndex(index).setId(id).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{" + "\"user\":\"user_" + id + "\"," + "\"postDate\":\"2018-07-30\"," + "\"text\":\"test\"" + "}",
                        XContentType.JSON)
                .execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        client.admin().indices().prepareUpdateSettings(index).setSettings(Settings.builder().put("index.number_of_replicas", 0))
                .execute(wrap(res -> {
                    assertTrue(res.isAcknowledged());
                    latch.countDown();
                }, e -> {
                    e.printStackTrace();
                    try {
                        fail();
                    } finally {
                        latch.countDown();
                    }
                }));
        latch.await();

        {
            final AcknowledgedResponse updateSettingsResponse = client.admin().indices().prepareUpdateSettings(index)
                    .setSettings(Settings.builder().put("index.number_of_replicas", 0)).execute().actionGet();
            assertTrue(updateSettingsResponse.isAcknowledged());
        }
    }

    @Test
    void test_get_settings() throws Exception {
        final String index = "test_get_settings";
        final String id = "1";
        final CountDownLatch latch = new CountDownLatch(1);
        client.prepareIndex().setIndex(index).setId(id).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{" + "\"user\":\"user_" + id + "\"," + "\"postDate\":\"2018-07-30\"," + "\"text\":\"test\"" + "}",
                        XContentType.JSON)
                .execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        client.admin().indices().prepareGetSettings(index).execute(wrap(res -> {
            assertTrue(res.getSetting(index, "index.number_of_shards") != null);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final GetSettingsResponse getSettingsResponse = client.admin().indices().prepareGetSettings(index).execute().actionGet();
            assertTrue(getSettingsResponse.getSetting(index, "index.number_of_shards") != null);
        }
    }

    @Test
    void test_force_merge() throws Exception {
        final String index = "test_force_merge";
        final String id = "1";
        final CountDownLatch latch = new CountDownLatch(1);
        client.prepareIndex().setIndex(index).setId(id).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{" + "\"user\":\"user_" + id + "\"," + "\"postDate\":\"2018-07-30\"," + "\"text\":\"test\"" + "}",
                        XContentType.JSON)
                .execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        client.admin().indices().prepareForceMerge(index).execute(wrap(res -> {
            assertEquals(RestStatus.OK, res.getStatus());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final ForceMergeResponse forceMergeResponse = client.admin().indices().prepareForceMerge(index).execute().actionGet();
            assertEquals(RestStatus.OK, forceMergeResponse.getStatus());
        }
    }

    @Test
    void test_cluster_apis() throws Exception {
        ClusterApiChecks.check(client);
    }

    @Test
    void test_stats_values() {
        StatsChecks.check(client);
    }

    @Test
    void test_term_vectors_values() throws Exception {
        TermVectorsChecks.check(client);
    }

    @Test
    void test_cluster_update_settings() throws Exception {
        final String transientSettingKey = RecoverySettings.INDICES_RECOVERY_MAX_BYTES_PER_SEC_SETTING.getKey();
        final int transientSettingValue = 40000000;
        final Settings transientSettings = Settings.builder().put(transientSettingKey, transientSettingValue, ByteSizeUnit.BYTES).build();
        final CountDownLatch latch = new CountDownLatch(1);

        client.admin().cluster().prepareUpdateSettings().setTransientSettings(transientSettings).execute(wrap(res -> {
            assertTrue(res.isAcknowledged());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final ClusterUpdateSettingsResponse clusterUpdateSettingsResponse =
                    client.admin().cluster().prepareUpdateSettings().setTransientSettings(transientSettings).execute().actionGet();
            assertTrue(clusterUpdateSettingsResponse.isAcknowledged());
        }
    }

    @Test
    void test_cluster_describe_settings() throws Exception {
        final String key = RecoverySettings.INDICES_RECOVERY_MAX_BYTES_PER_SEC_SETTING.getKey();
        final ClusterDescribeSettingsResponse response = client.execute(ClusterDescribeSettingsAction.INSTANCE,
                new ClusterDescribeSettingsRequest(key, "cluster.routing.allocation.awareness.*")).actionGet();
        assertTrue(response.settings().containsKey(key));
        assertTrue(response.settings().get(key).dynamic());
        assertTrue(response.settings().size() > 1);
    }

    @Test
    void test_cluster_health() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);

        client.admin().cluster().prepareHealth().execute(wrap(res -> {
            try {
                assertEquals(res.getClusterName(), clusterName);
            } finally {
                latch.countDown();
            }
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final ClusterHealthResponse custerHealthResponse = client.admin().cluster().prepareHealth().execute().actionGet();
            assertEquals(custerHealthResponse.getClusterName(), clusterName);
        }
    }

    @Test
    void test_validate_query() throws Exception {
        final String index = "test_validate_query";
        final String id = "0";
        final CountDownLatch latch = new CountDownLatch(1);

        client.prepareIndex().setIndex(index).setId(id).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{" + "\"user\":\"user_" + id + "\"," + "\"postDate\":\"2018-07-30\"," + "\"text\":\"test\"" + "}",
                        XContentType.JSON)
                .execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        client.admin().indices().prepareValidateQuery(index).setExplain(true).setQuery(QueryBuilders.matchAllQuery()).execute(wrap(res -> {
            assertTrue(res.isValid());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final ValidateQueryResponse validateQueryResponse = client.admin().indices().prepareValidateQuery(index).setExplain(true)
                    .setQuery(QueryBuilders.matchAllQuery()).execute().actionGet();
            assertTrue(validateQueryResponse.isValid());
        }
    }

    @Test
    void test_pending_cluster_tasks() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);

        client.admin().cluster().preparePendingClusterTasks().execute(wrap(res -> {
            assertTrue(res.getPendingTasks() != null);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final PendingClusterTasksResponse pendingClusterTasksResponse =
                    client.admin().cluster().preparePendingClusterTasks().execute().actionGet();
            assertTrue(pendingClusterTasksResponse.getPendingTasks() != null);
        }
    }

    @Test
    void test_get_aliases() throws Exception {
        final String index = "test_get_aliases";
        final String alias1 = "test_alias1";
        final String alias2 = "test_alias2";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index).execute().actionGet();
        client.admin().indices().prepareAliases().addAlias(index, alias1).execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        client.admin().indices().prepareGetAliases().setIndices(index).setAliases(alias1).execute(wrap(res -> {
            assertTrue(res.getAliases().size() == 1);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            client.admin().indices().prepareAliases().addAlias(index, alias2).execute().actionGet();
            final GetAliasesResponse getAliasesResponse =
                    client.admin().indices().prepareGetAliases().setIndices(index).setAliases(alias1).execute().actionGet();
            assertTrue(getAliasesResponse.getAliases().size() == 1);
        }
    }

    @Test
    void test_indices_options() {
        IndicesChecks.checkIndicesOptions(client);
    }

    @Test
    void test_get_field_mappings_of_several_fields() {
        IndicesChecks.checkFieldMappings(client);
    }

    @Test
    void test_shards() {
        ShardChecks.check(client);
    }

    @Test
    void test_get_field_mappings() throws Exception {
        final String index = "test_get_field_mappings";
        final String field = "content";
        final XContentBuilder mappingBuilder = XContentFactory.jsonBuilder().startObject().startObject("properties").startObject(field)
                .field("type", "text").endObject().endObject().endObject();
        final String source = BytesReference.bytes(mappingBuilder).utf8ToString();
        client.admin().indices().prepareCreate(index).execute().actionGet();
        client.admin().indices().preparePutMapping(index).setSource(source, XContentType.JSON).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareGetFieldMappings().setIndices(index).setFields(field).execute(wrap(res -> {
            assertTrue(res.mappings().size() > 0);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final GetFieldMappingsResponse getFieldMappingsResponse =
                    client.admin().indices().prepareGetFieldMappings().setIndices(index).setFields(field).execute().actionGet();
            assertTrue(getFieldMappingsResponse.mappings().size() > 0);
            assertTrue(getFieldMappingsResponse.mappings().containsKey(index));
        }
    }

    @Test
    void test_create_knn_field() throws Exception {
        final String index = "test_create_knn_field";
        final String field = "content_vector";

        {
            final XContentBuilder mappingBuilder = XContentFactory.jsonBuilder().startObject().startObject("properties")
                    .startObject("content").field("type", "text").endObject().endObject().endObject();
            final String source = BytesReference.bytes(mappingBuilder).utf8ToString();
            client.admin().indices().prepareCreate(index).execute().actionGet();
            client.admin().indices().preparePutMapping(index).setSource(source, XContentType.JSON).execute().actionGet();
        }

        {
            final GetFieldMappingsResponse getFieldMappingsResponse =
                    client.admin().indices().prepareGetFieldMappings().setIndices(index).setFields(field).execute().actionGet();
            final Map<String, Map<String, FieldMappingMetadata>> mappings = getFieldMappingsResponse.mappings();
            assertEquals(1, mappings.size());
        }

        {
            final XContentBuilder mappingBuilder = XContentFactory.jsonBuilder().startObject().startObject("properties").startObject(field)
                    .field("type", "knn_vector").field("dimension", 10).endObject().endObject().endObject();
            final String source = BytesReference.bytes(mappingBuilder).utf8ToString();
            final AcknowledgedResponse response =
                    client.admin().indices().preparePutMapping(index).setSource(source, XContentType.JSON).execute().actionGet();
            assertTrue(response.isAcknowledged());
        }

        {
            final GetFieldMappingsResponse getFieldMappingsResponse =
                    client.admin().indices().prepareGetFieldMappings().setIndices(index).setFields(field).execute().actionGet();
            final Map<String, Map<String, FieldMappingMetadata>> mappings = getFieldMappingsResponse.mappings();
            assertTrue(mappings.size() > 0);
            assertTrue(mappings.containsKey(index));
            final Map<String, FieldMappingMetadata> fieldMappings = mappings.get(index);
            assertEquals(1, fieldMappings.size());
            // TODO unnamed module
            // FieldMappingMetadata fieldMappingMetadata = fieldMappings.get(field);
            // assertEquals(field, fieldMappingMetadata.fullName());
        }
    }

    @Test
    void test_composable_templates() throws Exception {
        TemplateChecks.check(client);
    }

    @Test
    void test_rollover() throws Exception {
        final String index = "test_rollover";
        final String alias = "test_rollover_alias1";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index).execute().actionGet();
        client.admin().indices().prepareAliases().addAlias(index, alias).execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        client.admin().indices().prepareRolloverIndex(alias).setNewIndexName(index + "new1").execute(wrap(res -> {
            assertTrue(res.isShardsAcknowledged());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final RolloverResponse rolloverResponse =
                    client.admin().indices().prepareRolloverIndex(alias).setNewIndexName(index + "new2").execute().actionGet();
            assertTrue(rolloverResponse.isShardsAcknowledged());
        }
    }

    @Test
    void test_clear_cache_indices() throws Exception {
        final String index = "test_clear_cache_indices";
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareCreate(index).execute().actionGet();

        client.admin().indices().prepareClearCache(index).execute(wrap(res -> {
            assertTrue(res.getFailedShards() == 0);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final ClearIndicesCacheResponse clearIndicesCacheResponse =
                    client.admin().indices().prepareClearCache(index).execute().actionGet();
            assertTrue(clearIndicesCacheResponse.getFailedShards() == 0);
        }
    }

    @Test
    void test_crud_pipeline() throws Exception {
        final String source =
                "{\"description\":\"my set of processors\"," + "\"processors\":[{\"set\":{\"field\":\"foo\",\"value\":\"bar\"}}]}";
        final String id = "test_crud_pipeline";

        final AcknowledgedResponse putPipelineResponse = client.admin().cluster()
                .preparePutPipeline(id, new BytesArray(source.getBytes(StandardCharsets.UTF_8)), XContentType.JSON).execute().actionGet();
        assertTrue(putPipelineResponse.isAcknowledged());

        final GetPipelineResponse getPipelineResponse = client.admin().cluster().prepareGetPipeline(id).execute().actionGet();
        assertTrue(getPipelineResponse.isFound());

        final AcknowledgedResponse deletePipelineResponse = client.admin().cluster().prepareDeletePipeline(id).execute().actionGet();
        assertTrue(deletePipelineResponse.isAcknowledged());
    }

    @Test
    void test_crud_storedscript() throws Exception {
        final String source = """
                {
                 "script": {
                "lang":"painless",
                "source": "Math.log(_score * 2) + params.my_modifier"
                 }
                }
                """;
        final String id = "test_crud_storedscript";

        final AcknowledgedResponse putStoredScriptResponse = client.admin().cluster().preparePutStoredScript().setId(id)
                .setContent(new BytesArray(source.getBytes(StandardCharsets.UTF_8)), XContentType.JSON).execute().actionGet();
        assertTrue(putStoredScriptResponse.isAcknowledged());

        final GetStoredScriptResponse getStoredScriptResponse =
                client.admin().cluster().prepareGetStoredScript().setId(id).execute().actionGet();
        assertTrue(getStoredScriptResponse.getSource() != null);

        final AcknowledgedResponse deleteStoredScriptResponse =
                client.admin().cluster().prepareDeleteStoredScript().setId(id).execute().actionGet();
        assertTrue(deleteStoredScriptResponse.isAcknowledged());
    }

    @Test
    void test_cluster_reroute() throws Exception {
        final ClusterRerouteRequest clusterRerouteRequest = new ClusterRerouteRequest();
        {
            final AcknowledgedResponse clusterRerouteResponse =
                    client.admin().cluster().execute(ClusterRerouteAction.INSTANCE, clusterRerouteRequest).actionGet();
            assertTrue(clusterRerouteResponse.isAcknowledged());
        }
    }

    @Test
    void test_stats() throws Exception {
        assertEquals("1.1.1.1:0", HttpNodesStatsAction.parseTransportAddress("1.1.1.1").toString());
        assertEquals("1.1.1.1:9300", HttpNodesStatsAction.parseTransportAddress("1.1.1.1:9300").toString());
        assertEquals("[::1]:0", HttpNodesStatsAction.parseTransportAddress("[::1]").toString());
        assertEquals("[::1]:9300", HttpNodesStatsAction.parseTransportAddress("[::1]:9300").toString());

        {
            final NodesStatsResponse response = client.admin().cluster().prepareNodesStats().execute().actionGet();
            assertFalse(response.getNodes().isEmpty());
        }

        {
            final NodesStatsResponse response = client.admin().cluster().prepareNodesStats()
                    .addMetrics("fs", "jvm", "os", "process", "thread_pool", "transport").execute().actionGet();
            assertFalse(response.getNodes().isEmpty());
            final XContentBuilder builder = XContentFactory.jsonBuilder();
            builder.startObject();
            response.toXContent(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();
            builder.flush();
            try (OutputStream out = builder.getOutputStream()) {
                final String value = ((ByteArrayOutputStream) out).toString("UTF-8");
                assertFalse(value.isEmpty());
                assertTrue(value.contains("nodes"));
                System.out.println(value);
            }
        }
    }

    @Test
    void test_hotThreads() throws Exception {
        {
            final NodesHotThreadsResponse response = client.admin().cluster().prepareNodesHotThreads().execute().actionGet();
            assertFalse(response.getNodes().isEmpty());
            response.getNodes().forEach(node -> {
                System.out.println(node.getNode().toString() + "\n" + node.getHotThreads());
                assertNotNull(node.getNode());
                assertNotNull(node.getHotThreads());
            });
        }

        {
            final NodesHotThreadsResponse response = client.admin().cluster().prepareNodesHotThreads().setType("wait").setThreads(10)
                    .setTimeout("10s").setInterval(TimeValue.timeValueSeconds(5)).execute().actionGet();
            assertFalse(response.getNodes().isEmpty());
            response.getNodes().forEach(node -> {
                System.out.println(node.getNode().toString() + "\n" + node.getHotThreads());
                assertNotNull(node.getNode());
                assertNotNull(node.getHotThreads());
            });
        }
    }

    @Test
    void test_cluster_allocation_explain() throws Exception {
        final String index = "test_cluster_allocation_explain";
        client.admin().indices().prepareCreate(index)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0)).execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().cluster().prepareAllocationExplain().setIndex(index).setShard(0).setPrimary(true).execute(wrap(res -> {
            assertNotNull(res);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();
    }

    @Test
    void test_search_shards() throws Exception {
        final String index = "test_search_shards";
        client.admin().indices().prepareCreate(index).execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().cluster().prepareSearchShards(index).execute(wrap(res -> {
            assertNotNull(res);
            assertNotNull(res.getGroups());
            assertNotNull(res.getNodes());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsResponse searchShardsResponse =
                    client.admin().cluster().prepareSearchShards(index).execute().actionGet();
            assertNotNull(searchShardsResponse);
            assertNotNull(searchShardsResponse.getGroups());
            assertNotNull(searchShardsResponse.getNodes());
        }
    }

    @Test
    void test_cluster_state() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().cluster().prepareState().execute(wrap(res -> {
            assertNotNull(res);
            assertNotNull(res.getState());
            assertNotNull(res.getState().getClusterName());
            assertEquals(clusterName, res.getState().getClusterName().value());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateResponse clusterStateResponse =
                    client.admin().cluster().prepareState().execute().actionGet();
            assertNotNull(clusterStateResponse);
            assertNotNull(clusterStateResponse.getState());
            assertEquals(clusterName, clusterStateResponse.getState().getClusterName().value());
        }
    }

    @Test
    void test_indices_segments() throws Exception {
        final String index = "test_indices_segments";
        client.admin().indices().prepareCreate(index).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"text\":\"test\"}", XContentType.JSON).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareSegments(index).execute(wrap(res -> {
            assertNotNull(res);
            assertTrue(res.getTotalShards() > 0);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final org.codelibs.fesen.opensearch.action.admin.indices.segments.IndicesSegmentResponse segmentsResponse =
                    client.admin().indices().prepareSegments(index).execute().actionGet();
            assertNotNull(segmentsResponse);
            assertTrue(segmentsResponse.getTotalShards() > 0);
        }
    }

    @Test
    void test_indices_shard_stores() throws Exception {
        final String index = "test_indices_shard_stores";
        client.admin().indices().prepareCreate(index)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0)).execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareShardStores(index).execute(wrap(res -> {
            assertNotNull(res);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresResponse shardStoresResponse =
                    client.admin().indices().prepareShardStores(index).execute().actionGet();
            assertNotNull(shardStoresResponse);
        }
    }

    @Test
    void test_recovery() throws Exception {
        final String index = "test_recovery";
        client.admin().indices().prepareCreate(index).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"text\":\"test\"}", XContentType.JSON).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareRecoveries(index).execute(wrap(res -> {
            assertNotNull(res);
            assertTrue(res.getTotalShards() > 0);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final org.codelibs.fesen.opensearch.action.admin.indices.recovery.RecoveryResponse recoveryResponse =
                    client.admin().indices().prepareRecoveries(index).execute().actionGet();
            assertNotNull(recoveryResponse);
            assertTrue(recoveryResponse.getTotalShards() > 0);
        }
    }

    @Test
    void test_term_vectors() throws Exception {
        final String index = "test_term_vectors";
        final String id = "1";

        client.admin().indices().prepareCreate(index).setMapping("{\"properties\":{\"text\":{\"type\":\"text\",\"term_vector\":\"yes\"}}}")
                .execute().actionGet();
        client.prepareIndex().setIndex(index).setId(id).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"text\":\"this is a test document for term vectors\"}", XContentType.JSON).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        client.prepareTermVectors(index, id).setSelectedFields("text").execute(wrap(res -> {
            assertNotNull(res);
            assertEquals(index, ((org.codelibs.fesen.opensearch.action.termvectors.TermVectorsResponse) res).getIndex());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final org.codelibs.fesen.opensearch.action.termvectors.TermVectorsResponse termVectorsResponse =
                    client.prepareTermVectors(index, id).setSelectedFields("text").execute().actionGet();
            assertNotNull(termVectorsResponse);
            assertEquals(index, termVectorsResponse.getIndex());
            assertEquals(id, termVectorsResponse.getId());
        }
    }

    @Test
    void test_multi_term_vectors() throws Exception {
        final String index = "test_multi_term_vectors";

        client.admin().indices().prepareCreate(index).setMapping("{\"properties\":{\"text\":{\"type\":\"text\",\"term_vector\":\"yes\"}}}")
                .execute().actionGet();

        for (int i = 1; i <= 3; i++) {
            client.prepareIndex().setIndex(index).setId(String.valueOf(i)).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                    .setSource("{\"text\":\"test document " + i + "\"}", XContentType.JSON).execute().actionGet();
        }

        final CountDownLatch latch = new CountDownLatch(1);
        final org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsRequestBuilder mtvBuilder = client.prepareMultiTermVectors();
        mtvBuilder.add(new org.codelibs.fesen.opensearch.action.termvectors.TermVectorsRequest(index, "1").selectedFields("text"));
        mtvBuilder.add(new org.codelibs.fesen.opensearch.action.termvectors.TermVectorsRequest(index, "2").selectedFields("text"));
        mtvBuilder.execute(wrap(res -> {
            assertNotNull(res);
            assertEquals(2, res.getResponses().length);
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsRequestBuilder syncBuilder =
                    client.prepareMultiTermVectors();
            syncBuilder.add(new org.codelibs.fesen.opensearch.action.termvectors.TermVectorsRequest(index, "1").selectedFields("text"));
            syncBuilder.add(new org.codelibs.fesen.opensearch.action.termvectors.TermVectorsRequest(index, "2").selectedFields("text"));
            syncBuilder.add(new org.codelibs.fesen.opensearch.action.termvectors.TermVectorsRequest(index, "3").selectedFields("text"));
            final org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsResponse multiTermVectorsResponse =
                    syncBuilder.execute().actionGet();
            assertNotNull(multiTermVectorsResponse);
            assertEquals(3, multiTermVectorsResponse.getResponses().length);
        }
    }

    @Test
    void test_nodes_info() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().cluster().prepareNodesInfo().execute(wrap(res -> {
            assertNotNull(res);
            assertFalse(res.getNodes().isEmpty());
            latch.countDown();
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final org.codelibs.fesen.opensearch.action.admin.cluster.node.info.NodesInfoResponse nodesInfoResponse =
                    client.admin().cluster().prepareNodesInfo().execute().actionGet();
            assertNotNull(nodesInfoResponse);
            assertFalse(nodesInfoResponse.getNodes().isEmpty());
            nodesInfoResponse.getNodes().forEach(node -> {
                assertNotNull(node.getNode());
                assertNotNull(node.getNode().getName());
            });
        }
    }

    @Test
    void test_simulate_pipeline() throws Exception {
        final String pipelineSource =
                "{\"pipeline\":{\"description\":\"test\",\"processors\":[{\"set\":{\"field\":\"foo\",\"value\":\"bar\"}}]},"
                        + "\"docs\":[{\"_index\":\"index\",\"_id\":\"id\",\"_source\":{\"foo\":\"baz\"}}]}";

        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().cluster().prepareSimulatePipeline(new BytesArray(pipelineSource.getBytes(StandardCharsets.UTF_8)), XContentType.JSON)
                .execute(wrap(res -> {
                    assertNotNull(res);
                    assertNotNull(res.getResults());
                    assertFalse(res.getResults().isEmpty());
                    latch.countDown();
                }, e -> {
                    e.printStackTrace();
                    try {
                        fail();
                    } finally {
                        latch.countDown();
                    }
                }));
        latch.await();

        {
            final org.codelibs.fesen.opensearch.action.ingest.SimulatePipelineResponse simulatePipelineResponse = client.admin().cluster()
                    .prepareSimulatePipeline(new BytesArray(pipelineSource.getBytes(StandardCharsets.UTF_8)), XContentType.JSON).execute()
                    .actionGet();
            assertNotNull(simulatePipelineResponse);
            assertNotNull(simulatePipelineResponse.getResults());
            assertFalse(simulatePipelineResponse.getResults().isEmpty());
        }
    }

    @Test
    void test_crud_index_template() throws Exception {
        final String templateName = "test_template";
        final String indexPattern = "test_template_*";

        // Create index template
        final AcknowledgedResponse putTemplateResponse = client.admin().indices().preparePutTemplate(templateName)
                .setPatterns(java.util.List.of(indexPattern))
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0)).execute().actionGet();
        assertTrue(putTemplateResponse.isAcknowledged());

        // Get index template
        final org.codelibs.fesen.opensearch.action.admin.indices.template.get.GetIndexTemplatesResponse getTemplatesResponse =
                client.admin().indices().prepareGetTemplates(templateName).execute().actionGet();
        assertNotNull(getTemplatesResponse);
        assertFalse(getTemplatesResponse.getIndexTemplates().isEmpty());
        assertEquals(templateName, getTemplatesResponse.getIndexTemplates().get(0).getName());

        // Delete index template
        final AcknowledgedResponse deleteTemplateResponse =
                client.admin().indices().prepareDeleteTemplate(templateName).execute().actionGet();
        assertTrue(deleteTemplateResponse.isAcknowledged());

        // Verify template is deleted
        final org.codelibs.fesen.opensearch.action.admin.indices.template.get.GetIndexTemplatesResponse verifyResponse =
                client.admin().indices().prepareGetTemplates(templateName).execute().actionGet();
        assertTrue(verifyResponse.getIndexTemplates().isEmpty());
    }

    @Test
    void test_search_with_source_filtering() throws Exception {
        final String index = "test_search_source_filter";
        client.prepareIndex().setIndex(index).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"user\":\"user1\",\"text\":\"test\",\"score\":100}", XContentType.JSON).execute().actionGet();

        {
            final SearchResponse searchResponse = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                    .setFetchSource(new String[] { "user", "score" }, null).execute().actionGet();
            assertEquals(1, searchResponse.getHits().getTotalHits().value());
            final SearchHit hit = searchResponse.getHits().getHits()[0];
            assertTrue(hit.getSourceAsMap().containsKey("user"));
            assertTrue(hit.getSourceAsMap().containsKey("score"));
            assertFalse(hit.getSourceAsMap().containsKey("text"));
        }

        {
            final SearchResponse searchResponse = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                    .setFetchSource(null, new String[] { "score" }).execute().actionGet();
            assertEquals(1, searchResponse.getHits().getTotalHits().value());
            final SearchHit hit = searchResponse.getHits().getHits()[0];
            assertTrue(hit.getSourceAsMap().containsKey("user"));
            assertFalse(hit.getSourceAsMap().containsKey("score"));
        }
    }

    @Test
    void test_search_with_term_query() throws Exception {
        final String index = "test_search_term_query";
        client.prepareIndex().setIndex(index).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"status\":\"active\",\"count\":10}", XContentType.JSON).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("2").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"status\":\"inactive\",\"count\":20}", XContentType.JSON).execute().actionGet();

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.termQuery("status", "active")).execute().actionGet();
            assertEquals(1, searchResponse.getHits().getTotalHits().value());
        }

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.rangeQuery("count").gte(15)).execute().actionGet();
            assertEquals(1, searchResponse.getHits().getTotalHits().value());
        }

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.rangeQuery("count").gte(5).lte(25)).execute().actionGet();
            assertEquals(2, searchResponse.getHits().getTotalHits().value());
        }
    }

    @Test
    void test_search_with_bool_query() throws Exception {
        final String index = "test_search_bool_query";
        client.prepareIndex().setIndex(index).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"title\":\"java programming\",\"category\":\"tech\"}", XContentType.JSON).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("2").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"title\":\"python programming\",\"category\":\"tech\"}", XContentType.JSON).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("3").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"title\":\"cooking recipe\",\"category\":\"food\"}", XContentType.JSON).execute().actionGet();

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("category", "tech"))
                            .must(QueryBuilders.matchQuery("title", "java"))).execute().actionGet();
            assertEquals(1, searchResponse.getHits().getTotalHits().value());
        }

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.boolQuery().must(QueryBuilders.matchQuery("category", "tech"))
                            .mustNot(QueryBuilders.matchQuery("title", "java"))).execute().actionGet();
            assertEquals(1, searchResponse.getHits().getTotalHits().value());
        }

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("title", "java"))
                            .should(QueryBuilders.matchQuery("title", "cooking")).minimumShouldMatch(1)).execute().actionGet();
            assertEquals(2, searchResponse.getHits().getTotalHits().value());
        }
    }

    @Test
    void test_search_with_size_and_from() throws Exception {
        final String index = "test_search_size_from";
        for (int i = 1; i <= 5; i++) {
            client.prepareIndex().setIndex(index).setId(String.valueOf(i)).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                    .setSource("{\"num\":" + i + "}", XContentType.JSON).execute().actionGet();
        }

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(2).execute().actionGet();
            assertEquals(5, searchResponse.getHits().getTotalHits().value());
            assertEquals(2, searchResponse.getHits().getHits().length);
        }

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setFrom(3).setSize(10).execute().actionGet();
            assertEquals(5, searchResponse.getHits().getTotalHits().value());
            assertEquals(2, searchResponse.getHits().getHits().length);
        }
    }

    @Test
    void test_search_with_sort() throws Exception {
        final String index = "test_search_sort";
        client.prepareIndex().setIndex(index).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"name\":\"charlie\",\"age\":30}", XContentType.JSON).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("2").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"name\":\"alice\",\"age\":25}", XContentType.JSON).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("3").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"name\":\"bob\",\"age\":35}", XContentType.JSON).execute().actionGet();

        {
            final SearchResponse searchResponse = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                    .addSort("age", org.codelibs.fesen.opensearch.search.sort.SortOrder.ASC).execute().actionGet();
            assertEquals(3, searchResponse.getHits().getTotalHits().value());
            final SearchHit[] hits = searchResponse.getHits().getHits();
            assertEquals(3, hits.length);
            assertEquals("2", hits[0].getId());
            assertEquals("1", hits[1].getId());
            assertEquals("3", hits[2].getId());
        }

        {
            final SearchResponse searchResponse = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                    .addSort("age", org.codelibs.fesen.opensearch.search.sort.SortOrder.DESC).execute().actionGet();
            assertEquals(3, searchResponse.getHits().getTotalHits().value());
            final SearchHit[] hits = searchResponse.getHits().getHits();
            assertEquals("3", hits[0].getId());
            assertEquals("1", hits[1].getId());
            assertEquals("2", hits[2].getId());
        }
    }

    @Test
    void test_bulk_with_mixed_operations() throws Exception {
        final String index = "test_bulk_mixed";

        // First, create some documents
        final BulkRequestBuilder bulkCreate = client.prepareBulk();
        for (int i = 1; i <= 3; i++) {
            bulkCreate.add(
                    client.prepareIndex().setIndex(index).setId(String.valueOf(i)).setSource("{\"value\":" + i + "}", XContentType.JSON));
        }
        final BulkResponse createResponse = bulkCreate.setRefreshPolicy(RefreshPolicy.IMMEDIATE).execute().actionGet();
        assertFalse(createResponse.hasFailures());

        // Mixed bulk: update + delete + index
        final BulkRequestBuilder bulkMixed = client.prepareBulk();
        bulkMixed.add(client.prepareUpdate().setIndex(index).setId("1").setDoc("value", 100));
        bulkMixed.add(client.prepareDelete().setIndex(index).setId("2"));
        bulkMixed.add(client.prepareIndex().setIndex(index).setId("4").setSource("{\"value\":4}", XContentType.JSON));
        final BulkResponse mixedResponse = bulkMixed.setRefreshPolicy(RefreshPolicy.IMMEDIATE).execute().actionGet();
        assertFalse(mixedResponse.hasFailures());
        assertEquals(3, mixedResponse.getItems().length);

        // Verify results
        final SearchResponse searchResponse = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).execute().actionGet();
        assertEquals(3, searchResponse.getHits().getTotalHits().value());

        final GetResponse getResponse1 = client.prepareGet().setIndex(index).setId("1").execute().actionGet();
        assertTrue(getResponse1.isExists());
        assertEquals(100, getResponse1.getSourceAsMap().get("value"));

        final GetResponse getResponse2 = client.prepareGet().setIndex(index).setId("2").execute().actionGet();
        assertFalse(getResponse2.isExists());
    }

    @Test
    void test_cluster_health_with_index() throws Exception {
        final String index = "test_cluster_health_idx";
        client.admin().indices().prepareCreate(index).execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().cluster().prepareHealth(index).execute(wrap(res -> {
            try {
                assertNotNull(res);
                assertEquals(clusterName, res.getClusterName());
                assertTrue(res.getActiveShards() > 0);
                assertTrue(res.getActivePrimaryShards() > 0);
            } finally {
                latch.countDown();
            }
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final ClusterHealthResponse clusterHealthResponse = client.admin().cluster().prepareHealth(index).execute().actionGet();
            assertNotNull(clusterHealthResponse);
            assertEquals(clusterName, clusterHealthResponse.getClusterName());
            assertTrue(clusterHealthResponse.getActiveShards() > 0);
        }
    }

    @Test
    void test_search_with_exists_query() throws Exception {
        final String index = "test_search_exists_query";
        client.prepareIndex().setIndex(index).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"title\":\"test\",\"description\":\"desc\"}", XContentType.JSON).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("2").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"title\":\"test2\"}", XContentType.JSON).execute().actionGet();

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.existsQuery("description")).execute().actionGet();
            assertEquals(1, searchResponse.getHits().getTotalHits().value());
        }
    }

    @Test
    void test_search_with_prefix_query() throws Exception {
        final String index = "test_search_prefix_query";
        client.admin().indices().prepareCreate(index).setMapping("{\"properties\":{\"name\":{\"type\":\"keyword\"}}}").execute()
                .actionGet();
        client.prepareIndex().setIndex(index).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"name\":\"opensearch\"}", XContentType.JSON).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("2").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"name\":\"opentelemetry\"}", XContentType.JSON).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("3").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"name\":\"elasticsearch\"}", XContentType.JSON).execute().actionGet();

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.prefixQuery("name", "open")).execute().actionGet();
            assertEquals(2, searchResponse.getHits().getTotalHits().value());
        }

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.wildcardQuery("name", "*search")).execute().actionGet();
            assertEquals(2, searchResponse.getHits().getTotalHits().value());
        }
    }

    @Test
    void test_search_with_ids_query() throws Exception {
        final String index = "test_search_ids_query";
        for (int i = 1; i <= 5; i++) {
            client.prepareIndex().setIndex(index).setId(String.valueOf(i)).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                    .setSource("{\"num\":" + i + "}", XContentType.JSON).execute().actionGet();
        }

        {
            final SearchResponse searchResponse =
                    client.prepareSearch(index).setQuery(QueryBuilders.idsQuery().addIds("1", "3", "5")).execute().actionGet();
            assertEquals(3, searchResponse.getHits().getTotalHits().value());
        }
    }

    @Test
    void test_multi_get_with_source_filtering() throws Exception {
        final String index = "test_mget_source_filter";
        client.prepareIndex().setIndex(index).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"user\":\"user1\",\"text\":\"test\",\"score\":100}", XContentType.JSON).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("2").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"user\":\"user2\",\"text\":\"test2\",\"score\":200}", XContentType.JSON).execute().actionGet();

        {
            final MultiGetRequestBuilder mgetBuilder = client.prepareMultiGet();
            mgetBuilder.add(new MultiGetRequest.Item(index, "1").fetchSourceContext(
                    new org.codelibs.fesen.opensearch.search.fetch.subphase.FetchSourceContext(true, new String[] { "user" }, null)));
            mgetBuilder.add(new MultiGetRequest.Item(index, "2").fetchSourceContext(
                    new org.codelibs.fesen.opensearch.search.fetch.subphase.FetchSourceContext(true, new String[] { "score" }, null)));
            final MultiGetResponse multiGetResponse = mgetBuilder.execute().actionGet();
            assertEquals(2, multiGetResponse.getResponses().length);
            assertTrue(multiGetResponse.getResponses()[0].getResponse().isExists());
            assertTrue(multiGetResponse.getResponses()[1].getResponse().isExists());
        }
    }

    @Test
    void test_indicesStats_sync() throws Exception {
        final String index = "test_indices_stats_sync";

        client.admin().indices().prepareCreate(index).execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        {
            final org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsResponse response =
                    client.admin().indices().prepareStats(index).execute().actionGet();
            assertNotNull(response);
            assertTrue(response.getTotalShards() > 0);
            assertTrue(response.getSuccessfulShards() >= 0);
        }
    }

    @Test
    void test_clusterStats_sync() throws Exception {
        {
            final org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsResponse response =
                    client.admin().cluster().prepareClusterStats().execute().actionGet();
            assertNotNull(response);
            assertNotNull(response.getClusterName());
            assertEquals(clusterName, response.getClusterName().value());
            assertNotNull(response.getClusterUUID());
            assertFalse(response.getClusterUUID().isEmpty());
            assertTrue(response.getTimestamp() > 0);
        }
    }

    @Test
    void test_info() throws Exception {
        {
            final MainResponse mainResponse = client.execute(MainAction.INSTANCE, new MainRequest()).actionGet();
            assertEquals(clusterName, mainResponse.getClusterName().value());
        }
    }

    @Test
    void test_clusterStats() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().cluster().prepareClusterStats().execute(wrap(response -> {
            logger.info("ClusterStats response received");
            assertNotNull(response);
            assertNotNull(response.getClusterName());
            assertEquals(clusterName, response.getClusterName().value());
            assertNotNull(response.getClusterUUID());
            assertFalse(response.getClusterUUID().isEmpty());
            assertTrue(response.getTimestamp() > 0);
            logger.info("ClusterStats - clusterName: " + response.getClusterName().value() + ", clusterUUID: " + response.getClusterUUID()
                    + ", timestamp: " + response.getTimestamp());
            latch.countDown();
        }, e -> {
            logger.severe("ClusterStats failed: " + e.getMessage());
            e.printStackTrace();
            fail();
        }));
        latch.await();
    }

    @Test
    void test_clusterStats_withNodeFilter() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        // Test with specific node filter (using _local to get local node stats)
        client.admin().cluster().prepareClusterStats().setNodesIds("_local").execute(wrap(response -> {
            logger.info("ClusterStats with node filter response received");
            assertNotNull(response);
            assertNotNull(response.getClusterName());
            latch.countDown();
        }, e -> {
            logger.severe("ClusterStats with node filter failed: " + e.getMessage());
            e.printStackTrace();
            fail();
        }));
        latch.await();
    }

    @Test
    void test_indicesStats() throws Exception {
        final String index = "test_indices_stats";

        // Create index first
        final CreateIndexResponse createIndexResponse = client.admin().indices().prepareCreate(index).execute().actionGet();
        assertTrue(createIndexResponse.isAcknowledged());

        // Wait for index to be ready
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareStats(index).execute(wrap(response -> {
            logger.info("IndicesStats response received");
            assertNotNull(response);
            assertTrue(response.getTotalShards() > 0);
            assertTrue(response.getSuccessfulShards() >= 0);
            assertTrue(response.getFailedShards() >= 0);
            logger.info("IndicesStats - totalShards: " + response.getTotalShards() + ", successfulShards: " + response.getSuccessfulShards()
                    + ", failedShards: " + response.getFailedShards());
            latch.countDown();
        }, e -> {
            logger.severe("IndicesStats failed: " + e.getMessage());
            e.printStackTrace();
            fail();
        }));
        latch.await();

        // Cleanup
        client.admin().indices().prepareDelete(index).execute().actionGet();
    }

    @Test
    void test_indicesStats_allIndices() throws Exception {
        // Test stats for all indices
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareStats().execute(wrap(response -> {
            logger.info("IndicesStats (all) response received");
            assertNotNull(response);
            // In a cluster there should be at least some shards
            assertTrue(response.getTotalShards() >= 0);
            logger.info("IndicesStats (all) - totalShards: " + response.getTotalShards());
            latch.countDown();
        }, e -> {
            logger.severe("IndicesStats (all) failed: " + e.getMessage());
            e.printStackTrace();
            fail();
        }));
        latch.await();
    }

    @Test
    void test_indicesStats_withDocuments() throws Exception {
        final String index = "test_indices_stats_docs";

        // Create index
        final CreateIndexResponse createIndexResponse = client.admin().indices().prepareCreate(index).execute().actionGet();
        assertTrue(createIndexResponse.isAcknowledged());

        // Index some documents
        for (int i = 0; i < 5; i++) {
            client.prepareIndex().setIndex(index).setId(String.valueOf(i))
                    .setSource("{\"message\": \"test document " + i + "\"}", XContentType.JSON).setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                    .execute().actionGet();
        }

        // Wait for refresh
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareStats(index).execute(wrap(response -> {
            logger.info("IndicesStats with documents response received");
            assertNotNull(response);
            assertTrue(response.getTotalShards() > 0);
            assertTrue(response.getSuccessfulShards() > 0);
            logger.info("IndicesStats with docs - totalShards: " + response.getTotalShards() + ", successfulShards: "
                    + response.getSuccessfulShards());
            latch.countDown();
        }, e -> {
            logger.severe("IndicesStats with documents failed: " + e.getMessage());
            e.printStackTrace();
            fail();
        }));
        latch.await();

        // Cleanup
        client.admin().indices().prepareDelete(index).execute().actionGet();
    }

    @Test
    void test_dataStreamsStats() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        client.execute(org.codelibs.fesen.opensearch.action.admin.indices.datastream.DataStreamsStatsAction.INSTANCE,
                new org.codelibs.fesen.opensearch.action.admin.indices.datastream.DataStreamsStatsAction.Request(), wrap(response -> {
                    logger.info("DataStreamsStats response received");
                    assertNotNull(response);
                    // Even with no data streams, these values should be valid
                    assertTrue(response.getTotalShards() >= 0);
                    assertTrue(response.getSuccessfulShards() >= 0);
                    assertTrue(response.getFailedShards() >= 0);
                    assertTrue(response.getDataStreamCount() >= 0);
                    assertTrue(response.getBackingIndices() >= 0);
                    assertNotNull(response.getTotalStoreSize());
                    logger.info("DataStreamsStats - totalShards: " + response.getTotalShards() + ", dataStreamCount: "
                            + response.getDataStreamCount() + ", backingIndices: " + response.getBackingIndices() + ", totalStoreSize: "
                            + response.getTotalStoreSize());
                    latch.countDown();
                }, e -> {
                    logger.severe("DataStreamsStats failed: " + e.getMessage());
                    e.printStackTrace();
                    fail();
                }));
        latch.await();
    }

    @Test
    void test_remoteStoreStats() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        client.execute(org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsAction.INSTANCE,
                new org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsRequest(), wrap(response -> {
                    logger.info("RemoteStoreStats response received");
                    assertNotNull(response);
                    // Verify basic response structure
                    assertTrue(response.getTotalShards() >= 0);
                    assertTrue(response.getSuccessfulShards() >= 0);
                    assertTrue(response.getFailedShards() >= 0);
                    logger.info("RemoteStoreStats - totalShards: " + response.getTotalShards() + ", successfulShards: "
                            + response.getSuccessfulShards() + ", failedShards: " + response.getFailedShards());
                    latch.countDown();
                }, e -> {
                    logger.severe("RemoteStoreStats failed: " + e.getMessage());
                    e.printStackTrace();
                    fail();
                }));
        latch.await();
    }

    @Test
    void test_remoteStoreStats_withIndex() throws Exception {
        final String index = "test_remote_store_stats";

        // Create index first
        final CreateIndexResponse createIndexResponse = client.admin().indices().prepareCreate(index).execute().actionGet();
        assertTrue(createIndexResponse.isAcknowledged());

        // Wait for index to be ready
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsRequest request =
                new org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsRequest();
        request.indices(index);
        client.execute(org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsAction.INSTANCE, request,
                wrap(response -> {
                    logger.info("RemoteStoreStats with index response received");
                    assertNotNull(response);
                    assertTrue(response.getTotalShards() >= 0);
                    logger.info("RemoteStoreStats with index - totalShards: " + response.getTotalShards());
                    latch.countDown();
                }, e -> {
                    logger.severe("RemoteStoreStats with index failed: " + e.getMessage());
                    e.printStackTrace();
                    fail();
                }));
        latch.await();

        // Cleanup
        client.admin().indices().prepareDelete(index).execute().actionGet();
    }

    @Test
    void test_segmentReplicationStats() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        client.execute(org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsAction.INSTANCE,
                new org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsRequest(), wrap(response -> {
                    logger.info("SegmentReplicationStats response received");
                    assertNotNull(response);
                    // Verify basic response structure
                    assertTrue(response.getTotalShards() >= 0);
                    assertTrue(response.getSuccessfulShards() >= 0);
                    assertTrue(response.getFailedShards() >= 0);
                    logger.info("SegmentReplicationStats - totalShards: " + response.getTotalShards() + ", successfulShards: "
                            + response.getSuccessfulShards() + ", failedShards: " + response.getFailedShards());
                    latch.countDown();
                }, e -> {
                    logger.severe("SegmentReplicationStats failed: " + e.getMessage());
                    e.printStackTrace();
                    fail();
                }));
        latch.await();
    }

    @Test
    void test_segmentReplicationStats_withOptions() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsRequest request =
                new org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsRequest();
        request.detailed(true);
        request.activeOnly(false);
        client.execute(org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsAction.INSTANCE, request,
                wrap(response -> {
                    logger.info("SegmentReplicationStats with options response received");
                    assertNotNull(response);
                    assertTrue(response.getTotalShards() >= 0);
                    logger.info("SegmentReplicationStats with options - totalShards: " + response.getTotalShards());
                    latch.countDown();
                }, e -> {
                    logger.severe("SegmentReplicationStats with options failed: " + e.getMessage());
                    e.printStackTrace();
                    fail();
                }));
        latch.await();
    }

    @Test
    void test_wlmStats() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        client.execute(org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsAction.INSTANCE,
                new org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsRequest(), wrap(response -> {
                    logger.info("WlmStats response received");
                    assertNotNull(response);
                    assertNotNull(response.getClusterName());
                    logger.info("WlmStats - clusterName: " + response.getClusterName().value());
                    latch.countDown();
                }, e -> {
                    logger.severe("WlmStats failed: " + e.getMessage());
                    e.printStackTrace();
                    fail();
                }));
        latch.await();
    }

    @Test
    void test_wlmStats_withNodeFilter() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        // Use constructor to specify node filter
        org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsRequest request =
                new org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsRequest(new String[] { "_local" },
                        java.util.Collections.emptySet(), false);
        client.execute(org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsAction.INSTANCE, request, wrap(response -> {
            logger.info("WlmStats with node filter response received");
            assertNotNull(response);
            assertNotNull(response.getClusterName());
            logger.info("WlmStats with node filter - clusterName: " + response.getClusterName().value());
            latch.countDown();
        }, e -> {
            logger.severe("WlmStats with node filter failed: " + e.getMessage());
            e.printStackTrace();
            fail();
        }));
        latch.await();
    }

    @Test
    void test_request_options() {
        RequestOptionsChecks.check(client);
    }

    @Test
    void test_reindex() throws Exception {
        final String srcIndex = "test_reindex_src";
        final String destIndex = "test_reindex_dest";
        final BulkRequestBuilder bulkRequestBuilder = client.prepareBulk();
        for (int i = 1; i <= 3; i++) {
            bulkRequestBuilder.add(client.prepareIndex().setIndex(srcIndex).setId(String.valueOf(i)).setSource("{\"value\":" + i + "}",
                    XContentType.JSON));
        }
        bulkRequestBuilder.execute().actionGet();
        client.admin().indices().prepareRefresh(srcIndex).execute().actionGet();

        final org.codelibs.fesen.opensearch.index.reindex.ReindexRequest reindexRequest =
                new org.codelibs.fesen.opensearch.index.reindex.ReindexRequest();
        reindexRequest.setSourceIndices(srcIndex);
        reindexRequest.setDestIndex(destIndex);
        reindexRequest.setRefresh(true);
        final org.codelibs.fesen.opensearch.index.reindex.BulkByScrollResponse response =
                client.execute(org.codelibs.fesen.opensearch.index.reindex.ReindexAction.INSTANCE, reindexRequest).actionGet();
        assertEquals(3L, response.getTotal());
        assertEquals(3L, response.getCreated());
        assertEquals(0, response.getBulkFailures().size());

        client.admin().indices().prepareRefresh(destIndex).execute().actionGet();
        final SearchResponse searchResponse = client.prepareSearch(destIndex).setQuery(QueryBuilders.matchAllQuery()).execute().actionGet();
        assertEquals(3L, searchResponse.getHits().getTotalHits().value());
    }

    @Test
    void test_resize() throws Exception {
        final String srcIndex = "test_resize_src";
        final String targetIndex = "test_resize_clone";
        try {
            final BulkRequestBuilder bulkRequestBuilder = client.prepareBulk();
            for (int i = 1; i <= 3; i++) {
                bulkRequestBuilder.add(client.prepareIndex().setIndex(srcIndex).setId(String.valueOf(i)).setSource("{\"value\":" + i + "}",
                        XContentType.JSON));
            }
            bulkRequestBuilder.execute().actionGet();
            client.admin().indices().prepareRefresh(srcIndex).execute().actionGet();

            // _clone requires the source index to be write-blocked.
            final AcknowledgedResponse blockResponse = client.admin().indices().prepareUpdateSettings(srcIndex)
                    .setSettings(Settings.builder().put("index.blocks.write", true)).execute().actionGet();
            assertTrue(blockResponse.isAcknowledged());

            final org.codelibs.fesen.opensearch.action.admin.indices.shrink.ResizeRequest request =
                    new org.codelibs.fesen.opensearch.action.admin.indices.shrink.ResizeRequest(targetIndex, srcIndex);
            request.setResizeType(org.codelibs.fesen.opensearch.action.admin.indices.shrink.ResizeType.CLONE);
            final org.codelibs.fesen.opensearch.action.admin.indices.shrink.ResizeResponse response =
                    client.execute(org.codelibs.fesen.opensearch.action.admin.indices.shrink.ResizeAction.INSTANCE, request).actionGet();
            assertTrue(response.isAcknowledged());
            assertEquals(targetIndex, response.index());

            client.admin().indices().prepareRefresh(targetIndex).execute().actionGet();
            final SearchResponse searchResponse =
                    client.prepareSearch(targetIndex).setQuery(QueryBuilders.matchAllQuery()).execute().actionGet();
            assertEquals(3L, searchResponse.getHits().getTotalHits().value());
        } finally {
            // Regression isolation: delete each index independently so a missing one
            // (e.g. a clone that failed before the target was created) cannot skip the other.
            try {
                client.admin().indices().prepareDelete(srcIndex).execute().actionGet();
            } catch (final Exception e) {
                logger.fine("Cleanup ignored: " + e.getLocalizedMessage());
            }
            try {
                client.admin().indices().prepareDelete(targetIndex).execute().actionGet();
            } catch (final Exception e) {
                logger.fine("Cleanup ignored: " + e.getLocalizedMessage());
            }
        }
    }

    @Test
    void test_update_by_query() throws Exception {
        final String index = "test_update_by_query";
        final BulkRequestBuilder bulkRequestBuilder = client.prepareBulk();
        for (int i = 1; i <= 3; i++) {
            bulkRequestBuilder.add(client.prepareIndex().setIndex(index).setId(String.valueOf(i))
                    .setSource("{\"value\":" + i + ",\"status\":\"new\"}", XContentType.JSON));
        }
        bulkRequestBuilder.execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryRequest request =
                new org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryRequest(index);
        request.setQuery(QueryBuilders.matchAllQuery());
        request.setScript(new org.codelibs.fesen.opensearch.script.Script("ctx._source.status = 'updated'"));
        request.setConflicts("proceed");
        request.setRefresh(true);
        final org.codelibs.fesen.opensearch.index.reindex.BulkByScrollResponse response =
                client.execute(org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryAction.INSTANCE, request).actionGet();
        assertEquals(3L, response.getTotal());
        assertEquals(3L, response.getUpdated());
        assertEquals(0, response.getBulkFailures().size());

        final SearchResponse searchResponse =
                client.prepareSearch(index).setQuery(QueryBuilders.matchQuery("status", "updated")).execute().actionGet();
        assertEquals(3L, searchResponse.getHits().getTotalHits().value());
    }

    @Test
    void test_delete_by_query() throws Exception {
        final String index = "test_delete_by_query";
        final BulkRequestBuilder bulkRequestBuilder = client.prepareBulk();
        for (int i = 1; i <= 5; i++) {
            final String group = i <= 2 ? "a" : "b";
            bulkRequestBuilder.add(client.prepareIndex().setIndex(index).setId(String.valueOf(i))
                    .setSource("{\"value\":" + i + ",\"group\":\"" + group + "\"}", XContentType.JSON));
        }
        bulkRequestBuilder.execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryRequest request =
                new org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryRequest(index);
        request.setQuery(QueryBuilders.matchQuery("group", "a"));
        request.setConflicts("proceed");
        request.setRefresh(true);
        final org.codelibs.fesen.opensearch.index.reindex.BulkByScrollResponse response =
                client.execute(org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryAction.INSTANCE, request).actionGet();
        assertEquals(2L, response.getDeleted());
        assertEquals(0, response.getBulkFailures().size());

        final SearchResponse searchResponse = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).execute().actionGet();
        assertEquals(3L, searchResponse.getHits().getTotalHits().value());
    }

    @Test
    void test_resolve_index() throws Exception {
        final String index = "test_resolve_index";
        final String alias = "test_resolve_index_alias";
        client.admin().indices().prepareCreate(index).addAlias(new Alias(alias)).execute().actionGet();

        final org.codelibs.fesen.opensearch.action.admin.indices.resolve.ResolveIndexAction.Request request =
                new org.codelibs.fesen.opensearch.action.admin.indices.resolve.ResolveIndexAction.Request(
                        new String[] { "test_resolve_index*" });
        final org.codelibs.fesen.opensearch.action.admin.indices.resolve.ResolveIndexAction.Response response =
                client.execute(org.codelibs.fesen.opensearch.action.admin.indices.resolve.ResolveIndexAction.INSTANCE, request).actionGet();
        assertTrue(response.getIndices().stream().anyMatch(i -> index.equals(i.getName())));
        assertTrue(response.getAliases().stream().anyMatch(a -> alias.equals(a.getName())));
    }

    @Test
    void test_pit_lifecycle() throws Exception {
        final String index = "test_pit_lifecycle";
        final BulkRequestBuilder bulkRequestBuilder = client.prepareBulk();
        for (int i = 1; i <= 3; i++) {
            bulkRequestBuilder.add(
                    client.prepareIndex().setIndex(index).setId(String.valueOf(i)).setSource("{\"value\":" + i + "}", XContentType.JSON));
        }
        bulkRequestBuilder.execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final org.codelibs.fesen.opensearch.action.search.CreatePitRequest createPitRequest =
                new org.codelibs.fesen.opensearch.action.search.CreatePitRequest(TimeValue.timeValueMinutes(1), true, index);
        final org.codelibs.fesen.opensearch.action.search.CreatePitResponse createPitResponse =
                client.execute(org.codelibs.fesen.opensearch.action.search.CreatePitAction.INSTANCE, createPitRequest).actionGet();
        final String pitId = createPitResponse.getId();
        assertNotNull(pitId);
        assertFalse(pitId.isEmpty());

        // PIT-backed search must read the 3 documents captured by the point in time.
        final SearchResponse pitSearchResponse = client.prepareSearch().setPointInTime(new PointInTimeBuilder(pitId))
                .setQuery(QueryBuilders.matchAllQuery()).setSize(10).execute().actionGet();
        assertEquals(3L, pitSearchResponse.getHits().getTotalHits().value());

        final org.codelibs.fesen.opensearch.action.search.GetAllPitNodesResponse getAllPitsResponse =
                client.execute(org.codelibs.fesen.opensearch.action.search.GetAllPitsAction.INSTANCE,
                        new org.codelibs.fesen.opensearch.action.search.GetAllPitNodesRequest()).actionGet();
        assertTrue(getAllPitsResponse.getPitInfos().stream().anyMatch(p -> pitId.equals(p.getPitId())));

        final org.codelibs.fesen.opensearch.action.search.DeletePitResponse deletePitResponse =
                client.execute(org.codelibs.fesen.opensearch.action.search.DeletePitAction.INSTANCE,
                        new org.codelibs.fesen.opensearch.action.search.DeletePitRequest(pitId)).actionGet();
        assertTrue(deletePitResponse.getDeletePitResults().stream()
                .allMatch(org.codelibs.fesen.opensearch.action.search.DeletePitInfo::isSuccessful));
    }

    @Test
    void test_pit_delete_all() throws Exception {
        final String index = "test_pit_delete_all";
        final BulkRequestBuilder bulkRequestBuilder = client.prepareBulk();
        for (int i = 1; i <= 2; i++) {
            bulkRequestBuilder.add(
                    client.prepareIndex().setIndex(index).setId(String.valueOf(i)).setSource("{\"value\":" + i + "}", XContentType.JSON));
        }
        bulkRequestBuilder.execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final org.codelibs.fesen.opensearch.action.search.CreatePitRequest createPitRequest =
                new org.codelibs.fesen.opensearch.action.search.CreatePitRequest(TimeValue.timeValueMinutes(1), true, index);
        final org.codelibs.fesen.opensearch.action.search.CreatePitResponse createPitResponse =
                client.execute(org.codelibs.fesen.opensearch.action.search.CreatePitAction.INSTANCE, createPitRequest).actionGet();
        assertNotNull(createPitResponse.getId());

        final org.codelibs.fesen.opensearch.action.search.DeletePitResponse deletePitResponse =
                client.execute(org.codelibs.fesen.opensearch.action.search.DeletePitAction.INSTANCE,
                        new org.codelibs.fesen.opensearch.action.search.DeletePitRequest("_all")).actionGet();
        assertTrue(deletePitResponse.getDeletePitResults().stream()
                .allMatch(org.codelibs.fesen.opensearch.action.search.DeletePitInfo::isSuccessful));

        final org.codelibs.fesen.opensearch.action.search.GetAllPitNodesResponse getAllPitsResponse =
                client.execute(org.codelibs.fesen.opensearch.action.search.GetAllPitsAction.INSTANCE,
                        new org.codelibs.fesen.opensearch.action.search.GetAllPitNodesRequest()).actionGet();
        assertTrue(getAllPitsResponse.getPitInfos().isEmpty());
    }

    @Test
    void test_pit_search_after_pagination() throws Exception {
        final String index = "test_pit_search_after";
        // Three shards on purpose: a _shard_doc sort value encodes (shardIndex << 32) | docId, so
        // only a multi-shard index produces values above Integer.MAX_VALUE. With a single shard the
        // values stay small and the JSON round trip of the sort value would go untested for longs.
        client.admin().indices().prepareCreate(index)
                .setSettings("{\"index\":{\"number_of_shards\":3,\"number_of_replicas\":0}}", XContentType.JSON).execute().actionGet();
        final int total = 25;
        final BulkRequestBuilder bulkRequestBuilder = client.prepareBulk();
        for (int i = 1; i <= total; i++) {
            bulkRequestBuilder.add(
                    client.prepareIndex().setIndex(index).setId(String.valueOf(i)).setSource("{\"value\":" + i + "}", XContentType.JSON));
        }
        bulkRequestBuilder.execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final org.codelibs.fesen.opensearch.action.search.CreatePitRequest createPitRequest =
                new org.codelibs.fesen.opensearch.action.search.CreatePitRequest(TimeValue.timeValueMinutes(1), true, index);
        final String pitId =
                client.execute(org.codelibs.fesen.opensearch.action.search.CreatePitAction.INSTANCE, createPitRequest).actionGet().getId();
        assertNotNull(pitId);

        final int pageSize = 7;
        final java.util.List<String> collected = new java.util.ArrayList<>();
        boolean sawValueAboveIntRange = false;
        try {
            Object[] searchAfter = null;
            while (true) {
                final SearchRequestBuilder builder =
                        client.prepareSearch().setPointInTime(new PointInTimeBuilder(pitId).setKeepAlive(TimeValue.timeValueMinutes(1)))
                                .setQuery(QueryBuilders.matchAllQuery()).setSize(pageSize)
                                .addSort(org.codelibs.fesen.opensearch.search.sort.SortBuilders.shardDocSort());
                if (searchAfter != null) {
                    builder.searchAfter(searchAfter);
                }
                final SearchResponse response = builder.execute().actionGet();
                final SearchHit[] hits = response.getHits().getHits();
                if (hits.length == 0) {
                    break;
                }
                for (final SearchHit hit : hits) {
                    collected.add(hit.getId());
                }
                searchAfter = hits[hits.length - 1].getSortValues();
                assertNotNull(searchAfter);
                assertEquals(1, searchAfter.length);
                // The sort value arrives as a JSON number, so it is an Integer while it fits and a
                // Long once the shard index pushes it past Integer.MAX_VALUE. Both must be accepted
                // by search_after, which is what the next iteration exercises.
                assertTrue(searchAfter[0] instanceof Number, "unexpected sort value type: " + searchAfter[0].getClass());
                if (((Number) searchAfter[0]).longValue() > Integer.MAX_VALUE) {
                    sawValueAboveIntRange = true;
                }
            }
        } finally {
            client.execute(org.codelibs.fesen.opensearch.action.search.DeletePitAction.INSTANCE,
                    new org.codelibs.fesen.opensearch.action.search.DeletePitRequest(pitId)).actionGet();
        }

        // Every document is seen exactly once across the pages.
        assertEquals(total, collected.size());
        assertEquals(total, new java.util.HashSet<>(collected).size());
        // Shards 1 and 2 encode their doc ids above the int range, so the long path was covered.
        assertTrue(sawValueAboveIntRange, "no _shard_doc sort value exceeded Integer.MAX_VALUE; the long round trip was not covered");
    }

    @Test
    void test_pit_search_after_sort_value_round_trip() throws Exception {
        final String index = "test_pit_sort_round_trip";
        client.admin().indices().prepareCreate(index)
                .setSettings("{\"index\":{\"number_of_shards\":3,\"number_of_replicas\":0}}", XContentType.JSON).execute().actionGet();
        final BulkRequestBuilder bulkRequestBuilder = client.prepareBulk();
        for (int i = 1; i <= 5; i++) {
            bulkRequestBuilder.add(
                    client.prepareIndex().setIndex(index).setId(String.valueOf(i)).setSource("{\"value\":" + i + "}", XContentType.JSON));
        }
        bulkRequestBuilder.execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        final String pitId = client
                .execute(org.codelibs.fesen.opensearch.action.search.CreatePitAction.INSTANCE,
                        new org.codelibs.fesen.opensearch.action.search.CreatePitRequest(TimeValue.timeValueMinutes(1), true, index))
                .actionGet().getId();
        try {
            // A field sort plus the _shard_doc tiebreaker: both sort values must survive the JSON
            // round trip well enough to be fed back into search_after.
            final SearchResponse first =
                    client.prepareSearch().setPointInTime(new PointInTimeBuilder(pitId).setKeepAlive(TimeValue.timeValueMinutes(1)))
                            .setQuery(QueryBuilders.matchAllQuery()).setSize(2)
                            .addSort(org.codelibs.fesen.opensearch.search.sort.SortBuilders.fieldSort("value"))
                            .addSort(org.codelibs.fesen.opensearch.search.sort.SortBuilders.shardDocSort()).execute().actionGet();
            final SearchHit[] firstHits = first.getHits().getHits();
            assertEquals(2, firstHits.length);
            assertEquals("1", firstHits[0].getId());
            assertEquals("2", firstHits[1].getId());

            final Object[] sortValues = firstHits[1].getSortValues();
            assertEquals(2, sortValues.length);

            final SearchResponse second =
                    client.prepareSearch().setPointInTime(new PointInTimeBuilder(pitId).setKeepAlive(TimeValue.timeValueMinutes(1)))
                            .setQuery(QueryBuilders.matchAllQuery()).setSize(2)
                            .addSort(org.codelibs.fesen.opensearch.search.sort.SortBuilders.fieldSort("value"))
                            .addSort(org.codelibs.fesen.opensearch.search.sort.SortBuilders.shardDocSort()).searchAfter(sortValues)
                            .execute().actionGet();
            final SearchHit[] secondHits = second.getHits().getHits();
            assertEquals(2, secondHits.length);
            assertEquals("3", secondHits[0].getId());
            assertEquals("4", secondHits[1].getId());
        } finally {
            client.execute(org.codelibs.fesen.opensearch.action.search.DeletePitAction.INSTANCE,
                    new org.codelibs.fesen.opensearch.action.search.DeletePitRequest(pitId)).actionGet();
        }
    }

    @Test
    void test_list_tasks() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().cluster().prepareListTasks().execute(wrap(res -> {
            try {
                assertNotNull(res);
                assertNotNull(res.getTasks());
            } finally {
                latch.countDown();
            }
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final ListTasksResponse listTasksResponse = client.admin().cluster().prepareListTasks().execute().actionGet();
            assertNotNull(listTasksResponse);
            assertNotNull(listTasksResponse.getTasks());
        }
    }

    @Test
    void test_nodes_usage() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().cluster().prepareNodesUsage().execute(wrap(res -> {
            try {
                assertNotNull(res);
                assertNotNull(res.getNodes());
                assertNotNull(res.getNodesMap());
            } finally {
                latch.countDown();
            }
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final NodesUsageResponse nodesUsageResponse = client.admin().cluster().prepareNodesUsage().execute().actionGet();
            assertNotNull(nodesUsageResponse);
            assertNotNull(nodesUsageResponse.getNodes());
            assertNotNull(nodesUsageResponse.getNodesMap());
        }
    }

    @Test
    void test_cancel_tasks() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().cluster().prepareCancelTasks().execute(wrap(res -> {
            try {
                assertNotNull(res);
            } finally {
                latch.countDown();
            }
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final CancelTasksResponse cancelTasksResponse = client.admin().cluster().prepareCancelTasks().execute().actionGet();
            assertNotNull(cancelTasksResponse);
        }
    }

    @Test
    void test_remote_info() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1);
        client.execute(RemoteInfoAction.INSTANCE, new RemoteInfoRequest(), wrap(res -> {
            try {
                assertNotNull(res);
                assertNotNull(res.getInfos());
            } finally {
                latch.countDown();
            }
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final RemoteInfoResponse remoteInfoResponse = client.execute(RemoteInfoAction.INSTANCE, new RemoteInfoRequest()).actionGet();
            assertNotNull(remoteInfoResponse);
            assertNotNull(remoteInfoResponse.getInfos());
        }
    }

    @Test
    void test_get_task() throws Exception {
        // Find a currently running task to look up. A standalone node always reports at least
        // the list-tasks call that is running while the response is being built.
        final ListTasksResponse listTasksResponse = client.admin().cluster().prepareListTasks().execute().actionGet();
        assertNotNull(listTasksResponse);
        assertNotNull(listTasksResponse.getTasks());
        if (listTasksResponse.getTasks().isEmpty()) {
            // Nothing to look up; the list-tasks smoke assertions above are sufficient.
            return;
        }

        final TaskInfo taskInfo = listTasksResponse.getTasks().get(0);
        final TaskId taskId = taskInfo.getTaskId();
        try {
            final GetTaskResponse getTaskResponse = client.admin().cluster().prepareGetTask(taskId).execute().actionGet();
            // The task may still be running; if it is found the response must expose it.
            assertNotNull(getTaskResponse);
            assertNotNull(getTaskResponse.getTask());
        } catch (final OpenSearchException e) {
            // The task completed and was removed between listing and lookup (typically a 404
            // resource_not_found_exception). This is expected and acceptable, not a failure.
            assertNotNull(e);
        }
    }

    @Test
    void test_delete_task() throws Exception {
        // A task started with wait_for_completion=false leaves its result in the .tasks index, which
        // is the only thing the delete task API removes.
        final String srcIndex = "test_delete_task_src";
        client.admin().indices().prepareCreate(srcIndex).execute().actionGet();
        client.prepareIndex().setIndex(srcIndex).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"text\":\"test\"}", XContentType.JSON).execute().actionGet();

        final String url = "http://" + server.getHost() + ":" + server.getFirstMappedPort();
        final String started;
        try (CurlResponse response = Curl.post(url + "/_reindex?wait_for_completion=false").header("Content-Type", "application/json")
                .body("{\"source\":{\"index\":\"" + srcIndex + "\"},\"dest\":{\"index\":\"test_delete_task_dest\"}}").execute()) {
            started = response.getContentAsString();
        }
        final java.util.regex.Matcher matcher = java.util.regex.Pattern.compile("\"task\"\\s*:\\s*\"([^\"]+)\"").matcher(started);
        assertTrue(matcher.find(), started);
        final TaskId taskId = new TaskId(matcher.group(1));

        // Wait for the task to finish so that its result is stored.
        boolean completed = false;
        for (int i = 0; i < 50 && !completed; i++) {
            completed =
                    client.admin().cluster().prepareGetTask(taskId).execute().actionGet().getTask().getResponseAsMap().isEmpty() == false;
            if (!completed) {
                Thread.sleep(200L);
            }
        }
        assertTrue(completed);

        assertTrue(client.admin().cluster().prepareDeleteTask(taskId.toString()).execute().actionGet().isAcknowledged());

        // The stored result is gone.
        assertThrows(OpenSearchException.class, () -> client.admin().cluster().prepareGetTask(taskId).execute().actionGet());
    }

    @Test
    void test_upgrade_status() throws Exception {
        final String index = "test_upgrade_status";
        client.admin().indices().prepareCreate(index).execute().actionGet();
        client.prepareIndex().setIndex(index).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"text\":\"test\"}", XContentType.JSON).execute().actionGet();

        final CountDownLatch latch = new CountDownLatch(1);
        client.admin().indices().prepareUpgradeStatus(index).execute(wrap(res -> {
            try {
                assertNotNull(res);
                assertNotNull(res.getIndices());
            } finally {
                latch.countDown();
            }
        }, e -> {
            e.printStackTrace();
            try {
                fail();
            } finally {
                latch.countDown();
            }
        }));
        latch.await();

        {
            final UpgradeStatusResponse upgradeStatusResponse = client.admin().indices().prepareUpgradeStatus(index).execute().actionGet();
            assertNotNull(upgradeStatusResponse);
            assertNotNull(upgradeStatusResponse.getIndices());
            // A document was indexed, so the reconstructed per-index aggregates must be non-empty.
            assertTrue(upgradeStatusResponse.getTotalBytes() > 0);
            assertTrue(upgradeStatusResponse.getIndices().containsKey(index));
        }
    }

    @Test
    void test_crud_snapshot_repository() throws Exception {
        final String repository = "test_crud_snapshot_repository";
        try {
            // Register an fs repository (location must be under the container's path.repo).
            final AcknowledgedResponse putResponse = client.admin().cluster().preparePutRepository(repository).setType("fs")
                    .setSettings(Settings.builder().put("location", "/tmp/repo/" + repository).build()).execute().actionGet();
            assertTrue(putResponse.isAcknowledged());

            // Verify the repository.
            final VerifyRepositoryResponse verifyResponse =
                    client.admin().cluster().prepareVerifyRepository(repository).execute().actionGet();
            assertNotNull(verifyResponse);
            assertNotNull(verifyResponse.getNodes());

            // Get repositories and ensure the created one is present.
            final GetRepositoriesResponse getResponse = client.admin().cluster().prepareGetRepositories(repository).execute().actionGet();
            assertNotNull(getResponse);
            assertTrue(getResponse.repositories().stream().anyMatch(r -> repository.equals(r.name())));

            // Delete the repository.
            final AcknowledgedResponse deleteResponse = client.admin().cluster().prepareDeleteRepository(repository).execute().actionGet();
            assertTrue(deleteResponse.isAcknowledged());
        } finally {
            try {
                client.admin().cluster().prepareDeleteRepository(repository).execute().actionGet();
            } catch (final Exception e) {
                // ignore cleanup failure (the repository may already be deleted)
            }
        }
    }

    @Test
    void test_snapshot_lifecycle() throws Exception {
        final String repository = "test_snapshot_lifecycle_repo";
        final String snapshot = "test_snapshot_lifecycle_snap";
        final String index = "test_snapshot_lifecycle";

        // Index a document into the source index.
        client.prepareIndex().setIndex(index).setId("1").setRefreshPolicy(RefreshPolicy.IMMEDIATE)
                .setSource("{\"text\":\"snapshot test\"}", XContentType.JSON).execute().actionGet();
        client.admin().indices().prepareRefresh(index).execute().actionGet();

        // Register an fs repository.
        final AcknowledgedResponse putRepositoryResponse = client.admin().cluster().preparePutRepository(repository).setType("fs")
                .setSettings(Settings.builder().put("location", "/tmp/repo/" + repository).build()).execute().actionGet();
        assertTrue(putRepositoryResponse.isAcknowledged());

        try {
            // Create a snapshot of the source index and wait for completion.
            final CreateSnapshotResponse createSnapshotResponse = client.admin().cluster().prepareCreateSnapshot(repository, snapshot)
                    .setWaitForCompletion(true).setIndices(index).execute().actionGet();
            assertNotNull(createSnapshotResponse.getSnapshotInfo());
            assertEquals("SUCCESS", createSnapshotResponse.getSnapshotInfo().state().name());

            // Query the snapshot status.
            final SnapshotsStatusResponse snapshotsStatusResponse =
                    client.admin().cluster().prepareSnapshotStatus(repository).setSnapshots(snapshot).execute().actionGet();
            assertNotNull(snapshotsStatusResponse);
            assertNotNull(snapshotsStatusResponse.getSnapshots());

            // Get snapshots and ensure the created one is present.
            final GetSnapshotsResponse getSnapshotsResponse =
                    client.admin().cluster().prepareGetSnapshots(repository).execute().actionGet();
            assertNotNull(getSnapshotsResponse);
            assertTrue(getSnapshotsResponse.getSnapshots().stream().anyMatch(s -> snapshot.equals(s.snapshotId().getName())));

            // Delete the source index so the restore has to recreate it.
            client.admin().indices().prepareDelete(index).execute().actionGet();

            // Restore the snapshot and wait for completion.
            final RestoreSnapshotResponse restoreSnapshotResponse =
                    client.admin().cluster().prepareRestoreSnapshot(repository, snapshot).setWaitForCompletion(true).execute().actionGet();
            assertNotNull(restoreSnapshotResponse.getRestoreInfo());
            assertTrue(restoreSnapshotResponse.getRestoreInfo().totalShards() > 0);

            // The restored document must be searchable again.
            client.admin().indices().prepareRefresh(index).execute().actionGet();
            final SearchResponse searchResponse = client.prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).execute().actionGet();
            assertEquals(1L, searchResponse.getHits().getTotalHits().value());
        } finally {
            // Two independent cleanup blocks so one failure cannot skip the other and leak resources.
            try {
                client.admin().cluster().prepareDeleteSnapshot(repository, snapshot).execute().actionGet();
            } catch (final Exception e) {
                // ignore snapshot cleanup failure
            }
            try {
                client.admin().cluster().prepareDeleteRepository(repository).execute().actionGet();
            } catch (final Exception e) {
                // ignore repository cleanup failure
            }
        }
    }

    @Test
    void test_engine_info() throws Exception {
        final EngineInfo engineInfo = client.getEngineInfo();
        assertNotNull(engineInfo);
        assertEquals(EngineInfo.EngineType.OPENSEARCH3, engineInfo.getType());
    }

    @Test
    void test_views_removed() throws Exception {
        // The Views API was removed in OpenSearch 3.10, so the client must fail fast instead of sending the request.
        assertTrue(client.getEngineInfo().isOpenSearchAtLeast(3, 10));
        assertThrows(UnsupportedOperationException.class, () -> client.admin().indices()
                .getView(new org.codelibs.fesen.opensearch.action.admin.indices.view.GetViewAction.Request("v")).actionGet());
    }

    @Test
    void test_document_ids() {
        RequestEncodingChecks.checkDocumentIds(client);
    }

    @Test
    void test_long_scroll_id() {
        RequestEncodingChecks.checkLongScrollId(client);
    }
}
