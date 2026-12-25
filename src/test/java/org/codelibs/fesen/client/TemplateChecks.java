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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.codelibs.fesen.client.EngineInfo.EngineType;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.CreateDataStreamAction;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.DataStreamAction;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.DeleteDataStreamAction;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.GetDataStreamAction;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.ModifyDataStreamsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.delete.DeleteComponentTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.delete.DeleteComposableIndexTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.get.GetComponentTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.get.GetComposableIndexTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateIndexTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateIndexTemplateRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateIndexTemplateResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.put.PutComponentTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.put.PutComposableIndexTemplateAction;
import org.codelibs.fesen.opensearch.cluster.metadata.ComponentTemplate;
import org.codelibs.fesen.opensearch.cluster.metadata.ComposableIndexTemplate;
import org.codelibs.fesen.opensearch.cluster.metadata.Template;
import org.codelibs.fesen.opensearch.common.compress.CompressedXContent;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.core.index.Index;

/**
 * Checks, shared by the integration tests of every engine, of the composable templates and the data streams.
 */
final class TemplateChecks {

    private static final TimeValue TIMEOUT = TimeValue.timeValueMinutes(1);

    private static final String COMPONENT = "test_component";

    private static final String TEMPLATE = "test_template";

    private static final String STREAM = "test_stream";

    private TemplateChecks() {
    }

    static void check(final HttpClient client) throws IOException {
        final Template component = new Template(Settings.builder().put("index.number_of_replicas", 0).build(),
                new CompressedXContent("{\"properties\":{\"k\":{\"type\":\"keyword\"}}}"), null);
        assertTrue(client
                .execute(PutComponentTemplateAction.INSTANCE,
                        new PutComponentTemplateAction.Request(COMPONENT).create(true)
                                .componentTemplate(new ComponentTemplate(component, 3L, Map.of("owner", "test"))))
                .actionGet(TIMEOUT).isAcknowledged());
        final ComponentTemplate componentTemplate =
                client.execute(GetComponentTemplateAction.INSTANCE, new GetComponentTemplateAction.Request(COMPONENT)).actionGet(TIMEOUT)
                        .getComponentTemplates().get(COMPONENT);
        assertEquals(3L, componentTemplate.version());
        assertEquals("test", componentTemplate.metadata().get("owner"));
        assertEquals("0", componentTemplate.template().settings().get("index.number_of_replicas"));
        assertTrue(componentTemplate.template().mappings().string().contains("keyword"));
        assertTrue(client.execute(GetComponentTemplateAction.INSTANCE, new GetComponentTemplateAction.Request()).actionGet(TIMEOUT)
                .getComponentTemplates().containsKey(COMPONENT));

        assertTrue(client.execute(GetComponentTemplateAction.INSTANCE, new GetComponentTemplateAction.Request("test_missing*"))
                .actionGet(TIMEOUT).getComponentTemplates().isEmpty());
        assertTrue(client.execute(GetComposableIndexTemplateAction.INSTANCE, new GetComposableIndexTemplateAction.Request("test_missing*"))
                .actionGet(TIMEOUT).indexTemplates().isEmpty());
        assertThrows(OpenSearchException.class, () -> client
                .execute(GetComponentTemplateAction.INSTANCE, new GetComponentTemplateAction.Request("test_missing")).actionGet(TIMEOUT));

        final PutComposableIndexTemplateAction.Request request =
                new PutComposableIndexTemplateAction.Request(TEMPLATE).indexTemplate(new ComposableIndexTemplate(List.of(STREAM + "*"),
                        null, List.of(COMPONENT), 500L, 7L, null, new ComposableIndexTemplate.DataStreamTemplate()));
        checkSimulation(client.execute(SimulateTemplateAction.INSTANCE, new SimulateTemplateAction.Request(request)).actionGet(TIMEOUT));
        assertTrue(client.execute(PutComposableIndexTemplateAction.INSTANCE, request).actionGet(TIMEOUT).isAcknowledged());
        final ComposableIndexTemplate indexTemplate =
                client.execute(GetComposableIndexTemplateAction.INSTANCE, new GetComposableIndexTemplateAction.Request(TEMPLATE))
                        .actionGet(TIMEOUT).indexTemplates().get(TEMPLATE);
        assertEquals(List.of(STREAM + "*"), indexTemplate.indexPatterns());
        assertEquals(List.of(COMPONENT), indexTemplate.composedOf());
        assertEquals(500L, indexTemplate.priority());
        assertEquals(7L, indexTemplate.version());
        assertEquals("@timestamp", indexTemplate.getDataStreamTemplate().getTimestampField().toMap().get("name"));
        checkSimulation(client.execute(SimulateTemplateAction.INSTANCE, new SimulateTemplateAction.Request(TEMPLATE)).actionGet(TIMEOUT));
        checkSimulation(
                client.execute(SimulateIndexTemplateAction.INSTANCE, new SimulateIndexTemplateRequest(STREAM + "_x")).actionGet(TIMEOUT));

        checkDataStream(client);

        assertTrue(client.execute(DeleteComposableIndexTemplateAction.INSTANCE, new DeleteComposableIndexTemplateAction.Request(TEMPLATE))
                .actionGet(TIMEOUT).isAcknowledged());
        assertTrue(client.execute(DeleteComponentTemplateAction.INSTANCE, new DeleteComponentTemplateAction.Request(COMPONENT))
                .actionGet(TIMEOUT).isAcknowledged());
    }

    private static void checkSimulation(final SimulateIndexTemplateResponse response) {
        assertEquals("0", response.getResolvedTemplate().settings().get("index.number_of_replicas"));
        assertTrue(response.getResolvedTemplate().mappings().toString().contains("keyword"));
    }

    private static void checkDataStream(final HttpClient client) {
        assertTrue(
                client.admin().indices().createDataStream(new CreateDataStreamAction.Request(STREAM)).actionGet(TIMEOUT).isAcknowledged());
        try {
            client.admin().indices().prepareRolloverIndex(STREAM).execute().actionGet(TIMEOUT);
            final List<Index> indices = getDataStream(client).getDataStream().getIndices();
            assertEquals(2, indices.size());

            final EngineType type = client.getEngineInfo().getType();
            if (type != EngineType.OPENSEARCH1 && type != EngineType.OPENSEARCH2) {
                assertTrue(client
                        .execute(ModifyDataStreamsAction.INSTANCE,
                                new ModifyDataStreamsAction.Request(
                                        List.of(DataStreamAction.removeBackingIndex(STREAM, indices.get(0).getName()))))
                        .actionGet(TIMEOUT).isAcknowledged());
                assertEquals(1, getDataStream(client).getDataStream().getIndices().size());
                client.admin().indices().prepareDelete(indices.get(0).getName()).execute().actionGet(TIMEOUT);
            }
        } finally {
            assertTrue(client.admin().indices().deleteDataStream(new DeleteDataStreamAction.Request(new String[] { STREAM }))
                    .actionGet(TIMEOUT).isAcknowledged());
        }
    }

    private static GetDataStreamAction.Response.DataStreamInfo getDataStream(final HttpClient client) {
        final List<GetDataStreamAction.Response.DataStreamInfo> streams = client.admin().indices()
                .getDataStreams(new GetDataStreamAction.Request(new String[] { STREAM })).actionGet(TIMEOUT).getDataStreams();
        assertEquals(1, streams.size());
        assertEquals(STREAM, streams.get(0).getDataStream().getName());
        assertEquals("@timestamp", streams.get(0).getDataStream().getTimeStampField().toMap().get("name"));
        assertEquals(TEMPLATE, streams.get(0).getIndexTemplate());
        return streams.get(0);
    }
}
