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

import java.lang.reflect.Field;
import java.util.Map;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.EngineInfo;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.cleanup.CleanupRepositoryAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.cleanup.CleanupRepositoryRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.clone.CloneSnapshotAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.clone.CloneSnapshotRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.delete.DeleteSnapshotAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.delete.DeleteSnapshotRequest;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.junit.jupiter.api.Test;

/**
 * Tests that http.socket_timeout does not cut off the requests that the server answers when the work is done.
 */
class HttpReadTimeoutTest {

    private static final int SOCKET_TIMEOUT = 60000;

    private static int readTimeout(final CurlRequest request) throws ReflectiveOperationException {
        final Field field = CurlRequest.class.getDeclaredField("readTimeout");
        field.setAccessible(true);
        return field.getInt(request);
    }

    @Test
    void test_noReadTimeout() throws Exception {
        final Settings settings =
                Settings.builder().putList("http.hosts", "localhost:9200").put("http.socket_timeout", SOCKET_TIMEOUT).build();
        final EngineInfo engineInfo = new EngineInfo(Map.of("version", Map.of("distribution", "opensearch", "number", "3.10.1")));
        try (HttpClient client = new HttpClient(settings, null) {
            @Override
            public EngineInfo getEngineInfo() {
                return engineInfo;
            }
        }) {
            assertEquals(0, readTimeout(new HttpDeleteSnapshotAction(client, DeleteSnapshotAction.INSTANCE)
                    .getCurlRequest(new DeleteSnapshotRequest("repo", "snap"))));
            assertEquals(0, readTimeout(new HttpCloneSnapshotAction(client, CloneSnapshotAction.INSTANCE)
                    .getCurlRequest(new CloneSnapshotRequest("repo", "snap", "copy", new String[] { "idx" }))));
            assertEquals(0, readTimeout(new HttpCleanupRepositoryAction(client, CleanupRepositoryAction.INSTANCE)
                    .getCurlRequest(new CleanupRepositoryRequest("repo"))));

            final HttpCancelTasksAction cancelTasks = new HttpCancelTasksAction(client, CancelTasksAction.INSTANCE);
            final CancelTasksRequest cancelTasksRequest = new CancelTasksRequest();
            assertEquals(SOCKET_TIMEOUT, readTimeout(cancelTasks.getCurlRequest(cancelTasksRequest)));
            cancelTasksRequest.setWaitForCompletion(true);
            assertEquals(0, readTimeout(cancelTasks.getCurlRequest(cancelTasksRequest)));

            final HttpRestoreRemoteStoreAction restore = new HttpRestoreRemoteStoreAction(client, RestoreRemoteStoreAction.INSTANCE);
            final RestoreRemoteStoreRequest restoreRequest = new RestoreRemoteStoreRequest().indices("idx");
            assertEquals(SOCKET_TIMEOUT, readTimeout(restore.getCurlRequest(restoreRequest)));
            restoreRequest.waitForCompletion(true);
            assertEquals(0, readTimeout(restore.getCurlRequest(restoreRequest)));
        }
    }
}
