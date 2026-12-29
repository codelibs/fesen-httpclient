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

import static java.util.stream.Collectors.toList;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.File;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.KeyStoreException;
import java.security.cert.CertificateException;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.TrustManager;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

import org.codelibs.curl.Curl;
import org.codelibs.curl.CurlException;
import org.codelibs.curl.CurlRequest;
import org.codelibs.curl.CurlResponse;
import org.codelibs.fesen.client.action.HttpAddIndexBlockAction;
import org.codelibs.fesen.client.action.HttpAddVotingConfigExclusionsAction;
import org.codelibs.fesen.client.action.HttpAnalyzeAction;
import org.codelibs.fesen.client.action.HttpBulkAction;
import org.codelibs.fesen.client.action.HttpCancelTasksAction;
import org.codelibs.fesen.client.action.HttpCancelTieringAction;
import org.codelibs.fesen.client.action.HttpCleanupRepositoryAction;
import org.codelibs.fesen.client.action.HttpClearIndicesCacheAction;
import org.codelibs.fesen.client.action.HttpClearScrollAction;
import org.codelibs.fesen.client.action.HttpClearVotingConfigExclusionsAction;
import org.codelibs.fesen.client.action.HttpCloneSnapshotAction;
import org.codelibs.fesen.client.action.HttpCloseIndexAction;
import org.codelibs.fesen.client.action.HttpClusterHealthAction;
import org.codelibs.fesen.client.action.HttpClusterPutWeightedRoutingAction;
import org.codelibs.fesen.client.action.HttpClusterRerouteAction;
import org.codelibs.fesen.client.action.HttpClusterDescribeSettingsAction;
import org.codelibs.fesen.client.action.HttpClusterGetWeightedRoutingAction;
import org.codelibs.fesen.client.action.HttpClusterUpdateSettingsAction;
import org.codelibs.fesen.client.action.HttpCreateDataStreamAction;
import org.codelibs.fesen.client.action.HttpCreateIndexAction;
import org.codelibs.fesen.client.action.HttpCreatePitAction;
import org.codelibs.fesen.client.action.HttpCreateSnapshotAction;
import org.codelibs.fesen.client.action.HttpDeleteAction;
import org.codelibs.fesen.client.action.HttpDeleteByQueryAction;
import org.codelibs.fesen.client.action.HttpDeleteComponentTemplateAction;
import org.codelibs.fesen.client.action.HttpDeleteComposableIndexTemplateAction;
import org.codelibs.fesen.client.action.HttpDeleteDataStreamAction;
import org.codelibs.fesen.client.action.HttpDeleteIndexAction;
import org.codelibs.fesen.client.action.HttpDeleteIndexTemplateAction;
import org.codelibs.fesen.client.action.HttpDeleteDanglingIndexAction;
import org.codelibs.fesen.client.action.HttpDeleteDecommissionStateAction;
import org.codelibs.fesen.client.action.HttpDeletePipelineAction;
import org.codelibs.fesen.client.action.HttpDeletePitAction;
import org.codelibs.fesen.client.action.HttpDeleteRepositoryAction;
import org.codelibs.fesen.client.action.HttpDeleteSearchPipelineAction;
import org.codelibs.fesen.client.action.HttpDeleteSnapshotAction;
import org.codelibs.fesen.client.action.HttpDeleteStoredScriptAction;
import org.codelibs.fesen.client.action.HttpDeleteTaskAction;
import org.codelibs.fesen.client.action.HttpExplainAction;
import org.codelibs.fesen.client.action.HttpFieldCapabilitiesAction;
import org.codelibs.fesen.client.action.HttpFlushAction;
import org.codelibs.fesen.client.action.HttpForceMergeAction;
import org.codelibs.fesen.client.action.HttpGetAction;
import org.codelibs.fesen.client.action.HttpGetAliasesAction;
import org.codelibs.fesen.client.action.HttpGetAllPitsAction;
import org.codelibs.fesen.client.action.HttpGetComponentTemplateAction;
import org.codelibs.fesen.client.action.HttpGetComposableIndexTemplateAction;
import org.codelibs.fesen.client.action.HttpGetDataStreamAction;
import org.codelibs.fesen.client.action.HttpGetFieldMappingsAction;
import org.codelibs.fesen.client.action.HttpGetIndexAction;
import org.codelibs.fesen.client.action.HttpGetDecommissionStateAction;
import org.codelibs.fesen.client.action.HttpGetDeploymentAction;
import org.codelibs.fesen.client.action.HttpGetIndexTemplatesAction;
import org.codelibs.fesen.client.action.HttpGetMappingsAction;
import org.codelibs.fesen.client.action.HttpGetPipelineAction;
import org.codelibs.fesen.client.action.HttpGetRepositoriesAction;
import org.codelibs.fesen.client.action.HttpGetScriptContextAction;
import org.codelibs.fesen.client.action.HttpGetScriptLanguageAction;
import org.codelibs.fesen.client.action.HttpGetSearchPipelineAction;
import org.codelibs.fesen.client.action.HttpGetSettingsAction;
import org.codelibs.fesen.client.action.HttpGetSnapshotsAction;
import org.codelibs.fesen.client.action.HttpGetStoredScriptAction;
import org.codelibs.fesen.client.action.HttpIndexAction;
import org.codelibs.fesen.client.action.HttpIndicesAliasesAction;
import org.codelibs.fesen.client.action.HttpIndicesExistsAction;
import org.codelibs.fesen.client.action.HttpListTasksAction;
import org.codelibs.fesen.client.action.HttpListTieringStatusAction;
import org.codelibs.fesen.client.action.HttpMainAction;
import org.codelibs.fesen.client.action.HttpModifyDataStreamsAction;
import org.codelibs.fesen.client.action.HttpMultiGetAction;
import org.codelibs.fesen.client.action.HttpMultiSearchAction;
import org.codelibs.fesen.client.action.HttpClusterStatsAction;
import org.codelibs.fesen.client.action.HttpDataStreamsStatsAction;
import org.codelibs.fesen.client.action.HttpDecommissionAction;
import org.codelibs.fesen.client.action.HttpIndicesStatsAction;
import org.codelibs.fesen.client.action.HttpListDanglingIndicesAction;
import org.codelibs.fesen.client.action.HttpNodesHotThreadsAction;
import org.codelibs.fesen.client.action.HttpNodesStatsAction;
import org.codelibs.fesen.client.action.HttpOpenIndexAction;
import org.codelibs.fesen.client.action.HttpRemoteStoreStatsAction;
import org.codelibs.fesen.client.action.HttpSegmentReplicationStatsAction;
import org.codelibs.fesen.client.action.HttpSimulateIndexTemplateAction;
import org.codelibs.fesen.client.action.HttpWlmStatsAction;
import org.codelibs.fesen.client.action.HttpClusterAllocationExplainAction;
import org.codelibs.fesen.client.action.HttpClusterDeleteWeightedRoutingAction;
import org.codelibs.fesen.client.action.HttpClusterSearchShardsAction;
import org.codelibs.fesen.client.action.HttpClusterStateAction;
import org.codelibs.fesen.client.action.HttpGetTaskAction;
import org.codelibs.fesen.client.action.HttpGetTieringStatusAction;
import org.codelibs.fesen.client.action.HttpIndicesSegmentsAction;
import org.codelibs.fesen.client.action.HttpIndicesShardStoresAction;
import org.codelibs.fesen.client.action.HttpMultiTermVectorsAction;
import org.codelibs.fesen.client.action.HttpNodesInfoAction;
import org.codelibs.fesen.client.action.HttpNodesReloadSecureSettingsAction;
import org.codelibs.fesen.client.action.HttpNodesUsageAction;
import org.codelibs.fesen.client.action.HttpCreateViewAction;
import org.codelibs.fesen.client.action.HttpGetViewAction;
import org.codelibs.fesen.client.action.HttpHotToWarmTierAction;
import org.codelibs.fesen.client.action.HttpImportDanglingIndexAction;
import org.codelibs.fesen.client.action.HttpDeleteViewAction;
import org.codelibs.fesen.client.action.HttpUpdateViewAction;
import org.codelibs.fesen.client.action.HttpSearchViewAction;
import org.codelibs.fesen.client.action.HttpListViewNamesAction;
import org.codelibs.fesen.client.action.HttpPauseIngestionAction;
import org.codelibs.fesen.client.action.HttpResumeIngestionAction;
import org.codelibs.fesen.client.action.HttpGetIngestionStateAction;
import org.codelibs.fesen.client.action.HttpScaleIndexAction;
import org.codelibs.fesen.client.action.HttpRemoteStoreMetadataAction;
import org.codelibs.fesen.client.action.HttpRecoveryAction;
import org.codelibs.fesen.client.action.HttpRemoteInfoAction;
import org.codelibs.fesen.client.action.HttpTermVectorsAction;
import org.codelibs.fesen.client.action.HttpTransitionDeploymentAction;
import org.codelibs.fesen.client.action.HttpUpgradeAction;
import org.codelibs.fesen.client.action.HttpUpgradeStatusAction;
import org.codelibs.fesen.client.action.HttpPendingClusterTasksAction;
import org.codelibs.fesen.client.action.HttpPutComponentTemplateAction;
import org.codelibs.fesen.client.action.HttpPutComposableIndexTemplateAction;
import org.codelibs.fesen.client.action.HttpPutIndexTemplateAction;
import org.codelibs.fesen.client.action.HttpPutMappingAction;
import org.codelibs.fesen.client.action.HttpPruneBlockCacheAction;
import org.codelibs.fesen.client.action.HttpPruneFileCacheAction;
import org.codelibs.fesen.client.action.HttpPutPipelineAction;
import org.codelibs.fesen.client.action.HttpPutRepositoryAction;
import org.codelibs.fesen.client.action.HttpPutSearchPipelineAction;
import org.codelibs.fesen.client.action.HttpPutStoredScriptAction;
import org.codelibs.fesen.client.action.HttpRefreshAction;
import org.codelibs.fesen.client.action.HttpReindexAction;
import org.codelibs.fesen.client.action.HttpResizeAction;
import org.codelibs.fesen.client.action.HttpResolveIndexAction;
import org.codelibs.fesen.client.action.HttpRestoreRemoteStoreAction;
import org.codelibs.fesen.client.action.HttpRestoreSnapshotAction;
import org.codelibs.fesen.client.action.HttpRolloverAction;
import org.codelibs.fesen.client.action.HttpSearchAction;
import org.codelibs.fesen.client.action.HttpSearchScrollAction;
import org.codelibs.fesen.client.action.HttpSimulatePipelineAction;
import org.codelibs.fesen.client.action.HttpSimulateTemplateAction;
import org.codelibs.fesen.client.action.HttpSnapshotsStatusAction;
import org.codelibs.fesen.client.action.HttpUpdateAction;
import org.codelibs.fesen.client.action.HttpUpdateByQueryAction;
import org.codelibs.fesen.client.action.HttpUpdateSettingsAction;
import org.codelibs.fesen.client.action.HttpValidateQueryAction;
import org.codelibs.fesen.client.action.HttpVerifyRepositoryAction;
import org.codelibs.fesen.client.action.HttpWarmToHotTierAction;
import org.codelibs.fesen.client.curl.FesenRequest;
import org.codelibs.fesen.client.node.NodeManager;
import org.codelibs.fesen.client.util.UrlUtils;
import org.codelibs.fesen.opensearch.OpenSearchException;
import org.codelibs.fesen.opensearch.OpenSearchStatusException;
import org.codelibs.fesen.opensearch.action.ActionRequest;
import org.codelibs.fesen.opensearch.action.ActionType;
import org.codelibs.fesen.opensearch.action.admin.cluster.health.ClusterHealthAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.health.ClusterHealthRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.health.ClusterHealthResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.hotthreads.NodesHotThreadsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.hotthreads.NodesHotThreadsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.hotthreads.NodesHotThreadsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.info.NodesInfoAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.info.NodesInfoRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.info.NodesInfoResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.reload.NodesReloadSecureSettingsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.reload.NodesReloadSecureSettingsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.reload.NodesReloadSecureSettingsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.stats.NodesStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.stats.NodesStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.stats.NodesStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.delete.DeleteTaskAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.delete.DeleteTaskRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.get.GetTaskAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.get.GetTaskRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.get.GetTaskResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.list.ListTasksAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.usage.NodesUsageAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.usage.NodesUsageRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.usage.NodesUsageResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.allocation.ClusterAllocationExplainAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.allocation.ClusterAllocationExplainRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.allocation.ClusterAllocationExplainResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.blockcache.PruneBlockCacheAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.blockcache.PruneBlockCacheRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.blockcache.PruneBlockCacheResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.AddVotingConfigExclusionsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.AddVotingConfigExclusionsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.AddVotingConfigExclusionsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.ClearVotingConfigExclusionsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.ClearVotingConfigExclusionsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.configuration.ClearVotingConfigExclusionsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.delete.DeleteDecommissionStateAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.delete.DeleteDecommissionStateRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.delete.DeleteDecommissionStateResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.get.GetDecommissionStateAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.get.GetDecommissionStateRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.get.GetDecommissionStateResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.put.DecommissionAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.put.DecommissionRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.put.DecommissionResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.GetDeploymentAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.GetDeploymentRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.GetDeploymentResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.TransitionDeploymentAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.deployment.TransitionDeploymentRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.filecache.PruneFileCacheAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.filecache.PruneFileCacheRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.filecache.PruneFileCacheResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.remote.RemoteInfoAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remote.RemoteInfoRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.remote.RemoteInfoResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.delete.ClusterDeleteWeightedRoutingAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.delete.ClusterDeleteWeightedRoutingRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.delete.ClusterDeleteWeightedRoutingResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.get.ClusterGetWeightedRoutingAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.get.ClusterGetWeightedRoutingRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.get.ClusterGetWeightedRoutingResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.put.ClusterAddWeightedRoutingAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.put.ClusterPutWeightedRoutingRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.put.ClusterPutWeightedRoutingResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.clone.CloneSnapshotAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.clone.CloneSnapshotRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.delete.DeleteRepositoryAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.delete.DeleteRepositoryRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.get.GetRepositoriesAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.get.GetRepositoriesRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.get.GetRepositoriesResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.put.PutRepositoryAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.put.PutRepositoryRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.verify.VerifyRepositoryAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.verify.VerifyRepositoryRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.verify.VerifyRepositoryResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.reroute.ClusterRerouteAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.reroute.ClusterRerouteRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.settings.ClusterDescribeSettingsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.settings.ClusterDescribeSettingsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.settings.ClusterDescribeSettingsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.delete.DeleteSnapshotAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.delete.DeleteSnapshotRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.get.GetSnapshotsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.get.GetSnapshotsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.get.GetSnapshotsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.status.SnapshotsStatusAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.status.SnapshotsStatusRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.snapshots.status.SnapshotsStatusResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.DeleteStoredScriptAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.DeleteStoredScriptRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetScriptContextAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetScriptContextRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetScriptContextResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetScriptLanguageAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetScriptLanguageRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetScriptLanguageResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetStoredScriptAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetStoredScriptRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.GetStoredScriptResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.PutStoredScriptAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.storedscripts.PutStoredScriptRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.cleanup.CleanupRepositoryAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.cleanup.CleanupRepositoryRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.repositories.cleanup.CleanupRepositoryResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.tasks.PendingClusterTasksAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.tasks.PendingClusterTasksRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.tasks.PendingClusterTasksResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.view.CreateViewAction;
import org.codelibs.fesen.opensearch.action.admin.indices.view.GetViewAction;
import org.codelibs.fesen.opensearch.action.admin.indices.view.DeleteViewAction;
import org.codelibs.fesen.opensearch.action.admin.indices.view.UpdateViewAction;
import org.codelibs.fesen.opensearch.action.admin.indices.view.SearchViewAction;
import org.codelibs.fesen.opensearch.action.admin.indices.view.ListViewNamesAction;
import org.codelibs.fesen.opensearch.action.admin.indices.streamingingestion.pause.PauseIngestionAction;
import org.codelibs.fesen.opensearch.action.admin.indices.streamingingestion.pause.PauseIngestionRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.streamingingestion.pause.PauseIngestionResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.streamingingestion.resume.ResumeIngestionAction;
import org.codelibs.fesen.opensearch.action.admin.indices.streamingingestion.resume.ResumeIngestionRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.streamingingestion.resume.ResumeIngestionResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.streamingingestion.state.GetIngestionStateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.streamingingestion.state.GetIngestionStateRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.streamingingestion.state.GetIngestionStateResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.template.delete.DeleteComponentTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.delete.DeleteComposableIndexTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.scale.searchonly.ScaleIndexAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.metadata.RemoteStoreMetadataAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.metadata.RemoteStoreMetadataRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.metadata.RemoteStoreMetadataResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.IndicesAliasesAction;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.get.GetAliasesAction;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.alias.get.GetAliasesResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.analyze.AnalyzeAction;
import org.codelibs.fesen.opensearch.action.admin.indices.cache.clear.ClearIndicesCacheAction;
import org.codelibs.fesen.opensearch.action.admin.indices.cache.clear.ClearIndicesCacheRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.cache.clear.ClearIndicesCacheResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.close.CloseIndexAction;
import org.codelibs.fesen.opensearch.action.admin.indices.close.CloseIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.close.CloseIndexResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.create.CreateIndexAction;
import org.codelibs.fesen.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.create.CreateIndexResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.CreateDataStreamAction;
import org.codelibs.fesen.opensearch.action.admin.indices.delete.DeleteIndexAction;
import org.codelibs.fesen.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.delete.DeleteDanglingIndexAction;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.delete.DeleteDanglingIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.import_index.ImportDanglingIndexAction;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.import_index.ImportDanglingIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.list.ListDanglingIndicesAction;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.list.ListDanglingIndicesRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.dangling.list.ListDanglingIndicesResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.exists.indices.IndicesExistsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.exists.indices.IndicesExistsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.exists.indices.IndicesExistsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.flush.FlushAction;
import org.codelibs.fesen.opensearch.action.admin.indices.flush.FlushRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.flush.FlushResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.forcemerge.ForceMergeAction;
import org.codelibs.fesen.opensearch.action.admin.indices.forcemerge.ForceMergeRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.forcemerge.ForceMergeResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.get.GetIndexAction;
import org.codelibs.fesen.opensearch.action.admin.indices.get.GetIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.get.GetIndexResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetFieldMappingsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetFieldMappingsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetFieldMappingsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetMappingsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetMappingsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.get.GetMappingsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.put.PutMappingAction;
import org.codelibs.fesen.opensearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.open.OpenIndexAction;
import org.codelibs.fesen.opensearch.action.admin.indices.open.OpenIndexRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.open.OpenIndexResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.readonly.AddIndexBlockAction;
import org.codelibs.fesen.opensearch.action.admin.indices.readonly.AddIndexBlockRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.readonly.AddIndexBlockResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.refresh.RefreshAction;
import org.codelibs.fesen.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.refresh.RefreshResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.resolve.ResolveIndexAction;
import org.codelibs.fesen.opensearch.action.admin.indices.rollover.RolloverAction;
import org.codelibs.fesen.opensearch.action.admin.indices.rollover.RolloverRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.rollover.RolloverResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.settings.get.GetSettingsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.settings.get.GetSettingsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.settings.put.UpdateSettingsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.shrink.ResizeAction;
import org.codelibs.fesen.opensearch.action.admin.indices.shrink.ResizeRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.shrink.ResizeResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.template.delete.DeleteIndexTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.delete.DeleteIndexTemplateRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.template.get.GetComponentTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.get.GetComposableIndexTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.get.GetIndexTemplatesAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.get.GetIndexTemplatesRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.template.get.GetIndexTemplatesResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateIndexTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateIndexTemplateRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateIndexTemplateResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.template.post.SimulateTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.put.PutComponentTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.put.PutComposableIndexTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.put.PutIndexTemplateAction;
import org.codelibs.fesen.opensearch.action.admin.indices.template.put.PutIndexTemplateRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.DataStreamsStatsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.DeleteDataStreamAction;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.GetDataStreamAction;
import org.codelibs.fesen.opensearch.action.admin.indices.datastream.ModifyDataStreamsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.recovery.RecoveryAction;
import org.codelibs.fesen.opensearch.action.admin.indices.recovery.RecoveryRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.recovery.RecoveryResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.segments.IndicesSegmentResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.segments.IndicesSegmentsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.segments.IndicesSegmentsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresAction;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsAction;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.upgrade.get.UpgradeStatusAction;
import org.codelibs.fesen.opensearch.action.admin.indices.upgrade.get.UpgradeStatusRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.upgrade.get.UpgradeStatusResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.upgrade.post.UpgradeAction;
import org.codelibs.fesen.opensearch.action.admin.indices.upgrade.post.UpgradeRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.upgrade.post.UpgradeResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.validate.query.ValidateQueryAction;
import org.codelibs.fesen.opensearch.action.admin.indices.validate.query.ValidateQueryRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.validate.query.ValidateQueryResponse;
import org.codelibs.fesen.opensearch.action.bulk.BulkAction;
import org.codelibs.fesen.opensearch.action.bulk.BulkRequest;
import org.codelibs.fesen.opensearch.action.bulk.BulkResponse;
import org.codelibs.fesen.opensearch.action.delete.DeleteAction;
import org.codelibs.fesen.opensearch.action.delete.DeleteRequest;
import org.codelibs.fesen.opensearch.action.delete.DeleteResponse;
import org.codelibs.fesen.opensearch.action.explain.ExplainAction;
import org.codelibs.fesen.opensearch.action.explain.ExplainRequest;
import org.codelibs.fesen.opensearch.action.explain.ExplainResponse;
import org.codelibs.fesen.opensearch.action.fieldcaps.FieldCapabilitiesAction;
import org.codelibs.fesen.opensearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.codelibs.fesen.opensearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.codelibs.fesen.opensearch.action.get.GetAction;
import org.codelibs.fesen.opensearch.action.get.GetRequest;
import org.codelibs.fesen.opensearch.action.get.GetResponse;
import org.codelibs.fesen.opensearch.action.get.MultiGetAction;
import org.codelibs.fesen.opensearch.action.get.MultiGetRequest;
import org.codelibs.fesen.opensearch.action.get.MultiGetResponse;
import org.codelibs.fesen.opensearch.action.index.IndexAction;
import org.codelibs.fesen.opensearch.action.index.IndexRequest;
import org.codelibs.fesen.opensearch.action.index.IndexResponse;
import org.codelibs.fesen.opensearch.action.ingest.DeletePipelineAction;
import org.codelibs.fesen.opensearch.action.ingest.DeletePipelineRequest;
import org.codelibs.fesen.opensearch.action.ingest.GetPipelineAction;
import org.codelibs.fesen.opensearch.action.ingest.GetPipelineRequest;
import org.codelibs.fesen.opensearch.action.ingest.GetPipelineResponse;
import org.codelibs.fesen.opensearch.action.ingest.PutPipelineAction;
import org.codelibs.fesen.opensearch.action.ingest.PutPipelineRequest;
import org.codelibs.fesen.opensearch.action.ingest.SimulatePipelineAction;
import org.codelibs.fesen.opensearch.action.ingest.SimulatePipelineRequest;
import org.codelibs.fesen.opensearch.action.ingest.SimulatePipelineResponse;
import org.codelibs.fesen.opensearch.action.main.MainAction;
import org.codelibs.fesen.opensearch.action.main.MainRequest;
import org.codelibs.fesen.opensearch.action.main.MainResponse;
import org.codelibs.fesen.opensearch.action.search.ClearScrollAction;
import org.codelibs.fesen.opensearch.action.search.ClearScrollRequest;
import org.codelibs.fesen.opensearch.action.search.ClearScrollResponse;
import org.codelibs.fesen.opensearch.action.search.CreatePitAction;
import org.codelibs.fesen.opensearch.action.search.CreatePitRequest;
import org.codelibs.fesen.opensearch.action.search.CreatePitResponse;
import org.codelibs.fesen.opensearch.action.search.DeletePitAction;
import org.codelibs.fesen.opensearch.action.search.DeletePitRequest;
import org.codelibs.fesen.opensearch.action.search.DeletePitResponse;
import org.codelibs.fesen.opensearch.action.search.DeleteSearchPipelineAction;
import org.codelibs.fesen.opensearch.action.search.DeleteSearchPipelineRequest;
import org.codelibs.fesen.opensearch.action.search.GetAllPitNodesRequest;
import org.codelibs.fesen.opensearch.action.search.GetAllPitNodesResponse;
import org.codelibs.fesen.opensearch.action.search.GetAllPitsAction;
import org.codelibs.fesen.opensearch.action.search.GetSearchPipelineAction;
import org.codelibs.fesen.opensearch.action.search.GetSearchPipelineRequest;
import org.codelibs.fesen.opensearch.action.search.GetSearchPipelineResponse;
import org.codelibs.fesen.opensearch.action.search.MultiSearchAction;
import org.codelibs.fesen.opensearch.action.search.MultiSearchRequest;
import org.codelibs.fesen.opensearch.action.search.MultiSearchResponse;
import org.codelibs.fesen.opensearch.action.search.PutSearchPipelineAction;
import org.codelibs.fesen.opensearch.action.search.PutSearchPipelineRequest;
import org.codelibs.fesen.opensearch.action.search.SearchAction;
import org.codelibs.fesen.opensearch.action.search.SearchRequest;
import org.codelibs.fesen.opensearch.action.search.SearchRequestBuilder;
import org.codelibs.fesen.opensearch.action.search.SearchResponse;
import org.codelibs.fesen.opensearch.action.search.SearchScrollAction;
import org.codelibs.fesen.opensearch.action.search.SearchScrollRequest;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsAction;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsRequest;
import org.codelibs.fesen.opensearch.action.termvectors.MultiTermVectorsResponse;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsAction;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsRequest;
import org.codelibs.fesen.opensearch.action.termvectors.TermVectorsResponse;
import org.codelibs.fesen.opensearch.action.update.UpdateAction;
import org.codelibs.fesen.opensearch.action.update.UpdateRequest;
import org.codelibs.fesen.opensearch.action.update.UpdateResponse;
import org.codelibs.fesen.opensearch.common.action.ActionFuture;
import org.codelibs.fesen.opensearch.common.settings.Settings;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.LoggingDeprecationHandler;
import org.codelibs.fesen.opensearch.common.xcontent.json.JsonXContent;
import org.codelibs.fesen.opensearch.core.ParseField;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.action.ActionResponse;
import org.codelibs.fesen.opensearch.core.rest.RestStatus;
import org.codelibs.fesen.opensearch.core.xcontent.ContextParser;
import org.codelibs.fesen.opensearch.core.xcontent.NamedXContentRegistry;
import org.codelibs.fesen.opensearch.index.reindex.BulkByScrollResponse;
import org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryAction;
import org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryRequest;
import org.codelibs.fesen.opensearch.index.reindex.ReindexAction;
import org.codelibs.fesen.opensearch.index.reindex.ReindexRequest;
import org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryAction;
import org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryRequest;
import org.codelibs.fesen.opensearch.plugins.spi.NamedXContentProvider;
import org.codelibs.fesen.opensearch.search.aggregations.Aggregation;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.adjacency.AdjacencyMatrixAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.adjacency.ParsedAdjacencyMatrix;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.composite.ParsedComposite;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.filter.FilterAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.filter.FiltersAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.filter.ParsedFilter;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.filter.ParsedFilters;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.global.GlobalAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.global.ParsedGlobal;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.AutoDateHistogramAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.HistogramAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.ParsedAutoDateHistogram;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.ParsedDateHistogram;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.ParsedHistogram;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.ParsedVariableWidthHistogram;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.histogram.VariableWidthHistogramAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.missing.MissingAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.missing.ParsedMissing;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.nested.NestedAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.nested.ParsedNested;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.nested.ParsedReverseNested;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.nested.ReverseNestedAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.range.DateRangeAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.range.GeoDistanceAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.range.IpRangeAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.range.ParsedBinaryRange;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.range.ParsedDateRange;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.range.ParsedGeoDistance;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.range.ParsedRange;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.range.RangeAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.sampler.InternalSampler;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.sampler.ParsedSampler;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.DoubleTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.LongTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.MultiTermsAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedDoubleTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedLongRareTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedLongTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedMultiTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedSignificantLongTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedSignificantStringTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedStringRareTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedStringTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.ParsedUnsignedLongTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.SignificantLongTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.SignificantStringTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.StringTerms;
import org.codelibs.fesen.opensearch.search.aggregations.bucket.terms.UnsignedLongTerms;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.AvgAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.CardinalityAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ExtendedStatsAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.GeoCentroidAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.MaxAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.MedianAbsoluteDeviationAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.MinAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedAvg;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedCardinality;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedExtendedStats;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedGeoCentroid;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedHDRPercentileRanks;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedHDRPercentiles;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedMax;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedMedianAbsoluteDeviation;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedMin;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedScriptedMetric;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedStats;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedSum;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedTDigestPercentileRanks;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedTDigestPercentiles;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedTopHits;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedValueCount;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ParsedWeightedAvg;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ScriptedMetricAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.StatsAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.SumAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.TopHitsAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.ValueCountAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.metrics.WeightedAvgAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.DerivativePipelineAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.ExtendedStatsBucketPipelineAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.InternalBucketMetricValue;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.InternalSimpleValue;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.ParsedBucketMetricValue;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.ParsedDerivative;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.ParsedExtendedStatsBucket;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.ParsedPercentilesBucket;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.ParsedSimpleValue;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.ParsedStatsBucket;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.PercentilesBucketPipelineAggregationBuilder;
import org.codelibs.fesen.opensearch.search.aggregations.pipeline.StatsBucketPipelineAggregationBuilder;
import org.codelibs.fesen.opensearch.search.suggest.Suggest;
import org.codelibs.fesen.opensearch.search.suggest.completion.CompletionSuggestion;
import org.codelibs.fesen.opensearch.search.suggest.completion.CompletionSuggestionBuilder;
import org.codelibs.fesen.opensearch.search.suggest.phrase.PhraseSuggestion;
import org.codelibs.fesen.opensearch.search.suggest.phrase.PhraseSuggestionBuilder;
import org.codelibs.fesen.opensearch.search.suggest.term.TermSuggestion;
import org.codelibs.fesen.opensearch.search.suggest.term.TermSuggestionBuilder;
import org.codelibs.fesen.opensearch.threadpool.ThreadPool;
import org.codelibs.fesen.opensearch.storage.action.tiering.CancelTieringAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.CancelTieringRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.HotToWarmTierAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.IndexTieringRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.WarmToHotTierAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.GetTieringStatusAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.ListTieringStatusAction;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.GetTieringStatusRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.GetTieringStatusResponse;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.ListTieringStatusRequest;
import org.codelibs.fesen.opensearch.storage.action.tiering.status.model.ListTieringStatusResponse;
import org.codelibs.fesen.opensearch.transport.client.AdminClient;

/**
 * An OpenSearch/Elasticsearch client implementation that communicates with the
 * search engine over HTTP. It maps OpenSearch action types to HTTP-based action
 * implementations and supports features such as basic authentication, SSL,
 * compression, and HTTP proxies.
 */
public class HttpClient extends HttpAbstractClient {

    /** A factory that creates a curl request using the HTTP GET method. */
    protected static final Function<String, CurlRequest> GET = Curl::get;

    /** A factory that creates a curl request using the HTTP POST method. */
    protected static final Function<String, CurlRequest> POST = Curl::post;

    /** A factory that creates a curl request using the HTTP PUT method. */
    protected static final Function<String, CurlRequest> PUT = Curl::put;

    /** A factory that creates a curl request using the HTTP DELETE method. */
    protected static final Function<String, CurlRequest> DELETE = Curl::delete;

    /** A factory that creates a curl request using the HTTP HEAD method. */
    protected static final Function<String, CurlRequest> HEAD = Curl::head;

    /** The manager that tracks the availability of the configured engine nodes. */
    protected NodeManager nodeManager;

    /** A mapping from action types to their HTTP-based action executors. */
    protected final Map<ActionType<?>, BiConsumer<ActionRequest, ActionListener<?>>> actions = new HashMap<>();

    /** The registry of named XContent parsers used to parse responses. */
    protected final NamedXContentRegistry namedXContentRegistry;

    /** The thread pool used to execute HTTP requests. */
    protected final ForkJoinPool threadPool;

    /** The Basic authentication header value, or null if not configured. */
    protected final String basicAuth;

    private final SSLSocketFactory sslSocketFactory;

    /** Whether gzip compression is enabled for HTTP requests. */
    protected final boolean compression;

    /** The connect timeout in milliseconds; 0 or negative means unlimited (not set). */
    protected final int connectionTimeout;

    /** The socket (read) timeout in milliseconds; 0 or negative means unlimited (not set). */
    protected final int socketTimeout;

    /** The HTTP proxy to use for requests, or null if not configured. */
    protected final Proxy proxy;

    /** The Proxy-Authorization header value, or null if not configured. */
    protected final String proxyAuth;

    /** Operators applied to each curl request before it is sent, allowing request customization. */
    protected final List<UnaryOperator<CurlRequest>> requestBuilderList = new ArrayList<>();

    private EngineInfo engineInfo;

    /**
     * The content type of an HTTP request body.
     */
    public enum ContentType {
        /** The application/json content type. */
        JSON("application/json"),
        /** The application/x-ndjson content type, used for bulk requests. */
        X_NDJSON("application/x-ndjson");

        private final String value;

        ContentType(final String value) {
            this.value = value;
        }

        /**
         * Returns the MIME type string of this content type.
         *
         * @return the MIME type string
         */
        public String getString() {
            return this.value;
        }
    }

    /**
     * Creates a new HTTP client with the given settings and thread pool.
     *
     * @param settings the client settings, including http.hosts and authentication options
     * @param threadPool the thread pool passed to the underlying client
     */
    public HttpClient(final Settings settings, final ThreadPool threadPool) {
        this(settings, threadPool, Collections.emptyList());
    }

    /**
     * Creates a new HTTP client with the given settings, thread pool, and
     * additional named XContent entries used to parse responses.
     *
     * @param settings the client settings, including http.hosts and authentication options
     * @param threadPool the thread pool passed to the underlying client
     * @param namedXContentEntries additional named XContent entries to register
     * @throws OpenSearchException if http.hosts is empty
     */
    public HttpClient(final Settings settings, final ThreadPool threadPool, final List<NamedXContentRegistry.Entry> namedXContentEntries) {
        super(settings, threadPool);
        final String[] hosts = settings.getAsList("http.hosts").stream().map(s -> {
            // a path is appended to the host
            final String host = s.endsWith("/") ? s.substring(0, s.length() - 1) : s;
            if (!host.startsWith("http:") && !host.startsWith("https:")) {
                return "http://" + host;
            }
            return host;
        }).toArray(n -> new String[n]);
        if (hosts.length == 0) {
            throw new OpenSearchException("http.hosts is empty.");
        }
        compression = settings.getAsBoolean("http.compression", true);
        connectionTimeout = settings.getAsInt("http.connection_timeout", 0);
        socketTimeout = settings.getAsInt("http.socket_timeout", 0);
        basicAuth = createBasicAuthentication(settings);
        sslSocketFactory = createSSLSocketFactory(settings);
        proxy = createProxy(settings);
        proxyAuth = createProxyAuthentication(settings);
        final long heartbeatInterval = settings.getAsLong("http.heartbeat_interval", 10000L);
        this.threadPool = createThreadPool(settings);
        // it starts a timer, so create it after the settings that may be rejected
        nodeManager = new NodeManager(hosts, this);
        nodeManager.setHeartbeatInterval(heartbeatInterval);

        namedXContentRegistry = new NamedXContentRegistry(
                Stream.of(getDefaultNamedXContents().stream(), getProvidedNamedXContents().stream(), namedXContentEntries.stream())
                        .flatMap(Function.identity()).collect(toList()));

        actions.put(SearchAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.search.SearchAction
            @SuppressWarnings("unchecked")
            final ActionListener<SearchResponse> actionListener = (ActionListener<SearchResponse>) listener;
            new HttpSearchAction(this, SearchAction.INSTANCE).execute((SearchRequest) request, actionListener);
        });
        actions.put(RefreshAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.refresh.RefreshAction
            @SuppressWarnings("unchecked")
            final ActionListener<RefreshResponse> actionListener = (ActionListener<RefreshResponse>) listener;
            new HttpRefreshAction(this, RefreshAction.INSTANCE).execute((RefreshRequest) request, actionListener);
        });
        actions.put(CreateIndexAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.create.CreateIndexAction
            @SuppressWarnings("unchecked")
            final ActionListener<CreateIndexResponse> actionListener = (ActionListener<CreateIndexResponse>) listener;
            new HttpCreateIndexAction(this, CreateIndexAction.INSTANCE).execute((CreateIndexRequest) request, actionListener);
        });
        actions.put(DeleteIndexAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.delete.DeleteIndexAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpDeleteIndexAction(this, DeleteIndexAction.INSTANCE).execute((DeleteIndexRequest) request, actionListener);
        });
        actions.put(GetIndexAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.get.GetIndexAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetIndexResponse> actionListener = (ActionListener<GetIndexResponse>) listener;
            new HttpGetIndexAction(this, GetIndexAction.INSTANCE).execute((GetIndexRequest) request, actionListener);
        });
        actions.put(OpenIndexAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.open.OpenIndexAction
            @SuppressWarnings("unchecked")
            final ActionListener<OpenIndexResponse> actionListener = (ActionListener<OpenIndexResponse>) listener;
            new HttpOpenIndexAction(this, OpenIndexAction.INSTANCE).execute((OpenIndexRequest) request, actionListener);
        });
        actions.put(CloseIndexAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.close.CloseIndexAction
            @SuppressWarnings("unchecked")
            final ActionListener<CloseIndexResponse> actionListener = (ActionListener<CloseIndexResponse>) listener;
            new HttpCloseIndexAction(this, CloseIndexAction.INSTANCE).execute((CloseIndexRequest) request, actionListener);
        });
        actions.put(IndicesExistsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.exists.indices.IndicesExistsAction
            @SuppressWarnings("unchecked")
            final ActionListener<IndicesExistsResponse> actionListener = (ActionListener<IndicesExistsResponse>) listener;
            new HttpIndicesExistsAction(this, IndicesExistsAction.INSTANCE).execute((IndicesExistsRequest) request, actionListener);
        });
        actions.put(IndicesAliasesAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.alias.IndicesAliasesAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpIndicesAliasesAction(this, IndicesAliasesAction.INSTANCE).execute((IndicesAliasesRequest) request, actionListener);
        });
        actions.put(PutMappingAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.mapping.put.PutMappingAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpPutMappingAction(this, PutMappingAction.INSTANCE).execute((PutMappingRequest) request, actionListener);
        });
        actions.put(GetMappingsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.mapping.get.GetMappingsAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetMappingsResponse> actionListener = (ActionListener<GetMappingsResponse>) listener;
            new HttpGetMappingsAction(this, GetMappingsAction.INSTANCE).execute((GetMappingsRequest) request, actionListener);
        });
        actions.put(GetFieldMappingsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.mapping.get.GetFieldMappingsAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetFieldMappingsResponse> actionListener = (ActionListener<GetFieldMappingsResponse>) listener;
            new HttpGetFieldMappingsAction(this, GetFieldMappingsAction.INSTANCE).execute((GetFieldMappingsRequest) request,
                    actionListener);
        });
        actions.put(FlushAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.flush.FlushAction
            @SuppressWarnings("unchecked")
            final ActionListener<FlushResponse> actionListener = (ActionListener<FlushResponse>) listener;
            new HttpFlushAction(this, FlushAction.INSTANCE).execute((FlushRequest) request, actionListener);
        });
        actions.put(ClearScrollAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.search.ClearScrollAction
            @SuppressWarnings("unchecked")
            final ActionListener<ClearScrollResponse> actionListener = (ActionListener<ClearScrollResponse>) listener;
            new HttpClearScrollAction(this, ClearScrollAction.INSTANCE).execute((ClearScrollRequest) request, actionListener);
        });
        actions.put(MultiSearchAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.search.MultiSearchAction
            @SuppressWarnings("unchecked")
            final ActionListener<MultiSearchResponse> actionListener = (ActionListener<MultiSearchResponse>) listener;
            new HttpMultiSearchAction(this, MultiSearchAction.INSTANCE).execute((MultiSearchRequest) request, actionListener);
        });
        actions.put(SearchScrollAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.search.MultiSearchAction
            @SuppressWarnings("unchecked")
            final ActionListener<SearchResponse> actionListener = (ActionListener<SearchResponse>) listener;
            new HttpSearchScrollAction(this, SearchScrollAction.INSTANCE).execute((SearchScrollRequest) request, actionListener);
        });
        actions.put(IndexAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.index.IndexAction
            @SuppressWarnings("unchecked")
            final ActionListener<IndexResponse> actionListener = (ActionListener<IndexResponse>) listener;
            new HttpIndexAction(this, IndexAction.INSTANCE).execute((IndexRequest) request, actionListener);
        });
        actions.put(FieldCapabilitiesAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.fieldcaps.FieldCapabilitiesAction)
            @SuppressWarnings("unchecked")
            final ActionListener<FieldCapabilitiesResponse> actionListener = (ActionListener<FieldCapabilitiesResponse>) listener;
            new HttpFieldCapabilitiesAction(this, FieldCapabilitiesAction.INSTANCE).execute((FieldCapabilitiesRequest) request,
                    actionListener);
        });
        actions.put(GetAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.get.GetAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetResponse> actionListener = (ActionListener<GetResponse>) listener;
            new HttpGetAction(this, GetAction.INSTANCE).execute((GetRequest) request, actionListener);
        });
        actions.put(MultiGetAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.get.MultiGetAction
            @SuppressWarnings("unchecked")
            final ActionListener<MultiGetResponse> actionListener = (ActionListener<MultiGetResponse>) listener;
            new HttpMultiGetAction(this, MultiGetAction.INSTANCE).execute((MultiGetRequest) request, actionListener);
        });
        actions.put(UpdateAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.update.UpdateAction
            @SuppressWarnings("unchecked")
            final ActionListener<UpdateResponse> actionListener = (ActionListener<UpdateResponse>) listener;
            new HttpUpdateAction(this, UpdateAction.INSTANCE).execute((UpdateRequest) request, actionListener);
        });
        actions.put(BulkAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.bulk.BulkAction
            @SuppressWarnings("unchecked")
            final ActionListener<BulkResponse> actionListener = (ActionListener<BulkResponse>) listener;
            new HttpBulkAction(this, BulkAction.INSTANCE).execute((BulkRequest) request, actionListener);
        });
        actions.put(DeleteAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.delete.DeleteAction
            @SuppressWarnings("unchecked")
            final ActionListener<DeleteResponse> actionListener = (ActionListener<DeleteResponse>) listener;
            new HttpDeleteAction(this, DeleteAction.INSTANCE).execute((DeleteRequest) request, actionListener);
        });
        actions.put(ExplainAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.explain.ExplainAction
            @SuppressWarnings("unchecked")
            final ActionListener<ExplainResponse> actionListener = (ActionListener<ExplainResponse>) listener;
            new HttpExplainAction(this, ExplainAction.INSTANCE).execute((ExplainRequest) request, actionListener);
        });
        actions.put(UpdateSettingsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.settings.put.UpdateSettingsAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpUpdateSettingsAction(this, UpdateSettingsAction.INSTANCE).execute((UpdateSettingsRequest) request, actionListener);
        });
        actions.put(GetSettingsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.settings.get.GetSettingsAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetSettingsResponse> actionListener = (ActionListener<GetSettingsResponse>) listener;
            new HttpGetSettingsAction(this, GetSettingsAction.INSTANCE).execute((GetSettingsRequest) request, actionListener);
        });
        actions.put(ForceMergeAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.forcemerge.ForceMergeAction
            @SuppressWarnings("unchecked")
            final ActionListener<ForceMergeResponse> actionListener = (ActionListener<ForceMergeResponse>) listener;
            new HttpForceMergeAction(this, ForceMergeAction.INSTANCE).execute((ForceMergeRequest) request, actionListener);
        });
        actions.put(MainAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.main.MainAction
            @SuppressWarnings("unchecked")
            final ActionListener<MainResponse> actionListener = (ActionListener<MainResponse>) listener;
            new HttpMainAction(this, MainAction.INSTANCE).execute((MainRequest) request, actionListener);
        });
        actions.put(ClusterUpdateSettingsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.settings.ClusterUpdateSettingsAction
            @SuppressWarnings("unchecked")
            final ActionListener<ClusterUpdateSettingsResponse> actionListener = (ActionListener<ClusterUpdateSettingsResponse>) listener;
            new HttpClusterUpdateSettingsAction(this, ClusterUpdateSettingsAction.INSTANCE).execute((ClusterUpdateSettingsRequest) request,
                    actionListener);
        });
        actions.put(ClusterDescribeSettingsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.action.admin.cluster.settings.ClusterDescribeSettingsAction
            @SuppressWarnings("unchecked")
            final ActionListener<ClusterDescribeSettingsResponse> actionListener =
                    (ActionListener<ClusterDescribeSettingsResponse>) listener;
            new HttpClusterDescribeSettingsAction(this, ClusterDescribeSettingsAction.INSTANCE)
                    .execute((ClusterDescribeSettingsRequest) request, actionListener);
        });
        actions.put(ClusterHealthAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.health.ClusterHealthAction
            @SuppressWarnings("unchecked")
            final ActionListener<ClusterHealthResponse> actionListener = (ActionListener<ClusterHealthResponse>) listener;
            new HttpClusterHealthAction(this, ClusterHealthAction.INSTANCE).execute((ClusterHealthRequest) request, actionListener);
        });
        actions.put(ValidateQueryAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.validate.query.ValidateQueryAction
            @SuppressWarnings("unchecked")
            final ActionListener<ValidateQueryResponse> actionListener = (ActionListener<ValidateQueryResponse>) listener;
            new HttpValidateQueryAction(this, ValidateQueryAction.INSTANCE).execute((ValidateQueryRequest) request, actionListener);
        });
        actions.put(PendingClusterTasksAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.tasks.PendingClusterTasksAction
            @SuppressWarnings("unchecked")
            final ActionListener<PendingClusterTasksResponse> actionListener = (ActionListener<PendingClusterTasksResponse>) listener;
            new HttpPendingClusterTasksAction(this, PendingClusterTasksAction.INSTANCE).execute((PendingClusterTasksRequest) request,
                    actionListener);
        });
        actions.put(GetAliasesAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.alias.get.GetAliasesAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetAliasesResponse> actionListener = (ActionListener<GetAliasesResponse>) listener;
            new HttpGetAliasesAction(this, GetAliasesAction.INSTANCE).execute((GetAliasesRequest) request, actionListener);
        });
        actions.put(RolloverAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.rollover.RolloverAction
            @SuppressWarnings("unchecked")
            final ActionListener<RolloverResponse> actionListener = (ActionListener<RolloverResponse>) listener;
            new HttpRolloverAction(this, RolloverAction.INSTANCE).execute((RolloverRequest) request, actionListener);
        });
        actions.put(ResizeAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.shrink.ResizeAction
            @SuppressWarnings("unchecked")
            final ActionListener<ResizeResponse> actionListener = (ActionListener<ResizeResponse>) listener;
            new HttpResizeAction(this, ResizeAction.INSTANCE).execute((ResizeRequest) request, actionListener);
        });
        actions.put(ClearIndicesCacheAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.cache.clear.ClearIndicesCacheAction
            @SuppressWarnings("unchecked")
            final ActionListener<ClearIndicesCacheResponse> actionListener = (ActionListener<ClearIndicesCacheResponse>) listener;
            new HttpClearIndicesCacheAction(this, ClearIndicesCacheAction.INSTANCE).execute((ClearIndicesCacheRequest) request,
                    actionListener);
        });
        actions.put(PutPipelineAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.ingest.PutPipelineAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpPutPipelineAction(this, PutPipelineAction.INSTANCE).execute((PutPipelineRequest) request, actionListener);
        });
        actions.put(GetPipelineAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.ingest.GetPipelineAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetPipelineResponse> actionListener = (ActionListener<GetPipelineResponse>) listener;
            new HttpGetPipelineAction(this, GetPipelineAction.INSTANCE).execute((GetPipelineRequest) request, actionListener);
        });
        actions.put(PutSearchPipelineAction.INSTANCE, (request, listener) -> {
            new HttpPutSearchPipelineAction(this, PutSearchPipelineAction.INSTANCE).execute((PutSearchPipelineRequest) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(GetSearchPipelineAction.INSTANCE, (request, listener) -> {
            new HttpGetSearchPipelineAction(this, GetSearchPipelineAction.INSTANCE).execute((GetSearchPipelineRequest) request,
                    (ActionListener<GetSearchPipelineResponse>) listener);
        });
        actions.put(DeleteSearchPipelineAction.INSTANCE, (request, listener) -> {
            new HttpDeleteSearchPipelineAction(this, DeleteSearchPipelineAction.INSTANCE).execute((DeleteSearchPipelineRequest) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(AddIndexBlockAction.INSTANCE, (request, listener) -> {
            new HttpAddIndexBlockAction(this, AddIndexBlockAction.INSTANCE).execute((AddIndexBlockRequest) request,
                    (ActionListener<AddIndexBlockResponse>) listener);
        });
        actions.put(CloneSnapshotAction.INSTANCE, (request, listener) -> {
            new HttpCloneSnapshotAction(this, CloneSnapshotAction.INSTANCE).execute((CloneSnapshotRequest) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(CleanupRepositoryAction.INSTANCE, (request, listener) -> {
            new HttpCleanupRepositoryAction(this, CleanupRepositoryAction.INSTANCE).execute((CleanupRepositoryRequest) request,
                    (ActionListener<CleanupRepositoryResponse>) listener);
        });
        actions.put(RestoreRemoteStoreAction.INSTANCE, (request, listener) -> {
            new HttpRestoreRemoteStoreAction(this, RestoreRemoteStoreAction.INSTANCE).execute((RestoreRemoteStoreRequest) request,
                    (ActionListener<RestoreRemoteStoreResponse>) listener);
        });
        actions.put(ListDanglingIndicesAction.INSTANCE, (request, listener) -> {
            new HttpListDanglingIndicesAction(this, ListDanglingIndicesAction.INSTANCE).execute((ListDanglingIndicesRequest) request,
                    (ActionListener<ListDanglingIndicesResponse>) listener);
        });
        actions.put(ImportDanglingIndexAction.INSTANCE, (request, listener) -> {
            new HttpImportDanglingIndexAction(this, ImportDanglingIndexAction.INSTANCE).execute((ImportDanglingIndexRequest) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(DeleteDanglingIndexAction.INSTANCE, (request, listener) -> {
            new HttpDeleteDanglingIndexAction(this, DeleteDanglingIndexAction.INSTANCE).execute((DeleteDanglingIndexRequest) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(GetScriptContextAction.INSTANCE, (request, listener) -> {
            new HttpGetScriptContextAction(this, GetScriptContextAction.INSTANCE).execute((GetScriptContextRequest) request,
                    (ActionListener<GetScriptContextResponse>) listener);
        });
        actions.put(GetScriptLanguageAction.INSTANCE, (request, listener) -> {
            new HttpGetScriptLanguageAction(this, GetScriptLanguageAction.INSTANCE).execute((GetScriptLanguageRequest) request,
                    (ActionListener<GetScriptLanguageResponse>) listener);
        });
        actions.put(AddVotingConfigExclusionsAction.INSTANCE, (request, listener) -> {
            new HttpAddVotingConfigExclusionsAction(this, AddVotingConfigExclusionsAction.INSTANCE)
                    .execute((AddVotingConfigExclusionsRequest) request, (ActionListener<AddVotingConfigExclusionsResponse>) listener);
        });
        actions.put(ClearVotingConfigExclusionsAction.INSTANCE, (request, listener) -> {
            new HttpClearVotingConfigExclusionsAction(this, ClearVotingConfigExclusionsAction.INSTANCE)
                    .execute((ClearVotingConfigExclusionsRequest) request, (ActionListener<ClearVotingConfigExclusionsResponse>) listener);
        });
        actions.put(NodesReloadSecureSettingsAction.INSTANCE, (request, listener) -> {
            new HttpNodesReloadSecureSettingsAction(this, NodesReloadSecureSettingsAction.INSTANCE)
                    .execute((NodesReloadSecureSettingsRequest) request, (ActionListener<NodesReloadSecureSettingsResponse>) listener);
        });
        actions.put(PruneFileCacheAction.INSTANCE, (request, listener) -> {
            new HttpPruneFileCacheAction(this, PruneFileCacheAction.INSTANCE).execute((PruneFileCacheRequest) request,
                    (ActionListener<PruneFileCacheResponse>) listener);
        });
        actions.put(PruneBlockCacheAction.INSTANCE, (request, listener) -> {
            new HttpPruneBlockCacheAction(this, PruneBlockCacheAction.INSTANCE).execute((PruneBlockCacheRequest) request,
                    (ActionListener<PruneBlockCacheResponse>) listener);
        });
        actions.put(ClusterAddWeightedRoutingAction.INSTANCE, (request, listener) -> {
            new HttpClusterPutWeightedRoutingAction(this, ClusterAddWeightedRoutingAction.INSTANCE)
                    .execute((ClusterPutWeightedRoutingRequest) request, (ActionListener<ClusterPutWeightedRoutingResponse>) listener);
        });
        actions.put(ClusterGetWeightedRoutingAction.INSTANCE, (request, listener) -> {
            new HttpClusterGetWeightedRoutingAction(this, ClusterGetWeightedRoutingAction.INSTANCE)
                    .execute((ClusterGetWeightedRoutingRequest) request, (ActionListener<ClusterGetWeightedRoutingResponse>) listener);
        });
        actions.put(ClusterDeleteWeightedRoutingAction.INSTANCE, (request, listener) -> {
            new HttpClusterDeleteWeightedRoutingAction(this, ClusterDeleteWeightedRoutingAction.INSTANCE).execute(
                    (ClusterDeleteWeightedRoutingRequest) request, (ActionListener<ClusterDeleteWeightedRoutingResponse>) listener);
        });
        actions.put(DecommissionAction.INSTANCE, (request, listener) -> {
            new HttpDecommissionAction(this, DecommissionAction.INSTANCE).execute((DecommissionRequest) request,
                    (ActionListener<DecommissionResponse>) listener);
        });
        actions.put(GetDecommissionStateAction.INSTANCE, (request, listener) -> {
            new HttpGetDecommissionStateAction(this, GetDecommissionStateAction.INSTANCE).execute((GetDecommissionStateRequest) request,
                    (ActionListener<GetDecommissionStateResponse>) listener);
        });
        actions.put(DeleteDecommissionStateAction.INSTANCE, (request, listener) -> {
            new HttpDeleteDecommissionStateAction(this, DeleteDecommissionStateAction.INSTANCE)
                    .execute((DeleteDecommissionStateRequest) request, (ActionListener<DeleteDecommissionStateResponse>) listener);
        });
        actions.put(GetDeploymentAction.INSTANCE, (request, listener) -> {
            new HttpGetDeploymentAction(this, GetDeploymentAction.INSTANCE).execute((GetDeploymentRequest) request,
                    (ActionListener<GetDeploymentResponse>) listener);
        });
        actions.put(TransitionDeploymentAction.INSTANCE, (request, listener) -> {
            new HttpTransitionDeploymentAction(this, TransitionDeploymentAction.INSTANCE).execute((TransitionDeploymentRequest) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(HotToWarmTierAction.INSTANCE, (request, listener) -> {
            new HttpHotToWarmTierAction(this, HotToWarmTierAction.INSTANCE).execute((IndexTieringRequest) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(WarmToHotTierAction.INSTANCE, (request, listener) -> {
            new HttpWarmToHotTierAction(this, WarmToHotTierAction.INSTANCE).execute((IndexTieringRequest) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(CancelTieringAction.INSTANCE, (request, listener) -> {
            new HttpCancelTieringAction(this, CancelTieringAction.INSTANCE).execute((CancelTieringRequest) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(GetTieringStatusAction.INSTANCE, (request, listener) -> {
            new HttpGetTieringStatusAction(this, GetTieringStatusAction.INSTANCE).execute((GetTieringStatusRequest) request,
                    (ActionListener<GetTieringStatusResponse>) listener);
        });
        actions.put(ListTieringStatusAction.INSTANCE, (request, listener) -> {
            new HttpListTieringStatusAction(this, ListTieringStatusAction.INSTANCE).execute((ListTieringStatusRequest) request,
                    (ActionListener<ListTieringStatusResponse>) listener);
        });
        actions.put(DeletePipelineAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.ingest.DeletePipelineAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpDeletePipelineAction(this, DeletePipelineAction.INSTANCE).execute((DeletePipelineRequest) request, actionListener);
        });
        actions.put(PutStoredScriptAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.storedscripts.PutStoredScriptAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpPutStoredScriptAction(this, PutStoredScriptAction.INSTANCE).execute((PutStoredScriptRequest) request, actionListener);
        });
        actions.put(GetStoredScriptAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.storedscripts.GetStoredScriptAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetStoredScriptResponse> actionListener = (ActionListener<GetStoredScriptResponse>) listener;
            new HttpGetStoredScriptAction(this, GetStoredScriptAction.INSTANCE).execute((GetStoredScriptRequest) request, actionListener);
        });
        actions.put(DeleteStoredScriptAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.storedscripts.DeleteStoredScriptAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpDeleteStoredScriptAction(this, DeleteStoredScriptAction.INSTANCE).execute((DeleteStoredScriptRequest) request,
                    actionListener);
        });
        actions.put(PutIndexTemplateAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.template.put.PutIndexTemplateAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpPutIndexTemplateAction(this, PutIndexTemplateAction.INSTANCE).execute((PutIndexTemplateRequest) request,
                    actionListener);
        });
        actions.put(GetIndexTemplatesAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.template.get.GetIndexTemplatesAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetIndexTemplatesResponse> actionListener = (ActionListener<GetIndexTemplatesResponse>) listener;
            new HttpGetIndexTemplatesAction(this, GetIndexTemplatesAction.INSTANCE).execute((GetIndexTemplatesRequest) request,
                    actionListener);
        });
        actions.put(DeleteIndexTemplateAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.template.delete.DeleteIndexTemplateAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpDeleteIndexTemplateAction(this, DeleteIndexTemplateAction.INSTANCE).execute((DeleteIndexTemplateRequest) request,
                    actionListener);
        });
        actions.put(CancelTasksAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.node.tasks.cancel.CancelTasksAction
            @SuppressWarnings("unchecked")
            final ActionListener<CancelTasksResponse> actionListener = (ActionListener<CancelTasksResponse>) listener;
            new HttpCancelTasksAction(this, CancelTasksAction.INSTANCE).execute((CancelTasksRequest) request, actionListener);
        });
        actions.put(ListTasksAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.node.tasks.list.ListTasksAction
            @SuppressWarnings("unchecked")
            final ActionListener<ListTasksResponse> actionListener = (ActionListener<ListTasksResponse>) listener;
            new HttpListTasksAction(this, ListTasksAction.INSTANCE).execute((ListTasksRequest) request, actionListener);
        });
        actions.put(VerifyRepositoryAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.repositories.verify.VerifyRepositoryAction
            @SuppressWarnings("unchecked")
            final ActionListener<VerifyRepositoryResponse> actionListener = (ActionListener<VerifyRepositoryResponse>) listener;
            new HttpVerifyRepositoryAction(this, VerifyRepositoryAction.INSTANCE).execute((VerifyRepositoryRequest) request,
                    actionListener);
        });
        actions.put(PutRepositoryAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.repositories.put.PutRepositoryAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpPutRepositoryAction(this, PutRepositoryAction.INSTANCE).execute((PutRepositoryRequest) request, actionListener);
        });
        actions.put(GetRepositoriesAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.repositories.get.GetRepositoriesAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetRepositoriesResponse> actionListener = (ActionListener<GetRepositoriesResponse>) listener;
            new HttpGetRepositoriesAction(this, GetRepositoriesAction.INSTANCE).execute((GetRepositoriesRequest) request, actionListener);
        });
        actions.put(DeleteRepositoryAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.repositories.delete.DeleteRepositoryAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpDeleteRepositoryAction(this, DeleteRepositoryAction.INSTANCE).execute((DeleteRepositoryRequest) request,
                    actionListener);
        });
        actions.put(AnalyzeAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.indices.analyze.AnalyzeAction
            @SuppressWarnings("unchecked")
            final ActionListener<AnalyzeAction.Response> actionListener = (ActionListener<AnalyzeAction.Response>) listener;
            new HttpAnalyzeAction(this, AnalyzeAction.INSTANCE).execute((AnalyzeAction.Request) request, actionListener);
        });
        actions.put(SimulatePipelineAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.ingest.SimulatePipelineAction
            @SuppressWarnings("unchecked")
            final ActionListener<SimulatePipelineResponse> actionListener = (ActionListener<SimulatePipelineResponse>) listener;
            new HttpSimulatePipelineAction(this, SimulatePipelineAction.INSTANCE).execute((SimulatePipelineRequest) request,
                    actionListener);
        });
        actions.put(SnapshotsStatusAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.snapshots.status.SnapshotsStatusAction
            @SuppressWarnings("unchecked")
            final ActionListener<SnapshotsStatusResponse> actionListener = (ActionListener<SnapshotsStatusResponse>) listener;
            new HttpSnapshotsStatusAction(this, SnapshotsStatusAction.INSTANCE).execute((SnapshotsStatusRequest) request, actionListener);
        });
        actions.put(CreateSnapshotAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.snapshots.create.CreateSnapshotAction
            @SuppressWarnings("unchecked")
            final ActionListener<CreateSnapshotResponse> actionListener = (ActionListener<CreateSnapshotResponse>) listener;
            new HttpCreateSnapshotAction(this, CreateSnapshotAction.INSTANCE).execute((CreateSnapshotRequest) request, actionListener);
        });
        actions.put(GetSnapshotsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.snapshots.get.GetSnapshotsAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetSnapshotsResponse> actionListener = (ActionListener<GetSnapshotsResponse>) listener;
            new HttpGetSnapshotsAction(this, GetSnapshotsAction.INSTANCE).execute((GetSnapshotsRequest) request, actionListener);
        });
        actions.put(DeleteSnapshotAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.snapshots.delete.DeleteSnapshotAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpDeleteSnapshotAction(this, DeleteSnapshotAction.INSTANCE).execute((DeleteSnapshotRequest) request, actionListener);
        });
        actions.put(ClusterRerouteAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.reroute.ClusterRerouteAction
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpClusterRerouteAction(this, ClusterRerouteAction.INSTANCE).execute((ClusterRerouteRequest) request, actionListener);
        });
        actions.put(RestoreSnapshotAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.snapshots.restore.RestoreSnapshotAction
            @SuppressWarnings("unchecked")
            final ActionListener<RestoreSnapshotResponse> actionListener = (ActionListener<RestoreSnapshotResponse>) listener;
            new HttpRestoreSnapshotAction(this, RestoreSnapshotAction.INSTANCE).execute((RestoreSnapshotRequest) request, actionListener);
        });
        actions.put(NodesStatsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.node.stats.NodesStatsAction
            @SuppressWarnings("unchecked")
            final ActionListener<NodesStatsResponse> actionListener = (ActionListener<NodesStatsResponse>) listener;
            new HttpNodesStatsAction(this, NodesStatsAction.INSTANCE).execute((NodesStatsRequest) request, actionListener);
        });
        actions.put(NodesHotThreadsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.action.admin.cluster.node.hotthreads.NodesHotThreadsAction
            @SuppressWarnings("unchecked")
            final ActionListener<NodesHotThreadsResponse> actionListener = (ActionListener<NodesHotThreadsResponse>) listener;
            new HttpNodesHotThreadsAction(this, NodesHotThreadsAction.INSTANCE).execute((NodesHotThreadsRequest) request, actionListener);
        });
        actions.put(ClusterStatsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsAction
            @SuppressWarnings("unchecked")
            final ActionListener<ClusterStatsResponse> actionListener = (ActionListener<ClusterStatsResponse>) listener;
            new HttpClusterStatsAction(this, ClusterStatsAction.INSTANCE).execute((ClusterStatsRequest) request, actionListener);
        });
        actions.put(IndicesStatsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.action.admin.indices.stats.IndicesStatsAction
            @SuppressWarnings("unchecked")
            final ActionListener<IndicesStatsResponse> actionListener = (ActionListener<IndicesStatsResponse>) listener;
            new HttpIndicesStatsAction(this, IndicesStatsAction.INSTANCE).execute((IndicesStatsRequest) request, actionListener);
        });
        actions.put(DataStreamsStatsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.action.admin.indices.datastream.DataStreamsStatsAction
            @SuppressWarnings("unchecked")
            final ActionListener<DataStreamsStatsAction.Response> actionListener =
                    (ActionListener<DataStreamsStatsAction.Response>) listener;
            new HttpDataStreamsStatsAction(this, DataStreamsStatsAction.INSTANCE).execute((DataStreamsStatsAction.Request) request,
                    actionListener);
        });
        actions.put(RemoteStoreStatsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.action.admin.cluster.remotestore.stats.RemoteStoreStatsAction
            @SuppressWarnings("unchecked")
            final ActionListener<RemoteStoreStatsResponse> actionListener = (ActionListener<RemoteStoreStatsResponse>) listener;
            new HttpRemoteStoreStatsAction(this, RemoteStoreStatsAction.INSTANCE).execute((RemoteStoreStatsRequest) request,
                    actionListener);
        });
        actions.put(SegmentReplicationStatsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.action.admin.indices.replication.SegmentReplicationStatsAction
            @SuppressWarnings("unchecked")
            final ActionListener<SegmentReplicationStatsResponse> actionListener =
                    (ActionListener<SegmentReplicationStatsResponse>) listener;
            new HttpSegmentReplicationStatsAction(this, SegmentReplicationStatsAction.INSTANCE)
                    .execute((SegmentReplicationStatsRequest) request, actionListener);
        });
        actions.put(WlmStatsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.action.admin.cluster.wlm.WlmStatsAction
            @SuppressWarnings("unchecked")
            final ActionListener<WlmStatsResponse> actionListener = (ActionListener<WlmStatsResponse>) listener;
            new HttpWlmStatsAction(this, WlmStatsAction.INSTANCE).execute((WlmStatsRequest) request, actionListener);
        });

        actions.put(DeleteTaskAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<AcknowledgedResponse> actionListener = (ActionListener<AcknowledgedResponse>) listener;
            new HttpDeleteTaskAction(this, DeleteTaskAction.INSTANCE).execute((DeleteTaskRequest) request, actionListener);
        });
        actions.put(GetTaskAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<GetTaskResponse> actionListener = (ActionListener<GetTaskResponse>) listener;
            new HttpGetTaskAction(this, GetTaskAction.INSTANCE).execute((GetTaskRequest) request, actionListener);
        });
        actions.put(NodesUsageAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<NodesUsageResponse> actionListener = (ActionListener<NodesUsageResponse>) listener;
            new HttpNodesUsageAction(this, NodesUsageAction.INSTANCE).execute((NodesUsageRequest) request, actionListener);
        });
        actions.put(NodesInfoAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<NodesInfoResponse> actionListener = (ActionListener<NodesInfoResponse>) listener;
            new HttpNodesInfoAction(this, NodesInfoAction.INSTANCE).execute((NodesInfoRequest) request, actionListener);
        });
        actions.put(RemoteInfoAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<RemoteInfoResponse> actionListener = (ActionListener<RemoteInfoResponse>) listener;
            new HttpRemoteInfoAction(this, RemoteInfoAction.INSTANCE).execute((RemoteInfoRequest) request, actionListener);
        });
        actions.put(ClusterAllocationExplainAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<ClusterAllocationExplainResponse> actionListener =
                    (ActionListener<ClusterAllocationExplainResponse>) listener;
            new HttpClusterAllocationExplainAction(this, ClusterAllocationExplainAction.INSTANCE)
                    .execute((ClusterAllocationExplainRequest) request, actionListener);
        });
        actions.put(ClusterSearchShardsAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<ClusterSearchShardsResponse> actionListener = (ActionListener<ClusterSearchShardsResponse>) listener;
            new HttpClusterSearchShardsAction(this, ClusterSearchShardsAction.INSTANCE).execute((ClusterSearchShardsRequest) request,
                    actionListener);
        });
        actions.put(ClusterStateAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<ClusterStateResponse> actionListener = (ActionListener<ClusterStateResponse>) listener;
            new HttpClusterStateAction(this, ClusterStateAction.INSTANCE).execute((ClusterStateRequest) request, actionListener);
        });
        actions.put(RecoveryAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<RecoveryResponse> actionListener = (ActionListener<RecoveryResponse>) listener;
            new HttpRecoveryAction(this, RecoveryAction.INSTANCE).execute((RecoveryRequest) request, actionListener);
        });
        actions.put(IndicesSegmentsAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<IndicesSegmentResponse> actionListener = (ActionListener<IndicesSegmentResponse>) listener;
            new HttpIndicesSegmentsAction(this, IndicesSegmentsAction.INSTANCE).execute((IndicesSegmentsRequest) request, actionListener);
        });
        actions.put(IndicesShardStoresAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<IndicesShardStoresResponse> actionListener = (ActionListener<IndicesShardStoresResponse>) listener;
            new HttpIndicesShardStoresAction(this, IndicesShardStoresAction.INSTANCE).execute((IndicesShardStoresRequest) request,
                    actionListener);
        });
        actions.put(UpgradeStatusAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<UpgradeStatusResponse> actionListener = (ActionListener<UpgradeStatusResponse>) listener;
            new HttpUpgradeStatusAction(this, UpgradeStatusAction.INSTANCE).execute((UpgradeStatusRequest) request, actionListener);
        });
        actions.put(UpgradeAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<UpgradeResponse> actionListener = (ActionListener<UpgradeResponse>) listener;
            new HttpUpgradeAction(this, UpgradeAction.INSTANCE).execute((UpgradeRequest) request, actionListener);
        });
        actions.put(TermVectorsAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<TermVectorsResponse> actionListener = (ActionListener<TermVectorsResponse>) listener;
            new HttpTermVectorsAction(this, TermVectorsAction.INSTANCE).execute((TermVectorsRequest) request, actionListener);
        });
        actions.put(MultiTermVectorsAction.INSTANCE, (request, listener) -> {
            @SuppressWarnings("unchecked")
            final ActionListener<MultiTermVectorsResponse> actionListener = (ActionListener<MultiTermVectorsResponse>) listener;
            new HttpMultiTermVectorsAction(this, MultiTermVectorsAction.INSTANCE).execute((MultiTermVectorsRequest) request,
                    actionListener);
        });

        // View API
        actions.put(CreateViewAction.INSTANCE, (request, listener) -> {
            new HttpCreateViewAction(this, CreateViewAction.INSTANCE).execute((CreateViewAction.Request) request,
                    (ActionListener<GetViewAction.Response>) listener);
        });
        actions.put(GetViewAction.INSTANCE, (request, listener) -> {
            new HttpGetViewAction(this, GetViewAction.INSTANCE).execute((GetViewAction.Request) request,
                    (ActionListener<GetViewAction.Response>) listener);
        });
        actions.put(DeleteViewAction.INSTANCE, (request, listener) -> {
            new HttpDeleteViewAction(this, DeleteViewAction.INSTANCE).execute((DeleteViewAction.Request) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(UpdateViewAction.INSTANCE, (request, listener) -> {
            new HttpUpdateViewAction(this, UpdateViewAction.INSTANCE).execute((CreateViewAction.Request) request,
                    (ActionListener<GetViewAction.Response>) listener);
        });
        actions.put(SearchViewAction.INSTANCE, (request, listener) -> {
            new HttpSearchViewAction(this, SearchViewAction.INSTANCE).execute((SearchViewAction.Request) request,
                    (ActionListener<SearchResponse>) listener);
        });
        actions.put(ListViewNamesAction.INSTANCE, (request, listener) -> {
            new HttpListViewNamesAction(this, ListViewNamesAction.INSTANCE).execute((ListViewNamesAction.Request) request,
                    (ActionListener<ListViewNamesAction.Response>) listener);
        });

        // Streaming Ingestion API
        actions.put(PauseIngestionAction.INSTANCE, (request, listener) -> {
            new HttpPauseIngestionAction(this, PauseIngestionAction.INSTANCE).execute((PauseIngestionRequest) request,
                    (ActionListener<PauseIngestionResponse>) listener);
        });
        actions.put(ResumeIngestionAction.INSTANCE, (request, listener) -> {
            new HttpResumeIngestionAction(this, ResumeIngestionAction.INSTANCE).execute((ResumeIngestionRequest) request,
                    (ActionListener<ResumeIngestionResponse>) listener);
        });
        actions.put(GetIngestionStateAction.INSTANCE, (request, listener) -> {
            new HttpGetIngestionStateAction(this, GetIngestionStateAction.INSTANCE).execute((GetIngestionStateRequest) request,
                    (ActionListener<GetIngestionStateResponse>) listener);
        });

        // Scale (Search-Only) API
        actions.put(ScaleIndexAction.INSTANCE, (request, listener) -> {
            new HttpScaleIndexAction(this, ScaleIndexAction.INSTANCE).execute(request, (ActionListener<AcknowledgedResponse>) listener);
        });

        // Remote Store Metadata API
        actions.put(RemoteStoreMetadataAction.INSTANCE, (request, listener) -> {
            new HttpRemoteStoreMetadataAction(this, RemoteStoreMetadataAction.INSTANCE).execute((RemoteStoreMetadataRequest) request,
                    (ActionListener<RemoteStoreMetadataResponse>) listener);
        });

        // Reindex / Update-By-Query / Delete-By-Query APIs
        actions.put(ReindexAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.index.reindex.ReindexAction
            @SuppressWarnings("unchecked")
            final ActionListener<BulkByScrollResponse> actionListener = (ActionListener<BulkByScrollResponse>) listener;
            new HttpReindexAction(this, ReindexAction.INSTANCE).execute((ReindexRequest) request, actionListener);
        });
        actions.put(UpdateByQueryAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.index.reindex.UpdateByQueryAction
            @SuppressWarnings("unchecked")
            final ActionListener<BulkByScrollResponse> actionListener = (ActionListener<BulkByScrollResponse>) listener;
            new HttpUpdateByQueryAction(this, UpdateByQueryAction.INSTANCE).execute((UpdateByQueryRequest) request, actionListener);
        });
        actions.put(DeleteByQueryAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.index.reindex.DeleteByQueryAction
            @SuppressWarnings("unchecked")
            final ActionListener<BulkByScrollResponse> actionListener = (ActionListener<BulkByScrollResponse>) listener;
            new HttpDeleteByQueryAction(this, DeleteByQueryAction.INSTANCE).execute((DeleteByQueryRequest) request, actionListener);
        });

        // Point-in-Time (PIT) APIs
        actions.put(CreatePitAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.action.search.CreatePitAction
            @SuppressWarnings("unchecked")
            final ActionListener<CreatePitResponse> actionListener = (ActionListener<CreatePitResponse>) listener;
            new HttpCreatePitAction(this, CreatePitAction.INSTANCE).execute((CreatePitRequest) request, actionListener);
        });
        actions.put(DeletePitAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.action.search.DeletePitAction
            @SuppressWarnings("unchecked")
            final ActionListener<DeletePitResponse> actionListener = (ActionListener<DeletePitResponse>) listener;
            new HttpDeletePitAction(this, DeletePitAction.INSTANCE).execute((DeletePitRequest) request, actionListener);
        });
        actions.put(GetAllPitsAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.action.search.GetAllPitsAction
            @SuppressWarnings("unchecked")
            final ActionListener<GetAllPitNodesResponse> actionListener = (ActionListener<GetAllPitNodesResponse>) listener;
            new HttpGetAllPitsAction(this, GetAllPitsAction.INSTANCE).execute((GetAllPitNodesRequest) request, actionListener);
        });

        // Resolve Index API
        actions.put(PutComponentTemplateAction.INSTANCE, (request, listener) -> {
            new HttpPutComponentTemplateAction(this, PutComponentTemplateAction.INSTANCE)
                    .execute((PutComponentTemplateAction.Request) request, (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(GetComponentTemplateAction.INSTANCE, (request, listener) -> {
            new HttpGetComponentTemplateAction(this, GetComponentTemplateAction.INSTANCE)
                    .execute((GetComponentTemplateAction.Request) request, (ActionListener<GetComponentTemplateAction.Response>) listener);
        });
        actions.put(DeleteComponentTemplateAction.INSTANCE, (request, listener) -> {
            new HttpDeleteComponentTemplateAction(this, DeleteComponentTemplateAction.INSTANCE)
                    .execute((DeleteComponentTemplateAction.Request) request, (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(PutComposableIndexTemplateAction.INSTANCE, (request, listener) -> {
            new HttpPutComposableIndexTemplateAction(this, PutComposableIndexTemplateAction.INSTANCE)
                    .execute((PutComposableIndexTemplateAction.Request) request, (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(GetComposableIndexTemplateAction.INSTANCE, (request, listener) -> {
            new HttpGetComposableIndexTemplateAction(this, GetComposableIndexTemplateAction.INSTANCE).execute(
                    (GetComposableIndexTemplateAction.Request) request,
                    (ActionListener<GetComposableIndexTemplateAction.Response>) listener);
        });
        actions.put(DeleteComposableIndexTemplateAction.INSTANCE, (request, listener) -> {
            new HttpDeleteComposableIndexTemplateAction(this, DeleteComposableIndexTemplateAction.INSTANCE)
                    .execute((DeleteComposableIndexTemplateAction.Request) request, (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(SimulateIndexTemplateAction.INSTANCE, (request, listener) -> {
            new HttpSimulateIndexTemplateAction(this, SimulateIndexTemplateAction.INSTANCE).execute((SimulateIndexTemplateRequest) request,
                    (ActionListener<SimulateIndexTemplateResponse>) listener);
        });
        actions.put(SimulateTemplateAction.INSTANCE, (request, listener) -> {
            new HttpSimulateTemplateAction(this, SimulateTemplateAction.INSTANCE).execute((SimulateTemplateAction.Request) request,
                    (ActionListener<SimulateIndexTemplateResponse>) listener);
        });
        actions.put(CreateDataStreamAction.INSTANCE, (request, listener) -> {
            new HttpCreateDataStreamAction(this, CreateDataStreamAction.INSTANCE).execute((CreateDataStreamAction.Request) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(DeleteDataStreamAction.INSTANCE, (request, listener) -> {
            new HttpDeleteDataStreamAction(this, DeleteDataStreamAction.INSTANCE).execute((DeleteDataStreamAction.Request) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(GetDataStreamAction.INSTANCE, (request, listener) -> {
            new HttpGetDataStreamAction(this, GetDataStreamAction.INSTANCE).execute((GetDataStreamAction.Request) request,
                    (ActionListener<GetDataStreamAction.Response>) listener);
        });
        actions.put(ModifyDataStreamsAction.INSTANCE, (request, listener) -> {
            new HttpModifyDataStreamsAction(this, ModifyDataStreamsAction.INSTANCE).execute((ModifyDataStreamsAction.Request) request,
                    (ActionListener<AcknowledgedResponse>) listener);
        });
        actions.put(ResolveIndexAction.INSTANCE, (request, listener) -> {
            // org.codelibs.fesen.opensearch.action.admin.indices.resolve.ResolveIndexAction
            @SuppressWarnings("unchecked")
            final ActionListener<ResolveIndexAction.Response> actionListener = (ActionListener<ResolveIndexAction.Response>) listener;
            new HttpResolveIndexAction(this, ResolveIndexAction.INSTANCE).execute((ResolveIndexAction.Request) request, actionListener);
        });
    }

    @Override
    public AdminClient admin() {
        return new HttpAdminClient(super.admin());
    }

    /**
     * Returns information about the backend engine by accessing the root
     * endpoint. The result is cached after the first successful call.
     *
     * @return the engine information
     * @throws OpenSearchStatusException if the engine answers with a status other than 200
     * @throws OpenSearchException if the engine information cannot be retrieved for another reason, which is the cause
     */
    public EngineInfo getEngineInfo() {
        if (engineInfo != null) {
            return engineInfo;
        }

        synchronized (this) {
            if (engineInfo != null) {
                return engineInfo;
            }
            final int status;
            try (final CurlResponse response = getCurlRequest(Curl::get, "/").execute()) {
                status = response.getHttpStatusCode();
                if (status == 200) {
                    final Map<String, Object> content = response.getContent(res -> {
                        try (InputStream is = res.getContentAsStream()) {
                            return JsonXContent.jsonXContent
                                    .createParser(NamedXContentRegistry.EMPTY, LoggingDeprecationHandler.INSTANCE, is).map();
                        } catch (final Exception e) {
                            throw new CurlException("Failed to access the content.", e);
                        }
                    });
                    engineInfo = new EngineInfo(content);
                    return engineInfo;
                }
            } catch (final Exception e) {
                // the exception thrown below carries the cause to the caller
                logger.debug("Failed to access status.", e);
                throw new OpenSearchException("Unknown server info: {}", e, nodeManager.toNodeString());
            }
            final RestStatus restStatus = RestStatus.fromCode(status);
            throw new OpenSearchStatusException("Unknown server info: {}",
                    restStatus != null ? restStatus : RestStatus.INTERNAL_SERVER_ERROR, (Throwable) null, nodeManager.toNodeString());
        }
    }

    /**
     * Creates a Basic authentication header value from the fesen.username and
     * fesen.password settings.
     *
     * @param settings the client settings
     * @return the Basic authentication header value, or null if the username or password is not set
     */
    protected String createBasicAuthentication(final Settings settings) {
        final String username = settings.get("fesen.username");
        final String password = settings.get("fesen.password");
        if (username != null && password != null) {
            final String value = username + ":" + password;
            return "Basic " + java.util.Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
        }
        return null;
    }

    /**
     * Creates an SSL socket factory from the http.ssl settings.
     * http.ssl.certificate_authorities is a PEM file with the certificates to trust, and http.ssl.keystore.path
     * is a PKCS#12 or JKS file with the client certificate.
     * The default certificates of the JVM are trusted if the PEM file cannot be loaded.
     *
     * @param settings the client settings
     * @return the SSL socket factory, or null to use the default one of the JVM
     * @throws OpenSearchException if the key store cannot be loaded
     */
    protected SSLSocketFactory createSSLSocketFactory(final Settings settings) {
        final String certificateAuthorities = settings.get("http.ssl.certificate_authorities");
        final String keyStorePath = settings.get("http.ssl.keystore.path");
        if (logger.isDebugEnabled()) {
            logger.debug("http.ssl.certificate_authorities: {}, http.ssl.keystore.path: {}", certificateAuthorities, keyStorePath);
        }
        // null means the default of the JVM
        TrustManager[] trustManagers = null;
        if (certificateAuthorities != null) {
            try {
                trustManagers = createTrustManagers(certificateAuthorities);
            } catch (final Exception e) {
                logger.warn("Failed to load {}. The default certificates of the JVM are used.", certificateAuthorities, e);
            }
        }
        if (trustManagers == null && keyStorePath == null) {
            return null;
        }
        try {
            final KeyManager[] keyManagers =
                    keyStorePath != null ? createKeyManagers(keyStorePath, settings.get("http.ssl.keystore.password", "")) : null;
            final SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(keyManagers, trustManagers, null);
            return sslContext.getSocketFactory();
        } catch (final IOException | GeneralSecurityException e) {
            throw new OpenSearchException("Failed to load the http.ssl settings.", e);
        }
    }

    private TrustManager[] createTrustManagers(final String path) throws IOException, GeneralSecurityException {
        final KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
        keyStore.load(null, null);
        int index = 0;
        for (final Certificate certificate : readCertificates(path)) {
            keyStore.setCertificateEntry("ca" + index++, certificate);
        }
        if (keyStore.size() == 0) {
            throw new CertificateException("No certificate in " + path);
        }
        final TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(keyStore);
        return factory.getTrustManagers();
    }

    private Collection<? extends Certificate> readCertificates(final String path) throws IOException, GeneralSecurityException {
        final CertificateFactory factory = CertificateFactory.getInstance("X.509");
        final byte[] content;
        try (final InputStream in = new FileInputStream(path)) {
            content = in.readAllBytes();
        }
        try {
            return factory.generateCertificates(new ByteArrayInputStream(content));
        } catch (final CertificateException e) {
            // the file has something else, such as a private key: use the certificates before it
            final List<Certificate> certificates = new ArrayList<>();
            final InputStream in = new ByteArrayInputStream(content);
            try {
                while (true) {
                    certificates.add(factory.generateCertificate(in));
                }
            } catch (final CertificateException ignored) {
                if (certificates.isEmpty()) {
                    throw e;
                }
            }
            logger.warn("{} has data other than certificates. Only the first {} certificate(s) are used.", path, certificates.size());
            return certificates;
        }
    }

    private KeyManager[] createKeyManagers(final String path, final String password) throws IOException, GeneralSecurityException {
        final char[] chars = password.toCharArray();
        try {
            final KeyStore keyStore = KeyStore.getInstance(new File(path), chars);
            final KeyManagerFactory factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            factory.init(keyStore, chars);
            return factory.getKeyManagers();
        } catch (final IOException | GeneralSecurityException | IllegalArgumentException e) {
            throw new KeyStoreException("Failed to read the key store " + path, e);
        }
    }

    /**
     * Creates an HTTP proxy from the https.proxy_host/https.proxy_port or
     * http.proxy_host/http.proxy_port settings.
     *
     * @param settings the client settings
     * @return the proxy, or null if the proxy host or port is not configured
     */
    protected Proxy createProxy(final Settings settings) {
        final String host = getFromSettings(settings, "https.proxy_host", "http.proxy_host");
        final String port = getFromSettings(settings, "https.proxy_port", "http.proxy_port");
        if (host != null && port != null) {
            return new Proxy(Proxy.Type.HTTP, new InetSocketAddress(host, Integer.parseInt(port)));
        }
        return null;
    }

    /**
     * Creates a Proxy-Authorization header value from the
     * https.proxy_username/https.proxy_password or
     * http.proxy_username/http.proxy_password settings.
     *
     * @param settings the client settings
     * @return the proxy authentication header value, or null if the username or password is not set
     */
    protected String createProxyAuthentication(final Settings settings) {
        final String username = getFromSettings(settings, "https.proxy_username", "http.proxy_username");
        final String password = getFromSettings(settings, "https.proxy_password", "http.proxy_password");
        if (username != null && password != null) {
            final String value = username + ":" + password;
            return "Basic " + java.util.Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
        }
        return null;
    }

    /**
     * Returns the value of the first setting key if present, otherwise the
     * value of the second setting key.
     *
     * @param settings the client settings
     * @param key1 the preferred setting key
     * @param key2 the fallback setting key
     * @return the setting value, or null if neither key is set
     */
    protected String getFromSettings(final Settings settings, final String key1, final String key2) {
        final String value1 = settings.get(key1);
        if (value1 != null) {
            return value1;
        }
        return settings.get(key2);
    }

    @Override
    public void close() {
        try {
            nodeManager.close();
        } catch (final Exception e) {
            if (logger.isDebugEnabled()) {
                logger.debug("Failed to close node manager.", e);
            }
        }
        if (!threadPool.isShutdown()) {
            try {
                threadPool.shutdown();
                if (!threadPool.awaitTermination(60, TimeUnit.SECONDS)) {
                    if (logger.isWarnEnabled()) {
                        logger.warn("Thread pool did not terminate within 60 seconds. Forcing shutdown.");
                    }
                }
            } catch (final InterruptedException e) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Thread pool shutdown interrupted.", e);
                }
                Thread.currentThread().interrupt();
            } finally {
                threadPool.shutdownNow();
            }
        }
    }

    @Override
    protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(final ActionType<Response> action,
            final Request request, final ActionListener<Response> listener) {
        final BiConsumer<ActionRequest, ActionListener<?>> httpAction = actions.get(action);
        if (httpAction == null) {
            throw new UnsupportedOperationException("Action: " + action.name());
        }
        httpAction.accept(request, listener);
    }

    /**
     * Creates a curl request for the given HTTP method, path, and indices,
     * using the JSON content type.
     *
     * @param method the factory that creates a curl request for an HTTP method
     * @param path the request path appended after the indices
     * @param indices the target index names
     * @return the configured curl request
     */
    public CurlRequest getCurlRequest(final Function<String, CurlRequest> method, final String path, final String... indices) {
        return getCurlRequest(method, ContentType.JSON, path, indices);
    }

    /**
     * Creates a curl request for the given HTTP method, content type, path,
     * and indices. The request is bound to the node manager for failover.
     *
     * @param method the factory that creates a curl request for an HTTP method
     * @param contentType the content type of the request body
     * @param path the request path appended after the indices
     * @param indices the target index names
     * @return the configured curl request
     */
    public CurlRequest getCurlRequest(final Function<String, CurlRequest> method, final ContentType contentType, final String path,
            final String... indices) {
        return getPlainCurlRequest(s -> new FesenRequest(method.apply(null), nodeManager, s), contentType, path, indices);
    }

    /**
     * Creates a curl request from the given request creator and applies the
     * configured options such as content type, authentication, SSL,
     * compression, proxy, and registered request builders.
     *
     * @param requestCreator the function that creates a curl request from the built path
     * @param contentType the content type of the request body
     * @param path the request path appended after the indices
     * @param indices the target index names
     * @return the configured curl request
     */
    public CurlRequest getPlainCurlRequest(final Function<String, CurlRequest> requestCreator, final ContentType contentType,
            final String path, final String... indices) {
        final StringBuilder buf = new StringBuilder(100);
        if (indices.length > 0) {
            buf.append('/').append(UrlUtils.joinAndEncode(",", indices));
        }
        if (path != null) {
            buf.append(path);
        }
        CurlRequest request = requestCreator.apply(buf.toString()).header("Content-Type", contentType.getString()).threadPool(threadPool);
        if (connectionTimeout > 0 || socketTimeout > 0) {
            request.timeout(connectionTimeout, socketTimeout);
        }
        final Map<String, String> headers = requestHeaders().get();
        headers.forEach(request::header);
        if (basicAuth != null && !headers.containsKey("Authorization")) {
            request.header("Authorization", basicAuth);
        }
        if (sslSocketFactory != null) {
            request.sslSocketFactory(sslSocketFactory);
        }
        if (compression) {
            request.compression("gzip");
        }
        if (proxy != null) {
            request.proxy(proxy);
            if (proxyAuth != null) {
                request.header("Proxy-Authorization", proxyAuth);
            }
        }
        for (final UnaryOperator<CurlRequest> builder : requestBuilderList) {
            request = builder.apply(request);
        }
        return request;
    }

    /**
     * Extends the read timeout of a request that the server answers only after a wait, so that the
     * http.socket_timeout setting does not cut it off.
     *
     * @param request the request to change
     * @param wait how long the server may wait before it answers, or null if there is no limit
     */
    public void extendReadTimeout(final CurlRequest request, final TimeValue wait) {
        if (socketTimeout > 0) {
            final long readTimeout = wait == null || wait.millis() < 0 ? 0 : Math.min(socketTimeout + wait.millis(), Integer.MAX_VALUE);
            request.timeout(connectionTimeout, (int) readTimeout);
        }
    }

    /**
     * Creates the thread pool used to execute HTTP requests. The parallelism
     * is taken from the thread_pool.http.size or processors setting, and the
     * async mode from the thread_pool.http.async setting.
     *
     * @param settings the client settings
     * @return the created thread pool
     */
    protected ForkJoinPool createThreadPool(final Settings settings) {
        final int parallelism =
                settings.getAsInt("thread_pool.http.size", settings.getAsInt("processors", Runtime.getRuntime().availableProcessors()));
        final boolean asyncMode = settings.getAsBoolean("thread_pool.http.async", false);
        return new ForkJoinPool(parallelism, WorkerThread::new, (t, e) -> logger.warn("An exception has been raised by {}", t.getName(), e),
                asyncMode);
    }

    /**
     * Returns the default named XContent entries used to parse aggregation
     * responses.
     *
     * @return the default named XContent entries
     */
    protected List<NamedXContentRegistry.Entry> getDefaultNamedXContents() {
        // SearchModule.getNamedXContents() requires too many dependencies to instantiate.
        // Maintain the aggregation parser mappings manually.
        final Map<String, ContextParser<Object, ? extends Aggregation>> map = new HashMap<>();
        map.put(CardinalityAggregationBuilder.NAME, (p, c) -> ParsedCardinality.fromXContent(p, (String) c));
        map.put("hdr_percentiles", (p, c) -> ParsedHDRPercentiles.fromXContent(p, (String) c));
        map.put("hdr_percentile_ranks", (p, c) -> ParsedHDRPercentileRanks.fromXContent(p, (String) c));
        map.put("tdigest_percentiles", (p, c) -> ParsedTDigestPercentiles.fromXContent(p, (String) c));
        map.put("tdigest_percentile_ranks", (p, c) -> ParsedTDigestPercentileRanks.fromXContent(p, (String) c));
        map.put(PercentilesBucketPipelineAggregationBuilder.NAME, (p, c) -> ParsedPercentilesBucket.fromXContent(p, (String) c));
        map.put(MinAggregationBuilder.NAME, (p, c) -> ParsedMin.fromXContent(p, (String) c));
        map.put(MaxAggregationBuilder.NAME, (p, c) -> ParsedMax.fromXContent(p, (String) c));
        map.put(SumAggregationBuilder.NAME, (p, c) -> ParsedSum.fromXContent(p, (String) c));
        map.put(AvgAggregationBuilder.NAME, (p, c) -> ParsedAvg.fromXContent(p, (String) c));
        map.put(WeightedAvgAggregationBuilder.NAME, (p, c) -> ParsedWeightedAvg.fromXContent(p, (String) c));
        map.put(MedianAbsoluteDeviationAggregationBuilder.NAME, (p, c) -> ParsedMedianAbsoluteDeviation.fromXContent(p, (String) c));
        map.put(ValueCountAggregationBuilder.NAME, (p, c) -> ParsedValueCount.fromXContent(p, (String) c));
        map.put(InternalSimpleValue.NAME, (p, c) -> ParsedSimpleValue.fromXContent(p, (String) c));
        map.put(DerivativePipelineAggregationBuilder.NAME, (p, c) -> ParsedDerivative.fromXContent(p, (String) c));
        map.put(InternalBucketMetricValue.NAME, (p, c) -> ParsedBucketMetricValue.fromXContent(p, (String) c));
        map.put(StatsAggregationBuilder.NAME, (p, c) -> ParsedStats.fromXContent(p, (String) c));
        map.put(StatsBucketPipelineAggregationBuilder.NAME, (p, c) -> ParsedStatsBucket.fromXContent(p, (String) c));
        map.put(ExtendedStatsAggregationBuilder.NAME, (p, c) -> ParsedExtendedStats.fromXContent(p, (String) c));
        map.put(ExtendedStatsBucketPipelineAggregationBuilder.NAME, (p, c) -> ParsedExtendedStatsBucket.fromXContent(p, (String) c));
        map.put(GeoCentroidAggregationBuilder.NAME, (p, c) -> ParsedGeoCentroid.fromXContent(p, (String) c));
        map.put(HistogramAggregationBuilder.NAME, (p, c) -> ParsedHistogram.fromXContent(p, (String) c));
        map.put(DateHistogramAggregationBuilder.NAME, (p, c) -> ParsedDateHistogram.fromXContent(p, (String) c));
        map.put(AutoDateHistogramAggregationBuilder.NAME, (p, c) -> ParsedAutoDateHistogram.fromXContent(p, (String) c));
        map.put(VariableWidthHistogramAggregationBuilder.NAME, (p, c) -> ParsedVariableWidthHistogram.fromXContent(p, (String) c));
        map.put(StringTerms.NAME, (p, c) -> ParsedStringTerms.fromXContent(p, (String) c));
        map.put(LongTerms.NAME, (p, c) -> ParsedLongTerms.fromXContent(p, (String) c));
        map.put(DoubleTerms.NAME, (p, c) -> ParsedDoubleTerms.fromXContent(p, (String) c));
        map.put(UnsignedLongTerms.NAME, (p, c) -> ParsedUnsignedLongTerms.fromXContent(p, (String) c));
        map.put(MultiTermsAggregationBuilder.NAME, (p, c) -> ParsedMultiTerms.fromXContent(p, (String) c));
        map.put(ParsedLongRareTerms.NAME, (p, c) -> ParsedLongRareTerms.fromXContent(p, (String) c));
        map.put(ParsedStringRareTerms.NAME, (p, c) -> ParsedStringRareTerms.fromXContent(p, (String) c));
        map.put(MissingAggregationBuilder.NAME, (p, c) -> ParsedMissing.fromXContent(p, (String) c));
        map.put(NestedAggregationBuilder.NAME, (p, c) -> ParsedNested.fromXContent(p, (String) c));
        map.put(ReverseNestedAggregationBuilder.NAME, (p, c) -> ParsedReverseNested.fromXContent(p, (String) c));
        map.put(GlobalAggregationBuilder.NAME, (p, c) -> ParsedGlobal.fromXContent(p, (String) c));
        map.put(FilterAggregationBuilder.NAME, (p, c) -> ParsedFilter.fromXContent(p, (String) c));
        map.put(InternalSampler.PARSER_NAME, (p, c) -> ParsedSampler.fromXContent(p, (String) c));
        map.put(RangeAggregationBuilder.NAME, (p, c) -> ParsedRange.fromXContent(p, (String) c));
        map.put(DateRangeAggregationBuilder.NAME, (p, c) -> ParsedDateRange.fromXContent(p, (String) c));
        map.put(GeoDistanceAggregationBuilder.NAME, (p, c) -> ParsedGeoDistance.fromXContent(p, (String) c));
        map.put(FiltersAggregationBuilder.NAME, (p, c) -> ParsedFilters.fromXContent(p, (String) c));
        map.put(AdjacencyMatrixAggregationBuilder.NAME, (p, c) -> ParsedAdjacencyMatrix.fromXContent(p, (String) c));
        map.put(SignificantLongTerms.NAME, (p, c) -> ParsedSignificantLongTerms.fromXContent(p, (String) c));
        map.put(SignificantStringTerms.NAME, (p, c) -> ParsedSignificantStringTerms.fromXContent(p, (String) c));
        map.put(ScriptedMetricAggregationBuilder.NAME, (p, c) -> ParsedScriptedMetric.fromXContent(p, (String) c));
        map.put(IpRangeAggregationBuilder.NAME, (p, c) -> ParsedBinaryRange.fromXContent(p, (String) c));
        map.put(TopHitsAggregationBuilder.NAME, (p, c) -> ParsedTopHits.fromXContent(p, (String) c));
        map.put(CompositeAggregationBuilder.NAME, (p, c) -> ParsedComposite.fromXContent(p, (String) c));

        return Stream.concat(
                map.entrySet().stream()
                        .map(entry -> new NamedXContentRegistry.Entry(Aggregation.class, new ParseField(entry.getKey()), entry.getValue())),
                Stream.of(
                        new NamedXContentRegistry.Entry(Suggest.Suggestion.class, new ParseField(TermSuggestionBuilder.SUGGESTION_NAME),
                                (p, c) -> TermSuggestion.fromXContent(p, (String) c)),
                        new NamedXContentRegistry.Entry(Suggest.Suggestion.class, new ParseField(PhraseSuggestionBuilder.SUGGESTION_NAME),
                                (p, c) -> PhraseSuggestion.fromXContent(p, (String) c)),
                        new NamedXContentRegistry.Entry(Suggest.Suggestion.class,
                                new ParseField(CompletionSuggestionBuilder.SUGGESTION_NAME),
                                (p, c) -> CompletionSuggestion.fromXContent(p, (String) c))))
                .toList();
    }

    /**
     * Returns the named XContent entries provided by
     * {@link NamedXContentProvider} services discovered via the service loader.
     *
     * @return the named XContent entries from service providers
     */
    protected List<NamedXContentRegistry.Entry> getProvidedNamedXContents() {
        final List<NamedXContentRegistry.Entry> entries = new ArrayList<>();
        for (final NamedXContentProvider service : ServiceLoader.load(NamedXContentProvider.class)) {
            entries.addAll(service.getNamedXContentParsers());
        }
        return entries;
    }

    /**
     * Returns the registry of named XContent parsers used by this client.
     *
     * @return the named XContent registry
     */
    public NamedXContentRegistry getNamedXContentRegistry() {
        return namedXContentRegistry;
    }

    /**
     * Adds an operator that customizes each curl request before it is sent.
     *
     * @param builder the operator applied to each curl request
     */
    public void addRequestBuilder(final UnaryOperator<CurlRequest> builder) {
        requestBuilderList.add(builder);
    }

    /**
     * A worker thread for the HTTP request thread pool, named "eshttp".
     */
    protected static class WorkerThread extends ForkJoinWorkerThread {
        /**
         * Creates a new worker thread for the given pool.
         *
         * @param pool the fork-join pool this thread works in
         */
        protected WorkerThread(final ForkJoinPool pool) {
            super(pool);
            setName("eshttp");
        }
    }

}
