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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.codelibs.fesen.client.util.XContentUtils;
import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.action.admin.cluster.shards.ClusterSearchShardsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.state.ClusterStateRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.recovery.RecoveryResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresAction;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresRequest;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresResponse;
import org.codelibs.fesen.opensearch.action.admin.indices.shards.IndicesShardStoresResponse.StoreStatus;
import org.codelibs.fesen.opensearch.cluster.ClusterState;
import org.codelibs.fesen.opensearch.cluster.block.ClusterBlock;
import org.codelibs.fesen.opensearch.cluster.block.ClusterBlockLevel;
import org.codelibs.fesen.opensearch.cluster.metadata.IndexMetadata;
import org.codelibs.fesen.opensearch.cluster.node.DiscoveryNode;
import org.codelibs.fesen.opensearch.cluster.routing.RecoverySource;
import org.codelibs.fesen.opensearch.cluster.routing.ShardRouting;
import org.codelibs.fesen.opensearch.cluster.routing.ShardRoutingState;
import org.codelibs.fesen.opensearch.cluster.routing.UnassignedInfo;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.common.xcontent.XContentHelper;
import org.codelibs.fesen.opensearch.common.xcontent.XContentType;
import org.codelibs.fesen.opensearch.common.xcontent.json.JsonXContent;
import org.codelibs.fesen.opensearch.core.common.bytes.BytesArray;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContent;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.index.query.WrapperQueryBuilder;
import org.codelibs.fesen.opensearch.indices.recovery.RecoveryState;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Tests the responses about the shards with the responses of real engines, which are trimmed.
 */
class ShardResponsesTest {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(10);

    private static final String NODE_A = "Y1GxoG2XSuSL14WQR57GmQ";

    private static final String NODE_B = "l9jc82vwSdK2omBEFAwJFA";

    /** OpenSearch 3: a new primary, its replica, and a primary that is being relocated. */
    private static final String RECOVERY = """
            {"peer": {"shards": [{"id": 0, "type": "EMPTY_STORE", "stage": "DONE", "primary": true, "start_time_in_millis": 1798209152127,
                "stop_time_in_millis": 1798209152149, "total_time_in_millis": 21, "source": {},
                "target": {"id": "l9jc82vwSdK2omBEFAwJFA", "host": "172.20.0.3", "transport_address": "172.20.0.3:9300", "ip": "172.20.0.3",
                 "name": "node_b"},
                "index": {"size": {"total_in_bytes": 0, "reused_in_bytes": 0, "recovered_in_bytes": 0, "percent": "0.0%"},
                 "files": {"total": 0, "reused": 0, "recovered": 0, "percent": "0.0%"}, "total_time_in_millis": 8,
                 "source_throttle_time_in_millis": 0, "target_throttle_time_in_millis": 0},
                "translog": {"recovered": 0, "total": 0, "percent": "100.0%", "total_on_start": 0, "total_time_in_millis": 6},
                "verify_index": {"check_index_time_in_millis": 0, "total_time_in_millis": 0}},
               {"id": 0, "type": "PEER", "stage": "DONE", "primary": false, "start_time_in_millis": 1798209152336,
                "stop_time_in_millis": 1798209153387, "total_time_in_millis": 1051,
                "source": {"id": "l9jc82vwSdK2omBEFAwJFA", "host": "172.20.0.3", "transport_address": "172.20.0.3:9300", "ip": "172.20.0.3",
                 "name": "node_b"},
                "target": {"id": "Y1GxoG2XSuSL14WQR57GmQ", "host": "172.20.0.2", "transport_address": "172.20.0.2:9300", "ip": "172.20.0.2",
                 "name": "node_a"},
                "index": {"size": {"total_in_bytes": 4451, "reused_in_bytes": 0, "recovered_in_bytes": 4451, "percent": "100.0%"},
                 "files": {"total": 4, "reused": 0, "recovered": 4, "percent": "100.0%"}, "total_time_in_millis": 17,
                 "source_throttle_time_in_millis": 0, "target_throttle_time_in_millis": 0},
                "translog": {"recovered": 0, "total": 0, "percent": "100.0%", "total_on_start": 0, "total_time_in_millis": 22},
                "verify_index": {"check_index_time_in_millis": 0, "total_time_in_millis": 0}}]},
             "move": {"shards": [{"id": 0, "type": "PEER", "stage": "INDEX", "primary": true, "start_time_in_millis": 1798209222058,
                "total_time_in_millis": 4092,
                "source": {"id": "l9jc82vwSdK2omBEFAwJFA", "host": "172.20.0.3", "transport_address": "172.20.0.3:9300", "ip": "172.20.0.3",
                 "name": "node_b"},
                "target": {"id": "Y1GxoG2XSuSL14WQR57GmQ", "host": "172.20.0.2", "transport_address": "172.20.0.2:9300", "ip": "172.20.0.2",
                 "name": "node_a"},
                "index": {"size": {"total_in_bytes": 2433731, "reused_in_bytes": 0, "recovered_in_bytes": 1236, "percent": "0.1%"},
                 "files": {"total": 4, "reused": 0, "recovered": 3, "percent": "75.0%"}, "total_time_in_millis": 3545,
                 "source_throttle_time_in_millis": 44, "target_throttle_time_in_millis": 0},
                "translog": {"recovered": 0, "total": 0, "percent": "100.0%", "total_on_start": 0, "total_time_in_millis": 0},
                "verify_index": {"check_index_time_in_millis": 0, "total_time_in_millis": 0}}]}}""";

    /** OpenSearch 3: a recovery with the files. */
    private static final String RECOVERY_DETAILED = """
            {"peer": {"shards": [{"id": 0, "type": "PEER", "stage": "DONE", "primary": false, "start_time_in_millis": 1798209152336,
                "stop_time_in_millis": 1798209153387, "total_time_in_millis": 1051,
                "source": {"id": "l9jc82vwSdK2omBEFAwJFA", "host": "172.20.0.3", "transport_address": "172.20.0.3:9300", "ip": "172.20.0.3",
                 "name": "node_b"},
                "target": {"id": "Y1GxoG2XSuSL14WQR57GmQ", "host": "172.20.0.2", "transport_address": "172.20.0.2:9300", "ip": "172.20.0.2",
                 "name": "node_a"},
                "index": {"size": {"total_in_bytes": 4451, "reused_in_bytes": 0, "recovered_in_bytes": 4451, "percent": "100.0%"},
                 "files": {"total": 4, "reused": 0, "recovered": 4, "percent": "100.0%",
                  "details": [{"name": "_0.cfe", "length_in_bytes": 506, "reused": false, "recovered_in_bytes": 506},
                   {"name": "_0.si", "length_in_bytes": 335, "reused": false, "recovered_in_bytes": 335},
                   {"name": "_0.cfs", "length_in_bytes": 3292, "reused": false, "recovered_in_bytes": 3292},
                   {"name": "segments_3", "length_in_bytes": 318, "reused": false, "recovered_in_bytes": 318}]},
                 "total_time_in_millis": 17, "source_throttle_time_in_millis": 0, "target_throttle_time_in_millis": 0},
                "translog": {"recovered": 0, "total": 0, "percent": "100.0%", "total_on_start": 0, "total_time_in_millis": 22},
                "verify_index": {"check_index_time_in_millis": 0, "total_time_in_millis": 0}}]}}""";

    /** Elasticsearch 9: a restored shard. */
    private static final String RECOVERY_ELASTICSEARCH =
            """
                    {"restored": {"shards": [{"id": 0, "type": "SNAPSHOT", "stage": "DONE", "primary": true, "start_time_in_millis": 1798209279534,
                        "stop_time_in_millis": 1798209279576, "total_time_in_millis": 42,
                        "source": {"repository": "r", "snapshot": "s", "version": "9.5.6-9.5.9", "index": "shards_a",
                         "restoreUUID": "uRUIcWjZSNOQYey5w7VT1g"},
                        "target": {"id": "WRabNNOqRzGBdoBQeNo1Tg", "host": "172.17.0.7", "transport_address": "172.17.0.7:9300", "ip": "172.17.0.7",
                         "name": "92e9ed8463f7"},
                        "index": {"size": {"total_in_bytes": 5187, "reused_in_bytes": 0, "recovered_in_bytes": 5187, "recovered_from_snapshot_in_bytes": 0,
                          "percent": "100.0%"},
                         "files": {"total": 4, "reused": 0, "recovered": 4, "percent": "100.0%"}, "total_time_in_millis": 26,
                         "source_throttle_time_in_millis": 0, "target_throttle_time_in_millis": 0},
                        "translog": {"recovered": 0, "total": 0, "percent": "100.0%", "total_on_start": 0, "total_time_in_millis": 9},
                        "verify_index": {"check_index_time_in_millis": 0, "total_time_in_millis": 0}}]}}""";

    /** OpenSearch 3: a node that does not respond and a store that is broken. */
    private static final String SHARD_STORES =
            """
                    {"failures": [{"node": "Y1GxoG2XSuSL14WQR57GmQ", "shard": 0, "index": "peer", "status": "INTERNAL_SERVER_ERROR",
                       "reason": {"type": "node_disconnected_exception",
                        "reason": "[node_a][172.20.0.2:9300][internal:gateway/local/started_shards[n]] disconnected"}}],
                     "indices": {"peer": {"shards": {"0": {"stores": [{"l9jc82vwSdK2omBEFAwJFA": {"name": "node_b", "ephemeral_id": "nhV0PFHdQbSybyPCtGtvVw", "transport_address": "172.20.0.3:9300",
                            "attributes": {"shard_indexing_pressure_enabled": "true"}},
                           "allocation_id": "dL-SHFgUSYS9x0aC8tXCGw", "allocation": "primary"}]}}},
                      "broken": {"shards": {"0": {"stores": [{"l9jc82vwSdK2omBEFAwJFA": {"name": "node_b", "ephemeral_id": "nhV0PFHdQbSybyPCtGtvVw", "transport_address": "172.20.0.3:9300",
                            "attributes": {"shard_indexing_pressure_enabled": "true"}},
                           "allocation_id": "DhmZQtViT5-FzIymIWPpWA", "allocation": "unused",
                           "store_exception": {"type": "corrupt_index_exception",
                            "reason": "Format version is not supported (resource=preexisting_corruption)",
                            "caused_by": {"type": "index_format_too_old_exception", "reason": "Format version is not supported"}}}]}}}}}""";

    /** OpenSearch 3: a shard that is being relocated. */
    private static final String SEARCH_SHARDS =
            """
                    {"nodes": {"l9jc82vwSdK2omBEFAwJFA": {"name": "node_b", "ephemeral_id": "nhV0PFHdQbSybyPCtGtvVw", "transport_address": "172.20.0.3:9300",
                       "attributes": {"shard_indexing_pressure_enabled": "true"}},
                      "Y1GxoG2XSuSL14WQR57GmQ": {"name": "node_a", "ephemeral_id": "bkRrSoipT0KXA41nMvbBgw", "transport_address": "172.20.0.2:9300",
                       "attributes": {"shard_indexing_pressure_enabled": "true"}}},
                     "indices": {"move": {}},
                     "shards": [[{"state": "RELOCATING", "primary": true, "searchOnly": false, "node": "l9jc82vwSdK2omBEFAwJFA",
                        "relocating_node": "Y1GxoG2XSuSL14WQR57GmQ", "shard": 0, "index": "move",
                        "allocation_id": {"id": "O4W83iOfQk26i0MDZboAJg", "relocation_id": "zrx0mJYVTfGrjDY5l1AflA"}},
                       {"state": "INITIALIZING", "primary": true, "searchOnly": false, "node": "Y1GxoG2XSuSL14WQR57GmQ",
                        "relocating_node": "l9jc82vwSdK2omBEFAwJFA", "shard": 0, "index": "move", "recovery_source": {"type": "PEER"},
                        "allocation_id": {"id": "zrx0mJYVTfGrjDY5l1AflA", "relocation_id": "O4W83iOfQk26i0MDZboAJg"}}]]}""";

    /** Elasticsearch 9: an alias with a filter. */
    private static final String SEARCH_SHARDS_ELASTICSEARCH =
            """
                    {"nodes": {"WRabNNOqRzGBdoBQeNo1Tg": {"name": "92e9ed8463f7", "ephemeral_id": "uyvKrQXfS4eCff7Yaren2A", "transport_address": "172.17.0.7:9300",
                       "external_id": "92e9ed8463f7",
                       "attributes": {"ml.max_jvm_size": "536870912", "ml.allocated_processors_double": "16.0", "ml.allocated_processors": "16",
                        "ml.machine_memory": "2147483648", "transform.config_version": "10.0.0", "xpack.installed": "true",
                        "ml.config_version": "12.0.0"},
                       "roles": ["data",
                        "data_cold",
                        "data_content",
                        "data_frozen",
                        "data_hot",
                        "data_warm",
                        "ingest",
                        "master",
                        "ml",
                        "remote_cluster_client",
                        "transform"],
                       "version": "9.5.9", "min_index_version": 8000099, "max_index_version": 9111002}},
                     "indices": {"shards_a": {"aliases": ["al_filter"], "filter": {"term": {"t": {"value": "x"}}}}},
                     "shards": [[{"state": "STARTED", "primary": true, "node": "WRabNNOqRzGBdoBQeNo1Tg", "relocating_node": null, "shard": 0,
                        "index": "shards_a", "allocation_id": {"id": "IYQIw41HRtu5XoQmwchKbw"},
                        "relocation_failure_info": {"failed_attempts": 0}}],
                      [{"state": "STARTED", "primary": true, "node": "WRabNNOqRzGBdoBQeNo1Tg", "relocating_node": null, "shard": 1,
                        "index": "shards_a", "allocation_id": {"id": "Q3R85aP3TnqG1jcI2oSXCw"},
                        "relocation_failure_info": {"failed_attempts": 0}}]]}""";

    /** OpenSearch 3: a shard with a replica and a shard that cannot be allocated. */
    private static final String CLUSTER_STATE =
            """
                    {"cluster_name": "shards", "cluster_uuid": "j-9uuJbrTXuIcaz_W-YfXg", "version": 25,
                     "state_uuid": "qhZrqbyJSj24wECPgcSl-w", "master_node": "l9jc82vwSdK2omBEFAwJFA",
                     "blocks": {"indices": {"peer": {"8": {"description": "index write (api)", "retryable": false, "levels": ["write"]}}}},
                     "nodes": {"l9jc82vwSdK2omBEFAwJFA": {"name": "node_b", "ephemeral_id": "nhV0PFHdQbSybyPCtGtvVw", "transport_address": "172.20.0.3:9300",
                       "attributes": {"shard_indexing_pressure_enabled": "true"}},
                      "Y1GxoG2XSuSL14WQR57GmQ": {"name": "node_a", "ephemeral_id": "bkRrSoipT0KXA41nMvbBgw", "transport_address": "172.20.0.2:9300",
                       "attributes": {"shard_indexing_pressure_enabled": "true"}}},
                     "metadata": {"cluster_uuid": "j-9uuJbrTXuIcaz_W-YfXg", "cluster_uuid_committed": false,
                      "cluster_coordination": {"term": 1, "last_committed_config": ["l9jc82vwSdK2omBEFAwJFA"], "last_accepted_config": ["l9jc82vwSdK2omBEFAwJFA"],
                       "voting_config_exclusions": []},
                      "templates": {"tpl_l": {"order": 3, "index_patterns": ["yy*"], "settings": {"index": {"number_of_replicas": "0"}},
                        "mappings": {"_doc": {"properties": {"a": {"type": "text"}}}}, "aliases": {"yya": {}}}},
                      "indices": {"broken": {"version": 9, "mapping_version": 2, "settings_version": 3, "aliases_version": 1, "routing_num_shards": 1024,
                        "state": "open",
                        "settings": {"index": {"replication": {"type": "DOCUMENT"}, "allocation": {"max_retries": "1"}, "number_of_shards": "1",
                          "provided_name": "broken", "creation_date": "1798209153669", "number_of_replicas": "0",
                          "uuid": "QHSvszEqSZipBZQxyv78aA", "version": {"created": "137317927"}}},
                        "mappings": {"_doc": {"properties": {"t": {"type": "text", "fields": {"keyword": {"ignore_above": 256, "type": "keyword"}}}}}},
                        "aliases": [], "primary_terms": {"0": 3}, "primary_terms_map": {"0": 3},
                        "in_sync_allocations": {"0": ["DhmZQtViT5-FzIymIWPpWA"]}, "rollover_info": {}, "system": false,
                        "ingestion_status": {"is_paused": false},
                        "split_shards_metadata": {"num_of_root_shards": 1, "max_shard_id": 0, "active_shard_ids": [0], "root_shards_to_all_children": {},
                         "parent_to_child_shards": {}}},
                       "peer": {"version": 6, "mapping_version": 1, "settings_version": 2, "aliases_version": 1, "routing_num_shards": 1024,
                        "state": "open",
                        "settings": {"index": {"replication": {"type": "DOCUMENT"}, "number_of_shards": "1", "provided_name": "peer",
                          "creation_date": "1798209152089", "number_of_replicas": "1", "uuid": "w5nhwZpMTbe-YSed9s1WSA",
                          "version": {"created": "137317927"}, "blocks": {"write": "true"}}},
                        "mappings": {"_doc": {"properties": {"t": {"type": "keyword"}}}}, "aliases": ["peer_filter"],
                        "primary_terms": {"0": 1}, "primary_terms_map": {"0": 1},
                        "in_sync_allocations": {"0": ["dL-SHFgUSYS9x0aC8tXCGw", "5ngPbQjmQBaxXUbQ4SF3UA"]}, "rollover_info": {},
                        "system": false, "ingestion_status": {"is_paused": false},
                        "split_shards_metadata": {"num_of_root_shards": 1, "max_shard_id": 0, "active_shard_ids": [0], "root_shards_to_all_children": {},
                         "parent_to_child_shards": {}}}},
                      "index-graveyard": {"tombstones": []}},
                     "routing_table": {"indices": {"broken": {"shards": {"0": [{"state": "UNASSIGNED", "primary": true, "searchOnly": false, "node": null, "relocating_node": null, "shard": 0,
                           "index": "broken", "recovery_source": {"type": "EXISTING_STORE", "bootstrap_new_history_uuid": false},
                           "unassigned_info": {"reason": "ALLOCATION_FAILED", "at": "2026-12-25T14:32:34.219Z", "failed_attempts": 1,
                            "failed_nodes": ["l9jc82vwSdK2omBEFAwJFA"], "delayed": false,
                            "details": "failed shard on node [l9jc82vwSdK2omBEFAwJFA]: failed recovery",
                            "allocation_status": "no_valid_shard_copy"}}]}},
                       "peer": {"shards": {"0": [{"state": "STARTED", "primary": true, "searchOnly": false, "node": "l9jc82vwSdK2omBEFAwJFA",
                           "relocating_node": null, "shard": 0, "index": "peer", "allocation_id": {"id": "dL-SHFgUSYS9x0aC8tXCGw"}},
                          {"state": "STARTED", "primary": false, "searchOnly": false, "node": "Y1GxoG2XSuSL14WQR57GmQ",
                           "relocating_node": null, "shard": 0, "index": "peer", "allocation_id": {"id": "5ngPbQjmQBaxXUbQ4SF3UA"}}]}}}}}""";

    /** Elasticsearch 9. */
    private static final String CLUSTER_STATE_ELASTICSEARCH =
            """
                    {"cluster_name": "docker-cluster", "cluster_uuid": "wYX_uVcyTQqFlxzLUnAkhw", "version": 40,
                     "state_uuid": "5fi4IGOuTVuFt7udIO45xw", "master_node": "WRabNNOqRzGBdoBQeNo1Tg",
                     "blocks": {"indices": {"shards_a": {"8": {"description": "index write (api)", "retryable": false, "levels": ["write"]}}}},
                     "nodes": {"WRabNNOqRzGBdoBQeNo1Tg": {"name": "92e9ed8463f7", "ephemeral_id": "uyvKrQXfS4eCff7Yaren2A", "transport_address": "172.17.0.7:9300",
                       "external_id": "92e9ed8463f7",
                       "attributes": {"ml.max_jvm_size": "536870912", "ml.allocated_processors_double": "16.0", "ml.allocated_processors": "16",
                        "ml.machine_memory": "2147483648", "transform.config_version": "10.0.0", "xpack.installed": "true",
                        "ml.config_version": "12.0.0"},
                       "roles": ["data",
                        "data_cold",
                        "data_content",
                        "data_frozen",
                        "data_hot",
                        "data_warm",
                        "ingest",
                        "master",
                        "ml",
                        "remote_cluster_client",
                        "transform"],
                       "version": "9.5.9", "min_index_version": 8000099, "max_index_version": 9111002}},
                     "metadata": {"cluster_uuid": "wYX_uVcyTQqFlxzLUnAkhw", "cluster_uuid_committed": true,
                      "cluster_coordination": {"term": 1, "last_committed_config": ["WRabNNOqRzGBdoBQeNo1Tg"], "last_accepted_config": ["WRabNNOqRzGBdoBQeNo1Tg"],
                       "voting_config_exclusions": []},
                      "templates": {"tpl_l": {"order": 3, "index_patterns": ["yy*"], "settings": {"index": {"number_of_replicas": "0"}},
                        "mappings": {"_doc": {"properties": {"a": {"type": "text"}}}}, "aliases": {"yya": {}}}},
                      "indices": {"shards_a": {"version": 6, "transport_version": "9458024", "mapping_version": 1, "settings_version": 3, "aliases_version": 1,
                        "routing_num_shards": 1024, "state": "open",
                        "settings": {"index": {"routing": {"allocation": {"include": {"_tier_preference": "data_content"}}}, "verified_read_only": "true",
                          "number_of_shards": "2", "blocks": {"write": "true"}, "provided_name": "shards_a",
                          "creation_date": "1798209278334", "number_of_replicas": "1", "uuid": "JUyFCDxDT66mRbxebX563w",
                          "version": {"created": "9111002"}}},
                        "mappings": {"_doc": {"properties": {"t": {"type": "keyword"}}}}, "aliases": ["al_filter", "al_plain"],
                        "primary_terms": {"0": 1, "1": 1},
                        "in_sync_allocations": {"1": ["Q3R85aP3TnqG1jcI2oSXCw"], "0": ["IYQIw41HRtu5XoQmwchKbw"]}, "rollover_info": {},
                        "mappings_updated_version": 9111002, "system": false, "timestamp_range": {"unknown": true},
                        "event_ingested_range": {"unknown": true}}}},
                     "routing_table": {"indices": {"shards_a": {"shards": {"0": [{"state": "STARTED", "primary": true, "node": "WRabNNOqRzGBdoBQeNo1Tg", "relocating_node": null, "shard": 0,
                           "index": "shards_a", "allocation_id": {"id": "IYQIw41HRtu5XoQmwchKbw"},
                           "relocation_failure_info": {"failed_attempts": 0}},
                          {"state": "UNASSIGNED", "primary": false, "node": null, "relocating_node": null, "shard": 0,
                           "index": "shards_a", "recovery_source": {"type": "PEER"},
                           "unassigned_info": {"reason": "INDEX_CREATED", "at": "2026-12-25T14:34:38.343Z", "delayed": false,
                            "allocation_status": "no_attempt"},
                           "relocation_failure_info": {"failed_attempts": 0}}],
                         "1": [{"state": "STARTED", "primary": true, "node": "WRabNNOqRzGBdoBQeNo1Tg", "relocating_node": null, "shard": 1,
                           "index": "shards_a", "allocation_id": {"id": "Q3R85aP3TnqG1jcI2oSXCw"},
                           "relocation_failure_info": {"failed_attempts": 0}},
                          {"state": "UNASSIGNED", "primary": false, "node": null, "relocating_node": null, "shard": 1,
                           "index": "shards_a", "recovery_source": {"type": "PEER"},
                           "unassigned_info": {"reason": "INDEX_CREATED", "at": "2026-12-25T14:34:38.343Z", "delayed": false,
                            "allocation_status": "no_attempt"},
                           "relocation_failure_info": {"failed_attempts": 0}}]}}}}}""";

    private static StubServer server;

    private static HttpClient client;

    @BeforeAll
    static void setUp() throws IOException {
        server = new StubServer();
        client = server.newClient();
    }

    @AfterAll
    static void tearDown() {
        client.close();
        server.close();
    }

    @Test
    void test_recovery() {
        // everything that the class writes is the same as in the response
        final RecoveryResponse response = recovery(RECOVERY);
        assertEquals(3, response.getTotalShards());
        assertEquals(3, response.getSuccessfulShards());
        assertTrue(response.hasRecoveries());
        assertEquals(toMap(RECOVERY), toMap(XContentUtils.toJson(response)));

        final RecoveryState move = response.shardRecoveryStates().get("move").get(0);
        assertEquals("move", move.getShardId().getIndexName());
        assertEquals(RecoveryState.Stage.INDEX, move.getStage());
        assertEquals(RecoverySource.Type.PEER, move.getRecoverySource().getType());
        assertTrue(move.getPrimary());
        assertEquals(NODE_B, move.getSourceNode().getId());
        assertEquals(NODE_A, move.getTargetNode().getId());
        assertEquals(2433731, move.getIndex().totalBytes());
        assertEquals(0, move.getTranslog().recoveredOperations());
        assertEquals(0, move.getTranslog().totalOperations());
        assertEquals(0, move.getTranslog().totalOperationsOnStart());
        assertEquals(RecoveryState.Translog.UNKNOWN, move.getTranslog().totalLocal());
        assertEquals(0, move.getVerifyIndex().checkIndexTime());
        assertNull(response.shardRecoveryStates().get("peer").get(0).getSourceNode());
    }

    @Test
    void test_recovery_detailed() throws IOException {
        try (final XContentBuilder builder = JsonXContent.contentBuilder()) {
            recovery(RECOVERY_DETAILED).toXContent(builder, new ToXContent.MapParams(Map.of("detailed", "true")));
            final Map<String, Object> expected = toMap(RECOVERY_DETAILED);
            final Map<String, Object> actual = toMap(builder.toString());
            // the order of the files is not kept
            assertEquals(new HashSet<>((List<?>) files(expected).remove("details")),
                    new HashSet<>((List<?>) files(actual).remove("details")));
            assertEquals(expected, actual);
        }
    }

    @Test
    void test_recovery_elasticsearch() {
        final Map<String, Object> actual = toMap(XContentUtils.toJson(recovery(RECOVERY_ELASTICSEARCH)));
        final Map<String, Object> source = object(shard(actual, "restored"), "source");
        assertEquals("r", source.get("repository"));
        assertEquals("s", source.get("snapshot"));
        assertEquals("shards_a", source.get("index"));
        assertEquals("uRUIcWjZSNOQYey5w7VT1g", source.get("restoreUUID"));
        assertEquals(Version.V_EMPTY.toString(), source.get("version")); // it is a range
        assertEquals("92e9ed8463f7", object(shard(actual, "restored"), "target").get("name"));
        assertEquals(5187, object(object(shard(actual, "restored"), "index"), "size").get("recovered_in_bytes"));
    }

    @Test
    void test_recovery_artificialFiles() {
        // the numbers and the sizes are kept, whatever part of the files is reused, recovered or in progress
        for (final String index : List.of(
                "{\"size\":{\"total_in_bytes\":100,\"reused_in_bytes\":30,\"recovered_in_bytes\":20,\"percent\":\"28.6%\"},"
                        + "\"files\":{\"total\":7,\"reused\":2,\"recovered\":2,\"percent\":\"40.0%\"}",
                "{\"size\":{\"total_in_bytes\":100,\"reused_in_bytes\":0,\"recovered_in_bytes\":20,\"percent\":\"20.0%\"},"
                        + "\"files\":{\"total\":1,\"reused\":0,\"recovered\":0,\"percent\":\"0.0%\"}",
                "{\"size\":{\"total_in_bytes\":100,\"reused_in_bytes\":100,\"recovered_in_bytes\":0,\"percent\":\"100.0%\"},"
                        + "\"files\":{\"total\":3,\"reused\":3,\"recovered\":0,\"percent\":\"100.0%\"}")) {
            final String json = "{\"i\":{\"shards\":[{\"id\":2,\"type\":\"EMPTY_STORE\",\"stage\":\"INDEX\",\"index\":" + index + "}}]}}";
            final Map<String, Object> actual = object(shard(toMap(XContentUtils.toJson(recovery(json))), "i"), "index");
            assertEquals(toMap(index + "}").get("size"), actual.get("size"));
            assertEquals(toMap(index + "}").get("files"), actual.get("files"));
        }
    }

    @Test
    void test_recovery_unexpectedFiles() {
        for (final String files : List.of("{\"total\":2147483647}", "{\"total\":1,\"reused\":1,\"recovered\":1}",
                "{\"total\":1,\"reused\":-1}", "{\"total\":-1}")) {
            final RecoveryResponse response = recovery("{\"i\":{\"shards\":[{\"id\":0,\"type\":\"EMPTY_STORE\",\"stage\":\"INDEX\","
                    + "\"index\":{\"files\":" + files + "}},{\"id\":1,\"type\":\"EMPTY_STORE\",\"stage\":\"INDEX\"}]}}");
            assertEquals(2, response.getTotalShards());
            assertEquals(1, response.shardRecoveryStates().get("i").size(), files);
            assertEquals(1, response.shardRecoveryStates().get("i").get(0).getShardId().id());
        }
    }

    @Test
    void test_recovery_unknown() {
        // an unknown type is counted, and unknown, missing and null properties are ignored
        final RecoveryResponse response =
                recovery("{\"i\":{\"new\":[1],\"shards\":[{\"id\":0,\"type\":\"RESHARD_SPLIT\",\"stage\":\"DONE\"},"
                        + "{\"id\":1,\"type\":\"PEER\",\"stage\":\"DONE\",\"source\":null,\"translog\":{\"total\":-1,\"new\":{}}}]},\"j\":{}}");
        assertEquals(2, response.getTotalShards());
        final Map<String, Object> actual = toMap(XContentUtils.toJson(response));
        assertEquals(1, shard(actual, "i").get("id"));
        assertEquals(1, ((List<?>) object(actual, "i").get("shards")).size());
        assertEquals(-1, object(shard(actual, "i"), "translog").get("total"));
        assertFalse(recovery("{}").hasRecoveries());
    }

    @Test
    @SuppressWarnings("unchecked")
    void test_shardStores() {
        final Map<String, Object> expected = toMap(SHARD_STORES);
        final Map<String, Object> actual = toMap(XContentUtils.toJson(shardStores(SHARD_STORES)));
        // the exceptions only keep the type and the reason in the message
        final Map<String, Object> failure = ((List<Map<String, Object>>) actual.get("failures")).get(0);
        assertEquals(NODE_A, failure.get("node"));
        assertEquals("peer", failure.get("index"));
        assertEquals(0, failure.get("shard"));
        assertEquals("INTERNAL_SERVER_ERROR", failure.get("status"));
        assertTrue(object(failure, "reason").get("reason").toString().contains("type=node_disconnected_exception, reason=[node_a]"),
                failure::toString);

        final Map<String, Object> broken = store(actual, "broken");
        final String exception = broken.remove("store_exception").toString();
        assertTrue(exception.contains("type=corrupt_index_exception"), exception);
        assertTrue(exception.contains("type=index_format_too_old_exception"), exception);
        store(expected, "broken").remove("store_exception");
        assertEquals("unused", broken.get("allocation"));
        assertEquals(expected.get("indices"), actual.get("indices"));

        final IndicesShardStoresResponse response = shardStores(SHARD_STORES);
        assertEquals(NODE_A, response.getFailures().get(0).nodeId());
        final StoreStatus storeStatus = response.getStoreStatuses().get("broken").get(0).get(0);
        assertEquals(NODE_B, storeStatus.getNode().getId());
        assertEquals("DhmZQtViT5-FzIymIWPpWA", storeStatus.getAllocationId());
        assertEquals(StoreStatus.AllocationStatus.UNUSED, storeStatus.getAllocationStatus());
        assertTrue(storeStatus.getStoreException().getMessage().contains("type=corrupt_index_exception"));
    }

    @Test
    void test_shardStores_unknown() {
        final Map<String, Object> actual = toMap(XContentUtils.toJson(shardStores("{\"indices\":{\"i\":{\"shards\":{\"0\":{\"stores\":["
                + "{\"n1\":{\"name\":\"a\"},\"allocation\":\"new\"},{\"n2\":{\"name\":\"b\"},\"allocation\":\"replica\"}]}}}},\"new\":1}")));
        assertNull(actual.get("failures"));
        assertEquals("replica", store(actual, "i").get("allocation"));
        assertEquals("b", object(store(actual, "i"), "n2").get("name"));
        assertEquals(Map.of("indices", Map.of()), toMap(XContentUtils.toJson(shardStores("{}"))));
    }

    @Test
    void test_searchShards() {
        final ClusterSearchShardsResponse response = searchShards(SEARCH_SHARDS);
        assertEquals(toMap(SEARCH_SHARDS), toMap(XContentUtils.toJson(response)));

        assertEquals(1, response.getGroups().length);
        assertEquals("move", response.getGroups()[0].getShardId().getIndexName());
        final ShardRouting[] shards = response.getGroups()[0].getShards();
        assertEquals(ShardRoutingState.RELOCATING, shards[0].state());
        assertEquals(NODE_B, shards[0].currentNodeId());
        assertEquals(NODE_A, shards[0].relocatingNodeId());
        assertEquals("zrx0mJYVTfGrjDY5l1AflA", shards[0].allocationId().getRelocationId());
        assertEquals(shards[1].allocationId(), shards[0].getTargetRelocatingShard().allocationId());
        assertEquals(ShardRoutingState.INITIALIZING, shards[1].state());
        assertEquals(RecoverySource.Type.PEER, shards[1].recoverySource().getType());

        assertEquals(2, response.getNodes().length);
        assertEquals(NODE_B, response.getNodes()[0].getId());
        assertEquals("node_b", response.getNodes()[0].getName());
        assertEquals("172.20.0.3", response.getNodes()[0].getHostAddress());
        assertEquals("172.20.0.3:9300", response.getNodes()[0].getAddress().toString());
    }

    @Test
    void test_searchShards_elasticsearch() {
        final ClusterSearchShardsResponse response = searchShards(SEARCH_SHARDS_ELASTICSEARCH);
        assertEquals(2, response.getGroups().length);
        assertEquals("shards_a", response.getGroups()[1].getShards()[0].getIndexName());
        assertEquals(1, response.getGroups()[1].getShards()[0].id());
        assertTrue(response.getGroups()[1].getShards()[0].started());
        final DiscoveryNode node = response.getNodes()[0];
        assertTrue(node.isDataNode());
        assertTrue(node.isClusterManagerNode());
        assertEquals(11, node.getRoles().size());
        assertEquals(Version.fromString("9.5.9"), node.getVersion());
        assertEquals("16", node.getAttributes().get("ml.allocated_processors"));

        final Map<String, Object> index = object(object(toMap(XContentUtils.toJson(response)), "indices"), "shards_a");
        assertEquals(List.of("al_filter"), index.get("aliases"));
        assertEquals("al_filter", response.getIndicesAndFilters().get("shards_a").getAliases()[0]);
        final String filter = object(object(index, "filter"), "wrapper").get("query").toString();
        assertEquals("{\"term\":{\"t\":{\"value\":\"x\"}}}", new String(Base64.getDecoder().decode(filter), StandardCharsets.UTF_8));
        assertEquals(WrapperQueryBuilder.NAME, object(index, "filter").keySet().iterator().next());
    }

    @Test
    void test_searchShards_unknown() {
        final ClusterSearchShardsResponse response = searchShards("{\"nodes\":{\"n\":{}},\"indices\":null,\"shards\":[[],["
                + "{\"state\":\"NEW\",\"shard\":3,\"index\":\"i\"},"
                + "{\"state\":\"UNASSIGNED\",\"primary\":true,\"shard\":3,\"index\":\"i\",\"recovery_source\":{\"type\":\"EMPTY_STORE\"},"
                + "\"unassigned_info\":{\"reason\":\"NODE_RESTARTING\",\"at\":\"2026-12-25T14:29:06.456Z\",\"delayed\":true,"
                + "\"allocation_status\":\"no_attempt\"}}]]}");
        assertEquals(1, response.getNodes().length);
        assertEquals(1, response.getGroups().length);
        assertEquals(1, response.getGroups()[0].getShards().length);
        assertEquals(3, response.getGroups()[0].getShards()[0].id());
        assertNull(response.getGroups()[0].getShards()[0].unassignedInfo());
        assertEquals(0, searchShards("{}").getGroups().length);
    }

    @Test
    void test_clusterState() {
        final ClusterState state = clusterState(CLUSTER_STATE);
        final Map<String, Object> expected = toMap(CLUSTER_STATE);
        final Map<String, Object> actual = toMap(XContentUtils.toJson(state));
        for (final String key : List.of("cluster_uuid", "version", "state_uuid", "master_node", "blocks", "nodes", "metadata",
                "routing_table")) {
            assertEquals(expected.get(key), actual.get(key), key);
        }

        assertEquals("shards", state.getClusterName().value());
        assertEquals("node_b", state.nodes().getClusterManagerNode().getName());
        assertEquals(1, state.metadata().coordinationMetadata().term());
        final IndexMetadata peer = state.metadata().index("peer");
        assertEquals(1, peer.getNumberOfReplicas());
        assertEquals(Version.V_3_10_1, peer.getCreationVersion());
        assertEquals(Set.of("peer_filter"), peer.getAliases().keySet());
        assertEquals(3, state.metadata().index("broken").primaryTerm(0));
        assertEquals(List.of("yy*"), state.metadata().templatesMetadata().getTemplates().get("tpl_l").patterns());

        // the index of the routing table is the one of the metadata
        assertEquals(peer.getIndex(), state.routingTable().index("peer").getIndex());
        assertEquals(NODE_A, state.routingTable().index("peer").shards().get(0).shards().get(1).currentNodeId());
        final ShardRouting broken = state.routingTable().index("broken").shards().get(0).primaryShard();
        assertTrue(broken.unassigned());
        final UnassignedInfo info = broken.unassignedInfo();
        assertEquals(UnassignedInfo.Reason.ALLOCATION_FAILED, info.getReason());
        assertEquals(1, info.getNumFailedAllocations());
        assertEquals(1798209154219L, info.getUnassignedTimeInMillis());
        assertEquals(UnassignedInfo.AllocationStatus.NO_VALID_SHARD_COPY, info.getLastAllocationStatus());

        final ClusterBlock block = state.blocks().indices().get("peer").iterator().next();
        assertEquals(IndexMetadata.INDEX_WRITE_BLOCK, block);
        assertTrue(block.contains(ClusterBlockLevel.WRITE));
        assertFalse(block.contains(ClusterBlockLevel.READ));
        assertTrue(state.toString().contains("node_b")); // the routing nodes are created from the state
    }

    @Test
    void test_clusterState_elasticsearch() {
        final ClusterState state = clusterState(CLUSTER_STATE_ELASTICSEARCH);
        assertEquals("wYX_uVcyTQqFlxzLUnAkhw", state.metadata().clusterUUID());
        assertTrue(state.metadata().clusterUUIDCommitted());
        assertEquals(40, state.version());
        assertEquals("5fi4IGOuTVuFt7udIO45xw", state.stateUUID());
        assertEquals("92e9ed8463f7", state.nodes().getClusterManagerNode().getName());
        assertEquals(1, state.nodes().getDataNodes().size());
        assertEquals(3, state.metadata().templatesMetadata().getTemplates().get("tpl_l").order());
        assertNull(state.metadata().index("shards_a")); // Elasticsearch created it
        assertEquals("JUyFCDxDT66mRbxebX563w", state.routingTable().index("shards_a").getIndex().getUUID());
        assertEquals(4, state.routingTable().allShards("shards_a").size());
        assertEquals(1, state.blocks().indices().get("shards_a").size());
    }

    @Test
    void test_clusterState_unknown() {
        final ClusterState state = clusterState("{\"cluster_name\":\"c\",\"cluster_uuid\":\"u\",\"version\":3,\"state_uuid\":\"s\","
                + "\"master_node\":null,\"blocks\":{\"global\":{\"1\":{\"description\":\"d\",\"retryable\":true,\"levels\":[\"read\",\"new\"]}}},"
                + "\"metadata\":{\"templates\":{\"bad\":{\"new\":{}},\"good\":{\"index_patterns\":[\"a\"]}},\"indices\":{\"i\":{\"state\":\"new\"}}},"
                + "\"routing_table\":{\"indices\":{\"i\":{\"shards\":{\"0\":[{\"state\":\"NEW\"}]}}}},\"new\":[{}]}");
        assertNull(state.nodes().getClusterManagerNodeId());
        assertEquals("d", state.blocks().global().iterator().next().description());
        assertTrue(state.blocks().global().iterator().next().contains(ClusterBlockLevel.READ));
        assertEquals(Set.of("good"), state.metadata().templatesMetadata().getTemplates().keySet());
        assertEquals(0, state.metadata().getConcreteAllIndices().length);
        assertEquals(0, state.routingTable().index("i").shards().get(0).size());
        assertEquals("c", clusterState("{\"cluster_name\":\"c\"}").getClusterName().value());
    }

    @Test
    void test_clusterState_metrics() {
        // the engines only return the version and the cluster manager node if they are requested
        clusterState("{}");
        assertEquals("/_cluster/state/version,master_node,routing_table,nodes,metadata,blocks,customs",
                server.requests.get(0).uri().replaceFirst("\\?.*", ""));
        server.respond(200, "{}");
        client.admin().cluster().state(new ClusterStateRequest().clear().indices("i")).actionGet(TIMEOUT);
        assertEquals("/_cluster/state/version,master_node/i", server.requests.get(0).uri().replaceFirst("\\?.*", ""));
    }

    private static RecoveryResponse recovery(final String body) {
        server.respond(200, body);
        return client.admin().indices().prepareRecoveries().execute().actionGet(TIMEOUT);
    }

    private static IndicesShardStoresResponse shardStores(final String body) {
        server.respond(200, body);
        return client.execute(IndicesShardStoresAction.INSTANCE, new IndicesShardStoresRequest()).actionGet(TIMEOUT);
    }

    private static ClusterSearchShardsResponse searchShards(final String body) {
        server.respond(200, body);
        return client.admin().cluster().prepareSearchShards().execute().actionGet(TIMEOUT);
    }

    private static ClusterState clusterState(final String body) {
        server.respond(200, body);
        return client.admin().cluster().prepareState().execute().actionGet(TIMEOUT).getState();
    }

    private static Map<String, Object> toMap(final String json) {
        return XContentHelper.convertToMap(new BytesArray(json), false, XContentType.JSON).v2();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> object(final Map<String, Object> parent, final String key) {
        return (Map<String, Object>) parent.get(key);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> shard(final Map<String, Object> recovery, final String index) {
        return ((List<Map<String, Object>>) object(recovery, index).get("shards")).get(0);
    }

    private static Map<String, Object> files(final Map<String, Object> recovery) {
        return object(object(shard(recovery, "peer"), "index"), "files");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> store(final Map<String, Object> shardStores, final String index) {
        final Map<String, Object> shard = object(object(object(object(shardStores, "indices"), index), "shards"), "0");
        return ((List<Map<String, Object>>) shard.get("stores")).get(0);
    }
}
