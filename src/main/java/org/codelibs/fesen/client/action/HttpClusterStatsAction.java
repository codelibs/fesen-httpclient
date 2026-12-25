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

import static org.codelibs.fesen.client.util.StatsResponseUtils.doubleValue;
import static org.codelibs.fesen.client.util.StatsResponseUtils.intValue;
import static org.codelibs.fesen.client.util.StatsResponseUtils.listValue;
import static org.codelibs.fesen.client.util.StatsResponseUtils.longValue;
import static org.codelibs.fesen.client.util.StatsResponseUtils.mapValue;
import static org.codelibs.fesen.client.util.StatsResponseUtils.version;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.codelibs.curl.CurlRequest;
import org.codelibs.fesen.client.HttpClient;
import org.codelibs.fesen.client.io.stream.ByteArrayStreamOutput;
import org.codelibs.fesen.client.util.NodesResponseUtils;
import org.codelibs.fesen.opensearch.Version;
import org.codelibs.fesen.opensearch.action.FailedNodeException;
import org.codelibs.fesen.opensearch.action.admin.cluster.node.stats.NodesStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.AnalysisStats;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsAction;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsIndices;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsNodes;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsRequest;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.ClusterStatsResponse;
import org.codelibs.fesen.opensearch.action.admin.cluster.stats.MappingStats;
import org.codelibs.fesen.opensearch.action.admin.indices.stats.CommonStats;
import org.codelibs.fesen.opensearch.cluster.ClusterName;
import org.codelibs.fesen.opensearch.cluster.health.ClusterHealthStatus;
import org.codelibs.fesen.opensearch.core.action.ActionListener;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;
import org.codelibs.fesen.opensearch.monitor.fs.FsInfo;
import org.codelibs.fesen.opensearch.monitor.os.OsStats;
import org.codelibs.fesen.opensearch.plugins.PluginInfo;
import org.codelibs.fesen.opensearch.semver.SemverRange;

/**
 * Handles the cluster stats API over HTTP for OpenSearch/Elasticsearch.
 */
public class HttpClusterStatsAction extends HttpAction {

    /** The cluster stats action. */
    protected ClusterStatsAction action;

    /** The action that parses the statistics in common with the nodes. */
    protected final HttpNodesStatsAction statsParser;

    /**
     * Creates a new HTTP cluster stats action.
     *
     * @param client the HTTP client
     * @param action the cluster stats action
     */
    public HttpClusterStatsAction(final HttpClient client, final ClusterStatsAction action) {
        super(client);
        this.action = action;
        this.statsParser = new HttpNodesStatsAction(client, NodesStatsAction.INSTANCE);
    }

    /**
     * Executes the cluster stats request asynchronously.
     *
     * @param request the cluster stats request
     * @param listener the listener notified with the response or a failure
     */
    public void execute(final ClusterStatsRequest request, final ActionListener<ClusterStatsResponse> listener) {
        getCurlRequest(request).execute(response -> {
            try (final XContentParser parser = createParser(response)) {
                final ClusterStatsResponse clusterStatsResponse = fromXContent(parser);
                listener.onResponse(clusterStatsResponse);
            } catch (final Exception e) {
                listener.onFailure(toOpenSearchException(response, e));
            }
        }, e -> unwrapOpenSearchException(listener, e));
    }

    /**
     * Parses a cluster stats response from the given parser.
     *
     * <p>The response of the engine has the sums of the nodes and not the values of each node, so {@code getNodes()} is empty.
     *
     * @param parser the parser positioned at the response body
     * @return the cluster stats response
     * @throws IOException if parsing fails
     */
    protected ClusterStatsResponse fromXContent(final XContentParser parser) throws IOException {
        String clusterUUID = null;
        long timestamp = 0;
        ClusterHealthStatus status = null;
        ClusterName clusterName = ClusterName.DEFAULT;
        List<FailedNodeException> failures = Collections.emptyList();
        ClusterStatsNodes nodesStats = null;
        ClusterStatsIndices indicesStats = null;
        if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
            throw new IOException("Expected START_OBJECT but got " + parser.currentToken());
        }
        while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
            final String fieldName = parser.currentName();
            parser.nextToken();
            if ("_nodes".equals(fieldName)) {
                failures = NodesResponseUtils.failures(Map.of(fieldName, parser.map()));
            } else if ("nodes".equals(fieldName)) {
                nodesStats = toNodesStats(parser.map());
            } else if ("indices".equals(fieldName)) {
                indicesStats = parseIndicesStats(parser);
            } else if ("cluster_uuid".equals(fieldName)) {
                clusterUUID = parser.textOrNull();
            } else if ("cluster_name".equals(fieldName)) {
                clusterName = new ClusterName(parser.text());
            } else if ("status".equals(fieldName)) {
                status = ClusterHealthStatus.fromString(parser.text());
            } else if ("timestamp".equals(fieldName)) {
                timestamp = parser.longValue();
            } else {
                parser.skipChildren();
            }
        }
        return new ClusterStatsResponse(timestamp, clusterUUID, clusterName, failures, status, nodesStats, indicesStats);
    }

    /**
     * Parses the statistics of the indices.
     *
     * @param parser the parser positioned at the start of the {@code indices} object
     * @return the statistics of the indices
     * @throws IOException if parsing fails
     */
    protected ClusterStatsIndices parseIndicesStats(final XContentParser parser) throws IOException {
        int count = 0;
        Map<String, Object> shards = null;
        MappingStats mappings = null;
        AnalysisStats analysis = null;
        final CommonStats commonStats = new CommonStats();
        while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
            final String fieldName = parser.currentName();
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                if ("count".equals(fieldName)) {
                    count = parser.intValue();
                } else {
                    parser.skipChildren();
                }
            } else if ("shards".equals(fieldName)) {
                shards = parser.map();
            } else if ("mappings".equals(fieldName)) {
                try (final StreamInput in = toFeatureStats(parser.map(), "field_types")) {
                    mappings = new MappingStats(in);
                }
            } else if ("analysis".equals(fieldName)) {
                // the order of AnalysisStats#writeTo
                try (final StreamInput in = toFeatureStats(parser.map(), "char_filter_types", "tokenizer_types", "filter_types",
                        "analyzer_types", "built_in_char_filters", "built_in_tokenizers", "built_in_filters", "built_in_analyzers")) {
                    analysis = new AnalysisStats(in);
                }
            } else {
                parser.nextToken();
                statsParser.parseCommonStats(parser, fieldName, commonStats);
            }
        }
        return new ClusterStatsIndices(count, shards == null ? null : toShardStats(count, shards), commonStats, mappings, analysis);
    }

    /**
     * Creates the shard counts.
     *
     * @param count the number of the indices
     * @param shards the {@code shards} property, which is empty if there are no indices
     * @return the shard counts
     */
    protected ClusterStatsIndices.ShardStats toShardStats(final int count, final Map<String, Object> shards) {
        if (shards.isEmpty()) {
            return new ClusterStatsIndices.ShardStats();
        }
        final Map<String, Object> index = mapValue(shards, "index");
        final Map<String, Object> indexShards = mapValue(index, "shards");
        final Map<String, Object> indexPrimaries = mapValue(index, "primaries");
        final Map<String, Object> indexReplication = mapValue(index, "replication");
        return new ClusterStatsIndices.ShardStats(count, intValue(shards, "total"), intValue(shards, "primaries"),
                intValue(indexShards, "min"), intValue(indexShards, "max"), intValue(indexPrimaries, "min"),
                intValue(indexPrimaries, "max"), doubleValue(indexReplication, "min"), doubleValue(indexReplication, "max"),
                doubleValue(indexReplication, "avg") * count);
    }

    /**
     * Writes lists of features, such as the field types, in the format of {@link MappingStats} and {@link AnalysisStats}.
     *
     * @param stats the statistics
     * @param names the names of the lists
     * @return the input to read the lists from
     * @throws IOException if writing fails
     */
    protected StreamInput toFeatureStats(final Map<String, Object> stats, final String... names) throws IOException {
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            for (final String name : names) {
                final List<Map<String, Object>> features = listValue(stats, name);
                out.writeVInt(features.size());
                for (final Map<String, Object> feature : features) {
                    out.writeString((String) feature.get("name"));
                    out.writeVInt(intValue(feature, "count"));
                    out.writeVInt(intValue(feature, "index_count"));
                }
            }
            return out.toStreamInput();
        }
    }

    /**
     * Creates the statistics of the nodes. A section that is not in the response is null.
     *
     * <p>The response has the average and not the sum of the open file descriptors, so {@code getAvgOpenFileDescriptors()} is
     * right, but the fields that it is computed from are those of a single process.
     *
     * @param nodes the {@code nodes} property
     * @return the statistics of the nodes
     * @throws IOException if the statistics cannot be created
     */
    protected ClusterStatsNodes toNodesStats(final Map<String, Object> nodes) throws IOException {
        final Map<String, Object> count = mapValue(nodes, "count");
        final Map<String, Integer> roles = new HashMap<>();
        count.keySet().stream().filter(name -> !"total".equals(name)).forEach(name -> roles.put(name, intValue(count, name)));
        final Set<Version> versions = new HashSet<>();
        if (nodes.get("versions") instanceof final List<?> list) {
            list.forEach(version -> versions.add(version(version.toString())));
        }
        ClusterStatsNodes.NetworkTypes networkTypes = null;
        if (nodes.containsKey("network_types")) {
            final Map<String, Object> types = mapValue(nodes, "network_types");
            networkTypes = new ClusterStatsNodes.NetworkTypes(toCounters(mapValue(types, "transport_types")),
                    toCounters(mapValue(types, "http_types")));
        }
        final Map<String, AtomicInteger> packagingTypes = new HashMap<>();
        // Elasticsearch has an entry for each flavor of a type
        listValue(nodes, "packaging_types").forEach(type -> packagingTypes
                .computeIfAbsent((String) type.get("type"), name -> new AtomicInteger()).addAndGet(intValue(type, "count")));
        return new ClusterStatsNodes(new ClusterStatsNodes.Counts(intValue(count, "total"), roles), versions,
                nodes.containsKey("os") ? toOsStats(mapValue(nodes, "os")) : null,
                nodes.containsKey("process") ? toProcessStats(mapValue(nodes, "process")) : null,
                nodes.containsKey("jvm") ? toJvmStats(mapValue(nodes, "jvm")) : null,
                nodes.containsKey("fs") ? toFsStats(mapValue(nodes, "fs")) : null,
                nodes.containsKey("plugins") ? listValue(nodes, "plugins").stream().map(this::toPluginInfo).collect(Collectors.toSet())
                        : null,
                networkTypes,
                nodes.containsKey("discovery_types") ? new ClusterStatsNodes.DiscoveryTypes(toCounters(mapValue(nodes, "discovery_types")))
                        : null,
                nodes.containsKey("packaging_types") ? new ClusterStatsNodes.PackagingTypes(packagingTypes) : null,
                nodes.containsKey("ingest") ? toIngestStats(mapValue(nodes, "ingest")) : null);
    }

    /**
     * Creates the operating system statistics.
     *
     * @param os the {@code os} property
     * @return the operating system statistics
     */
    protected ClusterStatsNodes.OsStats toOsStats(final Map<String, Object> os) {
        final Map<String, Integer> names = new HashMap<>();
        listValue(os, "names").forEach(name -> names.put((String) name.get("name"), intValue(name, "count")));
        final Map<String, Integer> prettyNames = new HashMap<>();
        listValue(os, "pretty_names").forEach(name -> prettyNames.put((String) name.get("pretty_name"), intValue(name, "count")));
        final Map<String, Object> mem = mapValue(os, "mem");
        return new ClusterStatsNodes.OsStats(intValue(os, "available_processors"), intValue(os, "allocated_processors"), names, prettyNames,
                new OsStats.Mem(longValue(mem, "total_in_bytes"), longValue(mem, "free_in_bytes")));
    }

    /**
     * Creates the process statistics.
     *
     * @param process the {@code process} property
     * @return the process statistics
     */
    protected ClusterStatsNodes.ProcessStats toProcessStats(final Map<String, Object> process) {
        final Map<String, Object> descriptors = mapValue(process, "open_file_descriptors");
        return new ClusterStatsNodes.ProcessStats(descriptors.isEmpty() ? 0 : 1, intValue(mapValue(process, "cpu"), "percent"),
                longValue(descriptors, "avg"), longValue(descriptors, "min"), longValue(descriptors, "max"));
    }

    /**
     * Creates the JVM statistics.
     *
     * @param jvm the {@code jvm} property
     * @return the JVM statistics
     */
    protected ClusterStatsNodes.JvmStats toJvmStats(final Map<String, Object> jvm) {
        final Map<ClusterStatsNodes.JvmVersion, Integer> versions = new HashMap<>();
        listValue(jvm, "versions").forEach(version -> versions.put(
                new ClusterStatsNodes.JvmVersion((String) version.get("version"), (String) version.get("vm_name"),
                        (String) version.get("vm_version"), (String) version.get("vm_vendor"),
                        Boolean.TRUE.equals(version.get("bundled_jdk")), (Boolean) version.get("using_bundled_jdk")),
                intValue(version, "count")));
        final Map<String, Object> mem = mapValue(jvm, "mem");
        return new ClusterStatsNodes.JvmStats(versions, longValue(jvm, "threads"), longValue(jvm, "max_uptime_in_millis"),
                longValue(mem, "heap_used_in_bytes"), longValue(mem, "heap_max_in_bytes"));
    }

    /**
     * Creates the file system statistics.
     *
     * @param fs the {@code fs} property
     * @return the file system statistics
     * @throws IOException if the statistics cannot be created
     */
    protected FsInfo.Path toFsStats(final Map<String, Object> fs) throws IOException {
        try (final ByteArrayStreamOutput out = new ByteArrayStreamOutput()) {
            out.writeOptionalString(null); // path
            out.writeOptionalString(null); // mount
            out.writeOptionalString(null); // type
            for (final String key : new String[] { "total_in_bytes", "free_in_bytes", "available_in_bytes", "cache_reserved_in_bytes" }) {
                out.writeLong(fs.containsKey(key) ? longValue(fs, key) : -1); // -1 is unknown
            }
            out.writeLong(0); // cache utilized, which is not in the response
            return new FsInfo.Path(out.toStreamInput());
        }
    }

    /**
     * Creates the information of a plugin.
     *
     * @param plugin the properties of the plugin
     * @return the plugin information
     */
    protected PluginInfo toPluginInfo(final Map<String, Object> plugin) {
        final Object engineVersion =
                Objects.requireNonNullElse(plugin.get("opensearch_version"), plugin.getOrDefault("elasticsearch_version", "0.0.0"));
        final List<String> extendedPlugins = new ArrayList<>();
        if (plugin.get("extended_plugins") instanceof final List<?> names) {
            final Object optional = plugin.get("optional_extended_plugins");
            names.forEach(name -> extendedPlugins
                    .add(optional instanceof final List<?> list && list.contains(name) ? name + ";optional=true" : name.toString()));
        }
        return new PluginInfo((String) plugin.get("name"), (String) plugin.get("description"), (String) plugin.get("version"),
                List.of(toVersionRange(engineVersion.toString())), (String) plugin.get("java_version"), (String) plugin.get("classname"),
                (String) plugin.get("custom_foldername"), extendedPlugins, Boolean.TRUE.equals(plugin.get("has_native_controller")));
    }

    /**
     * Creates the range of the versions that a plugin supports.
     *
     * @param range the range
     * @return the range, or the empty version if it is unknown, such as the one of a custom build
     */
    protected SemverRange toVersionRange(final String range) {
        try {
            return SemverRange.fromString(range);
        } catch (final IllegalArgumentException e) {
            return SemverRange.fromString(Version.V_EMPTY.toString());
        }
    }

    /**
     * Creates the ingest statistics.
     *
     * @param ingest the {@code ingest} property
     * @return the ingest statistics
     */
    protected ClusterStatsNodes.IngestStats toIngestStats(final Map<String, Object> ingest) {
        final Map<String, Object> processors = mapValue(ingest, "processor_stats");
        final SortedMap<String, long[]> stats = new TreeMap<>();
        processors.keySet().forEach(type -> {
            final Map<String, Object> processor = mapValue(processors, type);
            stats.put(type, new long[] { longValue(processor, "count"), longValue(processor, "failed"), longValue(processor, "current"),
                    longValue(processor, "time_in_millis") });
        });
        return new ClusterStatsNodes.IngestStats(intValue(ingest, "number_of_pipelines"), stats);
    }

    /**
     * Creates counters from the counts in an object.
     *
     * @param counts the counts
     * @return the counters
     */
    protected Map<String, AtomicInteger> toCounters(final Map<String, Object> counts) {
        final Map<String, AtomicInteger> counters = new HashMap<>();
        counts.keySet().forEach(name -> counters.put(name, new AtomicInteger(intValue(counts, name))));
        return counters;
    }

    /**
     * Builds the curl request for the cluster stats API.
     *
     * @param request the cluster stats request
     * @return the curl request
     */
    protected CurlRequest getCurlRequest(final ClusterStatsRequest request) {
        final StringBuilder buf = new StringBuilder();
        buf.append("/_cluster/stats");
        if (request.nodesIds() != null && request.nodesIds().length > 0) {
            buf.append("/nodes/").append(String.join(",", request.nodesIds()));
        }
        final CurlRequest curlRequest = client.getCurlRequest(GET, buf.toString());
        if (request.timeout() != null) {
            curlRequest.param("timeout", request.timeout().toString());
        }
        return curlRequest;
    }
}
