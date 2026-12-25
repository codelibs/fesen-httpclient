/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.codelibs.fesen.opensearch.action.update;

import org.codelibs.fesen.opensearch.action.index.IndexRequest;
import org.codelibs.fesen.opensearch.action.support.ActiveShardCount;
import org.codelibs.fesen.opensearch.action.support.WriteRequestBuilder;
import org.codelibs.fesen.opensearch.action.support.replication.ReplicationRequest;
import org.codelibs.fesen.opensearch.action.support.single.instance.InstanceShardOperationRequestBuilder;
import org.codelibs.fesen.opensearch.common.Nullable;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.core.xcontent.MediaType;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.index.VersionType;
import org.codelibs.fesen.opensearch.script.Script;
import org.codelibs.fesen.opensearch.transport.client.OpenSearchClient;

import java.util.Map;

/**
 * Transport request builder for updating an index
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class UpdateRequestBuilder extends InstanceShardOperationRequestBuilder<UpdateRequest, UpdateResponse, UpdateRequestBuilder>
    implements
        WriteRequestBuilder<UpdateRequestBuilder> {

    /**
     * Creates a new UpdateRequestBuilder.
     *
     * @param client the client
     * @param action the action
     * @param index the index
     * @param id the identifier
     */
    public UpdateRequestBuilder(OpenSearchClient client, UpdateAction action, String index, String id) {
        super(client, action, new UpdateRequest(index, id));
    }

    /**
     * Controls the shard routing of the request. Using this value to hash the shard
     * and not the id.
     *
     * @param routing the routing
     * @return this instance
     */
    public UpdateRequestBuilder setRouting(String routing) {
        request.routing(routing);
        return this;
    }

    /**
     * Indicate that _source should be returned with every hit, with an
     * "include" and/or "exclude" set which can include simple wildcard
     * elements.
     *
     * @param include
     *            An optional include (optionally wildcarded) pattern to filter
     *            the returned _source
     * @param exclude
     *            An optional exclude (optionally wildcarded) pattern to filter
     *            the returned _source
     *
     * @return this instance
     */
    public UpdateRequestBuilder setFetchSource(@Nullable String include, @Nullable String exclude) {
        request.fetchSource(include, exclude);
        return this;
    }

    /**
     * Indicate that _source should be returned, with an
     * "include" and/or "exclude" set which can include simple wildcard
     * elements.
     *
     * @param includes
     *            An optional list of include (optionally wildcarded) pattern to
     *            filter the returned _source
     * @param excludes
     *            An optional list of exclude (optionally wildcarded) pattern to
     *            filter the returned _source
     *
     * @return this instance
     */
    public UpdateRequestBuilder setFetchSource(@Nullable String[] includes, @Nullable String[] excludes) {
        request.fetchSource(includes, excludes);
        return this;
    }

    /**
     * Indicates whether the response should contain the updated _source.
     *
     * @param fetchSource the fetch source
     * @return this instance
     */
    public UpdateRequestBuilder setFetchSource(boolean fetchSource) {
        request.fetchSource(fetchSource);
        return this;
    }

    /**
     * Sets the version, which will cause the index operation to only be performed if a matching
     * version exists and no changes happened on the doc since then.
     *
     * @param version the version
     * @return this instance
     */
    public UpdateRequestBuilder setVersion(long version) {
        request.version(version);
        return this;
    }

    /**
     * Sets the versioning type. Defaults to {@link org.codelibs.fesen.opensearch.index.VersionType#INTERNAL}.
     *
     * @param versionType the version type
     * @return this instance
     */
    public UpdateRequestBuilder setVersionType(VersionType versionType) {
        request.versionType(versionType);
        return this;
    }

    /**
     * only perform this update request if the document was last modification was assigned the given
     * sequence number. Must be used in combination with {@link #setIfPrimaryTerm(long)}
     *
     * If the document last modification was assigned a different sequence number a
     * {@link org.codelibs.fesen.opensearch.index.engine.VersionConflictEngineException} will be thrown.
     *
     * @param seqNo the seq no
     * @return this instance
     */
    public UpdateRequestBuilder setIfSeqNo(long seqNo) {
        request.setIfSeqNo(seqNo);
        return this;
    }

    /**
     * only perform this update request if the document was last modification was assigned the given
     * primary term. Must be used in combination with {@link #setIfSeqNo(long)}
     *
     * If the document last modification was assigned a different term a
     * {@link org.codelibs.fesen.opensearch.index.engine.VersionConflictEngineException} will be thrown.
     *
     * @param term the term
     * @return this instance
     */
    public UpdateRequestBuilder setIfPrimaryTerm(long term) {
        request.setIfPrimaryTerm(term);
        return this;
    }

    /**
     * Sets the number of shard copies that must be active before proceeding with the write.
     * See {@link ReplicationRequest#waitForActiveShards(ActiveShardCount)} for details.
     *
     * @param waitForActiveShards the wait for active shards
     * @return this instance
     */
    public UpdateRequestBuilder setWaitForActiveShards(ActiveShardCount waitForActiveShards) {
        request.waitForActiveShards(waitForActiveShards);
        return this;
    }

    /**
     * A shortcut for {@link #setWaitForActiveShards(ActiveShardCount)} where the numerical
     * shard count is passed in, instead of having to first call {@link ActiveShardCount#from(int)}
     * to get the ActiveShardCount.
     *
     * @param waitForActiveShards the wait for active shards
     * @return this instance
     */
    public UpdateRequestBuilder setWaitForActiveShards(final int waitForActiveShards) {
        return setWaitForActiveShards(ActiveShardCount.from(waitForActiveShards));
    }

    /**
     * Sets the doc to use for updates when a script is not specified.
     *
     * @param indexRequest the index request
     * @return this instance
     */
    public UpdateRequestBuilder setDoc(IndexRequest indexRequest) {
        request.doc(indexRequest);
        return this;
    }

    /**
     * Sets the doc to use for updates when a script is not specified.
     *
     * @param source the source
     * @return this instance
     */
    public UpdateRequestBuilder setDoc(Map<String, Object> source) {
        request.doc(source);
        return this;
    }

    /**
     * Sets the doc to use for updates when a script is not specified.
     *
     * @param source the source
     * @param contentType the content type
     * @return this instance
     */
    public UpdateRequestBuilder setDoc(Map<String, Object> source, MediaType contentType) {
        request.doc(source, contentType);
        return this;
    }

    /**
     * Sets the doc to use for updates when a script is not specified.
     *
     * @param source the source
     * @param mediaType the media type
     * @return this instance
     */
    public UpdateRequestBuilder setDoc(String source, MediaType mediaType) {
        request.doc(source, mediaType);
        return this;
    }

    /**
     * Sets the doc to use for updates when a script is not specified.
     *
     * @param source the source
     * @param mediaType the media type
     * @return this instance
     */
    public UpdateRequestBuilder setDoc(byte[] source, MediaType mediaType) {
        request.doc(source, mediaType);
        return this;
    }

    /**
     * Sets the doc to use for updates when a script is not specified.
     *
     * @param source the source
     * @param offset the offset
     * @param length the length
     * @param mediaType the media type
     * @return this instance
     */
    public UpdateRequestBuilder setDoc(byte[] source, int offset, int length, MediaType mediaType) {
        request.doc(source, offset, length, mediaType);
        return this;
    }

    /**
     * Sets the doc to use for updates when a script is not specified, the doc provided
     * is a field and value pairs.
     *
     * @param mediaType the media type
     * @param source the source
     * @return this instance
     */
    public UpdateRequestBuilder setDoc(MediaType mediaType, Object... source) {
        request.doc(mediaType, source);
        return this;
    }

    /**
     * Sets the index request to be used if the document does not exists. Otherwise, a
     * DocumentMissingException is thrown.
     *
     * @param indexRequest the index request
     * @return this instance
     */
    public UpdateRequestBuilder setUpsert(IndexRequest indexRequest) {
        request.upsert(indexRequest);
        return this;
    }

    /**
     * Sets the doc source of the update request to be used when the document does not exists.
     *
     * @param source the source
     * @return this instance
     */
    public UpdateRequestBuilder setUpsert(XContentBuilder source) {
        request.upsert(source);
        return this;
    }

    /**
     * Sets the doc source of the update request to be used when the document does not exists.
     *
     * @param source the source
     * @param mediaType the media type
     * @return this instance
     */
    public UpdateRequestBuilder setUpsert(Map<String, Object> source, MediaType mediaType) {
        request.upsert(source, mediaType);
        return this;
    }

    /**
     * Sets the doc source of the update request to be used when the document does not exists.
     *
     * @param source the source
     * @param mediaType the media type
     * @return this instance
     */
    public UpdateRequestBuilder setUpsert(String source, MediaType mediaType) {
        request.upsert(source, mediaType);
        return this;
    }

    /**
     * Sets the doc source of the update request to be used when the document does not exists.
     *
     * @param source the source
     * @param mediaType the media type
     * @return this instance
     */
    public UpdateRequestBuilder setUpsert(byte[] source, MediaType mediaType) {
        request.upsert(source, mediaType);
        return this;
    }

    /**
     * Sets the doc source of the update request to be used when the document does not exists.
     *
     * @param source the source
     * @param offset the offset
     * @param length the length
     * @param mediaType the media type
     * @return this instance
     */
    public UpdateRequestBuilder setUpsert(byte[] source, int offset, int length, MediaType mediaType) {
        request.upsert(source, offset, length, mediaType);
        return this;
    }

    /**
     * Sets the doc source of the update request to be used when the document does not exists. The doc
     * includes field and value pairs.
     *
     * @param source the source
     * @return this instance
     */
    public UpdateRequestBuilder setUpsert(Object... source) {
        request.upsert(source);
        return this;
    }

    /**
     * Sets the doc source of the update request to be used when the document does not exists. The doc
     * includes field and value pairs.
     *
     * @param mediaType the media type
     * @param source the source
     * @return this instance
     */
    public UpdateRequestBuilder setUpsert(MediaType mediaType, Object... source) {
        request.upsert(mediaType, source);
        return this;
    }

    /**
     * Sets whether to perform extra effort to detect noop updates via docAsUpsert.
     * Defaults to true.
     *
     * @param detectNoop the detect noop
     * @return this instance
     */
    public UpdateRequestBuilder setDetectNoop(boolean detectNoop) {
        request.detectNoop(detectNoop);
        return this;
    }

    /**
     * Sets whether the script should be run in the case of an insert
     *
     * @param scriptedUpsert the scripted upsert
     * @return this instance
     */
    public UpdateRequestBuilder setScriptedUpsert(boolean scriptedUpsert) {
        request.scriptedUpsert(scriptedUpsert);
        return this;
    }


    /**
     * Sets the id of the indexed document.
     *
     * @param id the identifier
     * @return this instance
     */
    public UpdateRequestBuilder setId(String id) {
        request.id(id);
        return this;
    }

    /**
     * The script to execute. Note, make sure not to send different script each times and instead
     * use script params if possible with the same (automatically compiled) script.
     * <p>
     * The script works with the variable <code>ctx</code>, which is bound to the entry,
     * e.g. <code>ctx._source.mycounter += 1</code>.
     *
     * @param script the script
     *
     * @return this instance
     */
    public UpdateRequestBuilder setScript(Script script) {
        request.script(script);
        return this;
    }

    /**
     * Sets the number of retries of a version conflict occurs because the document was updated between
     * getting it and updating it. Defaults to 0.
     *
     * @param retryOnConflict the retry on conflict
     * @return this instance
     */
    public UpdateRequestBuilder setRetryOnConflict(int retryOnConflict) {
        request.retryOnConflict(retryOnConflict);
        return this;
    }

    /**
     * Sets the doc to use for updates when a script is not specified.
     *
     * @param source the source
     * @return this instance
     */
    public UpdateRequestBuilder setDoc(XContentBuilder source) {
        request.doc(source);
        return this;
    }

    /**
     * Sets the doc to use for updates when a script is not specified, the doc provided
     * is a field and value pairs.
     *
     * @param source the source
     * @return this instance
     */
    public UpdateRequestBuilder setDoc(Object... source) {
        request.doc(source);
        return this;
    }

    /**
     * Sets the doc source of the update request to be used when the document does not exists.
     *
     * @param source the source
     * @return this instance
     */
    public UpdateRequestBuilder setUpsert(Map<String, Object> source) {
        request.upsert(source);
        return this;
    }

    /**
     * Sets whether the specified doc parameter should be used as upsert document.
     *
     * @param shouldUpsertDoc the should upsert doc
     * @return this instance
     */
    public UpdateRequestBuilder setDocAsUpsert(boolean shouldUpsertDoc) {
        request.docAsUpsert(shouldUpsertDoc);
        return this;
    }

}
