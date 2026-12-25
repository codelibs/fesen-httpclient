/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.search;

import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.action.support.clustermanager.ClusterManagerNodeReadRequest;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.core.common.Strings;

import java.util.Objects;

/**
 * Request to get search pipelines
 *
 * @opensearch.api
 */
@PublicApi(since = "2.7.0")
public class GetSearchPipelineRequest extends ClusterManagerNodeReadRequest<GetSearchPipelineRequest> {
    private final String[] ids;

    /**
     * Creates a new GetSearchPipelineRequest.
     *
     * @param ids the ids
     */
    public GetSearchPipelineRequest(String... ids) {
        this.ids = Objects.requireNonNull(ids);
    }

    /**
     * Creates a new GetSearchPipelineRequest.
     */
    public GetSearchPipelineRequest() {
        ids = Strings.EMPTY_ARRAY;
    }



    /**
     * Returns the ids.
     *
     * @return the ids
     */
    public String[] getIds() {
        return ids;
    }

    @Override
    public ActionRequestValidationException validate() {
        return null;
    }
}
