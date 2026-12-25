/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.search;

import org.codelibs.fesen.opensearch.action.ActionType;

/**
 * Action type to get search pipelines
 *
 * @opensearch.internal
 */
public class GetSearchPipelineAction extends ActionType<GetSearchPipelineResponse> {
    /**
     * Creates a new GetSearchPipelineAction.
     */
    public static final GetSearchPipelineAction INSTANCE = new GetSearchPipelineAction();
    /**
     * The NAME constant.
     */
    public static final String NAME = "cluster:admin/search/pipeline/get";

    /**
     * Creates a new GetSearchPipelineAction.
     */
    public GetSearchPipelineAction() {
        super(NAME, GetSearchPipelineResponse::new);
    }
}
