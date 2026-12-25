/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.deployment;

import org.codelibs.fesen.opensearch.action.ActionType;

/**
 * Action type for getting deployment status.
 *
 * @opensearch.internal
 */
public class GetDeploymentAction extends ActionType<GetDeploymentResponse> {

    /**
     * Creates a new GetDeploymentAction.
     */
    public static final GetDeploymentAction INSTANCE = new GetDeploymentAction();
    /**
     * The NAME constant.
     */
    public static final String NAME = "cluster:monitor/deployment/get";

    private GetDeploymentAction() {
        super(NAME, GetDeploymentResponse::new);
    }
}
