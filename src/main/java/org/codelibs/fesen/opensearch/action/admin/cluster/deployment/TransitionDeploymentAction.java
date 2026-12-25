/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.deployment;

import org.codelibs.fesen.opensearch.action.ActionType;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;

/**
 * Action type for transitioning a deployment (drain/finish).
 *
 * @opensearch.internal
 */
public class TransitionDeploymentAction extends ActionType<AcknowledgedResponse> {

    /**
     * Creates a new TransitionDeploymentAction.
     */
    public static final TransitionDeploymentAction INSTANCE = new TransitionDeploymentAction();
    /**
     * The NAME constant.
     */
    public static final String NAME = "cluster:admin/deployment/transition";

    private TransitionDeploymentAction() {
        super(NAME, AcknowledgedResponse::new);
    }
}
