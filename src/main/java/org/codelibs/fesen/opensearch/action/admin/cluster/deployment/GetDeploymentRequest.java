/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.deployment;

import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.action.support.clustermanager.ClusterManagerNodeReadRequest;


/**
 * Request to get deployment status. If deploymentId is null, returns all deployments.
 *
 * @opensearch.internal
 */
public class GetDeploymentRequest extends ClusterManagerNodeReadRequest<GetDeploymentRequest> {

    private String deploymentId;

    /**
     * Creates a new GetDeploymentRequest.
     */
    public GetDeploymentRequest() {}

    /**
     * Creates a new GetDeploymentRequest.
     *
     * @param deploymentId the deployment id
     */
    public GetDeploymentRequest(String deploymentId) {
        this.deploymentId = deploymentId;
    }



    @Override
    public ActionRequestValidationException validate() {
        return null;
    }

    /**
     * Returns the deployment id.
     *
     * @return the value
     */
    public String deploymentId() {
        return deploymentId;
    }

    /**
     * Sets the deployment id.
     *
     * @param deploymentId the deployment id
     * @return the value
     */
    public GetDeploymentRequest deploymentId(String deploymentId) {
        this.deploymentId = deploymentId;
        return this;
    }
}
