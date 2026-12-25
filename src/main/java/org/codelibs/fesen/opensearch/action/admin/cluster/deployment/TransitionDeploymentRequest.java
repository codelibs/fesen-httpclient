/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.deployment;

import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedRequest;
import org.codelibs.fesen.opensearch.cluster.deployment.DeploymentState;

import java.util.Collections;
import java.util.Map;

import static org.codelibs.fesen.opensearch.action.ValidateActions.addValidationError;

/**
 * Request to transition a deployment to a new state (drain or finish).
 *
 * @opensearch.internal
 */
public class TransitionDeploymentRequest extends AcknowledgedRequest<TransitionDeploymentRequest> {

    private String deploymentId;
    private DeploymentState targetState;
    private Map<String, String> attributes;

    /**
     * Creates a new TransitionDeploymentRequest.
     */
    public TransitionDeploymentRequest() {
        super();
        this.attributes = Collections.emptyMap();
    }



    @Override
    public ActionRequestValidationException validate() {
        ActionRequestValidationException validationException = null;
        if (deploymentId == null || deploymentId.isEmpty()) {
            validationException = addValidationError("deployment ID is required", validationException);
        }
        if (targetState == null) {
            validationException = addValidationError("target state is required", validationException);
        }
        if (targetState == DeploymentState.DRAIN && (attributes == null || attributes.isEmpty())) {
            validationException = addValidationError("attributes are required for DRAIN state", validationException);
        }
        return validationException;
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
    public TransitionDeploymentRequest deploymentId(String deploymentId) {
        this.deploymentId = deploymentId;
        return this;
    }

    /**
     * Returns the target state.
     *
     * @return the value
     */
    public DeploymentState targetState() {
        return targetState;
    }

    /**
     * Sets the target state.
     *
     * @param targetState the target state
     * @return the value
     */
    public TransitionDeploymentRequest targetState(DeploymentState targetState) {
        this.targetState = targetState;
        return this;
    }

    /**
     * Returns the attributes.
     *
     * @return the value
     */
    public Map<String, String> attributes() {
        return attributes;
    }

    /**
     * Sets the attributes.
     *
     * @param attributes the attributes
     * @return the value
     */
    public TransitionDeploymentRequest attributes(Map<String, String> attributes) {
        this.attributes = attributes != null ? attributes : Collections.emptyMap();
        return this;
    }
}
