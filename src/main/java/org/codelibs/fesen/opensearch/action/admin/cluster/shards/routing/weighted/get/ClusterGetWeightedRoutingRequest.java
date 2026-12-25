/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.shards.routing.weighted.get;

import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.action.support.clustermanager.ClusterManagerNodeReadRequest;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;


import static org.codelibs.fesen.opensearch.action.ValidateActions.addValidationError;

/**
 * Request to get weights for weighted round-robin search routing policy.
 *
 * @opensearch.api
 */
@PublicApi(since = "2.4.0")
public class ClusterGetWeightedRoutingRequest extends ClusterManagerNodeReadRequest<ClusterGetWeightedRoutingRequest> {

    String awarenessAttribute;

    /**
     * Returns the awareness attribute.
     *
     * @return the awareness attribute
     */
    public String getAwarenessAttribute() {
        return awarenessAttribute;
    }

    /**
     * Sets the awareness attribute.
     *
     * @param awarenessAttribute the awareness attribute
     */
    public void setAwarenessAttribute(String awarenessAttribute) {
        this.awarenessAttribute = awarenessAttribute;
    }

    /**
     * Creates a new ClusterGetWeightedRoutingRequest.
     *
     * @param awarenessAttribute the awareness attribute
     */
    public ClusterGetWeightedRoutingRequest(String awarenessAttribute) {
        this.awarenessAttribute = awarenessAttribute;
    }

    /**
     * Creates a new ClusterGetWeightedRoutingRequest.
     */
    public ClusterGetWeightedRoutingRequest() {}



    @Override
    public ActionRequestValidationException validate() {
        ActionRequestValidationException validationException = null;
        if (awarenessAttribute == null || awarenessAttribute.isEmpty()) {
            validationException = addValidationError("Awareness attribute is missing", validationException);
        }
        return validationException;
    }
}
