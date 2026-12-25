/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.decommission.awareness.put;

import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.action.support.clustermanager.ClusterManagerNodeRequest;
import org.codelibs.fesen.opensearch.cluster.decommission.DecommissionAttribute;
import org.codelibs.fesen.opensearch.common.annotation.PublicApi;
import org.codelibs.fesen.opensearch.common.unit.TimeValue;
import org.codelibs.fesen.opensearch.core.common.Strings;


import static org.codelibs.fesen.opensearch.action.ValidateActions.addValidationError;

/**
 * Registers a decommission request with decommission attribute and timeout
 *
 * @opensearch.api
 */
@PublicApi(since = "2.4.0")
public class DecommissionRequest extends ClusterManagerNodeRequest<DecommissionRequest> {

    /** The default time to drain the nodes. */
    public static final TimeValue DEFAULT_NODE_DRAINING_TIMEOUT = TimeValue.timeValueSeconds(120);

    private DecommissionAttribute decommissionAttribute;
    private String requestID;
    private TimeValue delayTimeout = DEFAULT_NODE_DRAINING_TIMEOUT;

    // holder for no_delay param. To avoid draining time timeout.
    private boolean noDelay = false;

    /**
     * Creates a new DecommissionRequest.
     */
    public DecommissionRequest() {}

    /**
     * Creates a new DecommissionRequest.
     *
     * @param decommissionAttribute the decommission attribute
     */
    public DecommissionRequest(DecommissionAttribute decommissionAttribute) {
        this.decommissionAttribute = decommissionAttribute;
    }



    /**
     * Sets decommission attribute for decommission request
     *
     * @param decommissionAttribute attribute key-value that needs to be decommissioned
     * @return this request
     */
    public DecommissionRequest setDecommissionAttribute(DecommissionAttribute decommissionAttribute) {
        this.decommissionAttribute = decommissionAttribute;
        return this;
    }

    /**
     * Returns returns the decommission attribute key-value.
     *
     * @return Returns the decommission attribute key-value
     */
    public DecommissionAttribute getDecommissionAttribute() {
        return this.decommissionAttribute;
    }

    /**
     * Sets the delay timeout.
     *
     * @param delayTimeout the delay timeout
     * @return the value
     */
    public DecommissionRequest setDelayTimeout(TimeValue delayTimeout) {
        this.delayTimeout = delayTimeout;
        return this;
    }

    /**
     * Returns the delay timeout.
     *
     * @return the delay timeout
     */
    public TimeValue getDelayTimeout() {
        return this.delayTimeout;
    }

    /**
     * Sets the no delay.
     *
     * @param noDelay the no delay
     * @return the value
     */
    public DecommissionRequest setNoDelay(boolean noDelay) {
        if (noDelay) {
            this.delayTimeout = TimeValue.ZERO;
        }
        this.noDelay = noDelay;
        return this;
    }

    /**
     * Returns whether no delay is set.
     *
     * @return the value
     */
    public boolean isNoDelay() {
        return noDelay;
    }

    /**
     * Sets id for decommission request
     *
     * @param requestID uuid for request
     * @return this request
     */
    public DecommissionRequest setRequestID(String requestID) {
        this.requestID = requestID;
        return this;
    }

    /**
     * Returns returns id of decommission request.
     *
     * @return Returns id of decommission request
     */
    public String requestID() {
        return requestID;
    }

    @Override
    public ActionRequestValidationException validate() {
        ActionRequestValidationException validationException = null;
        if (decommissionAttribute == null) {
            validationException = addValidationError("decommission attribute is missing", validationException);
            return validationException;
        }
        if (decommissionAttribute.attributeName() == null || Strings.isEmpty(decommissionAttribute.attributeName())) {
            validationException = addValidationError("attribute name is missing", validationException);
        }
        if (decommissionAttribute.attributeValue() == null || Strings.isEmpty(decommissionAttribute.attributeValue())) {
            validationException = addValidationError("attribute value is missing", validationException);
        }
        // This validation should not fail since we are not allowing delay timeout to be set externally.
        // Still keeping it for double check.
        if (noDelay && delayTimeout.getMillis() > 0) {
            final String validationMessage = "Invalid decommission request. no_delay is true and delay_timeout is set to "
                + delayTimeout.getMillis() / 1000
                + "] Seconds";
            validationException = addValidationError(validationMessage, validationException);
        }
        return validationException;
    }

    @Override
    public String toString() {
        return "DecommissionRequest{"
            + "decommissionAttribute="
            + decommissionAttribute
            + ", delayTimeout="
            + delayTimeout
            + ", noDelay="
            + noDelay
            + '}';
    }
}
