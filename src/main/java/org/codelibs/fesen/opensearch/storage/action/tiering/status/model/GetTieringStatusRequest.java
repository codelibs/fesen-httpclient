/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.storage.action.tiering.status.model;

import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.action.support.clustermanager.ClusterManagerNodeReadRequest;


import static org.codelibs.fesen.opensearch.action.ValidateActions.addValidationError;

/**
 * Migration status request for a single index.
 */
public class GetTieringStatusRequest extends ClusterManagerNodeReadRequest<GetTieringStatusRequest> {

    private String index;
    private Boolean isDetailedFlagEnabled;

    /**
     * Returns the detailed flag.
     *
     * @return the detailed flag
     */
    public Boolean getDetailedFlag() {
        return isDetailedFlagEnabled;
    }

    /**
     * Sets the detailed flag.
     * @param detailedFlagEnabled the flag value
     */
    public void setDetailedFlagEnabled(Boolean detailedFlagEnabled) {
        isDetailedFlagEnabled = detailedFlagEnabled;
    }

    /** Constructs a default request. */
    public GetTieringStatusRequest() {}

    /**
     * Constructs a request for the given index.
     * @param index the index name
     */
    public GetTieringStatusRequest(String index) {
        this.index = index;
        this.isDetailedFlagEnabled = false;
    }

    /**
     * Constructs a request for the given index with detailed flag.
     * @param index the index name
     * @param isDetailedFlagEnabled whether detailed info is enabled
     */
    public GetTieringStatusRequest(String index, Boolean isDetailedFlagEnabled) {
        this.index = index;
        this.isDetailedFlagEnabled = isDetailedFlagEnabled;
    }


    @Override
    public ActionRequestValidationException validate() {
        ActionRequestValidationException validationException = null;
        if (index == null) {
            validationException = addValidationError("index is missing", validationException);
        }
        return validationException;
    }


    /**
     * Sets the index name.
     * @param index the index name
     */
    public void setIndex(String index) {
        this.index = index;
    }

    /**
     * Returns the index name.
     *
     * @return the index
     */
    public String getIndex() {
        return index;
    }
}
