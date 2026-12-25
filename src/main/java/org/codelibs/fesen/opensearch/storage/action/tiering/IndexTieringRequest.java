/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.storage.action.tiering;

import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedRequest;
import org.codelibs.fesen.opensearch.storage.common.tiering.TieringUtils.Tier;

import java.util.Objects;

import static org.codelibs.fesen.opensearch.action.ValidateActions.addValidationError;

/**
 * Represents a request to move indices between different storage tiers.
 * This class handles the validation and serialization of tiering requests.
 */
public class IndexTieringRequest extends AcknowledgedRequest<IndexTieringRequest> {

    private final String indexName;
    private final Tier targetTier;

    /**
     * Constructs a new tiering request.
     *
     * @param targetTier the target tier for the index
     * @param indexName the index name to be tiered
     */
    public IndexTieringRequest(final String targetTier, final String indexName) {
        this.targetTier = Tier.fromString(targetTier);
        this.indexName = indexName;
    }


    @Override
    public ActionRequestValidationException validate() {
        ActionRequestValidationException validationException = null;
        if (indexName == null) {
            validationException = addValidationError("Index parameter cannot be null", validationException);
        } else if (indexName.isBlank()) {
            validationException = addValidationError("Index parameter cannot be empty", validationException);
        }
        if (targetTier == null) {
            validationException = addValidationError("Target tier cannot be null", validationException);
        }
        return validationException;
    }


    /**
     * Returns the target tier for this request.
     *
     * @return the target Tier enum value
     */
    public Tier tier() {
        return targetTier;
    }

    /**
     * Returns the index name for this tiering request.
     *
     * @return the index name
     */
    public String getIndex() {
        return indexName;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        IndexTieringRequest that = (IndexTieringRequest) o;
        return clusterManagerNodeTimeout.equals(that.clusterManagerNodeTimeout)
            && timeout.equals(that.timeout)
            && indexName.equals(that.indexName)
            && targetTier.equals(that.targetTier);
    }

    @Override
    public int hashCode() {
        return Objects.hash(clusterManagerNodeTimeout, timeout, indexName, targetTier);
    }
}
