/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.indices.datastream;

import org.codelibs.fesen.opensearch.action.ActionRequestValidationException;
import org.codelibs.fesen.opensearch.action.ActionType;
import org.codelibs.fesen.opensearch.action.IndicesRequest;
import org.codelibs.fesen.opensearch.action.support.IndicesOptions;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedRequest;
import org.codelibs.fesen.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.codelibs.fesen.opensearch.common.annotation.ExperimentalApi;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

import static org.codelibs.fesen.opensearch.action.ValidateActions.addValidationError;

/**
 * Applies a batch of {@link DataStreamAction} operations (add/remove backing index) to data-stream metadata atomically.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public class ModifyDataStreamsAction extends ActionType<AcknowledgedResponse> {

    /**
     * Creates a new ModifyDataStreamsAction.
     */
    public static final ModifyDataStreamsAction INSTANCE = new ModifyDataStreamsAction();
    /**
     * The NAME constant.
     */
    public static final String NAME = "indices:admin/data_stream/modify";

    private ModifyDataStreamsAction() {
        super(NAME, AcknowledgedResponse::new);
    }

    /**
     * Request carrying the data-stream actions to apply.
     *
     * @opensearch.experimental
     */
    @ExperimentalApi
    public static class Request extends AcknowledgedRequest<Request> implements IndicesRequest {

        private final List<DataStreamAction> actions;

        /**
         * Creates a new Request.
         *
         * @param actions the actions
         */
        public Request(List<DataStreamAction> actions) {
            this.actions = new ArrayList<>(Objects.requireNonNull(actions, "actions must not be null"));
        }



        /**
         * Returns the actions.
         *
         * @return the actions
         */
        public List<DataStreamAction> getActions() {
            return actions;
        }

        /**
         * Exposes every data stream and backing index referenced by this request's actions so that index-level
         * authorization can be enforced. Without this, the security layer would evaluate the request as a bare
         * cluster action and could not restrict which data streams or indices a caller may modify.
         */
        @Override
        public String[] indices() {
            return actions.stream().flatMap(action -> Stream.of(action.dataStream(), action.index())).distinct().toArray(String[]::new);
        }

        @Override
        public IndicesOptions indicesOptions() {
            // Names are always concrete (data stream names and ".ds-" backing index names); no wildcard expansion.
            return IndicesOptions.fromOptions(false, true, true, true, false, false, true, false);
        }

        @Override
        public ActionRequestValidationException validate() {
            ActionRequestValidationException validationException = null;
            if (actions == null || actions.isEmpty()) {
                validationException = addValidationError("at least one data stream action must be specified", validationException);
            }
            return validationException;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Request request = (Request) o;
            return actions.equals(request.actions);
        }

        @Override
        public int hashCode() {
            return Objects.hash(actions);
        }
    }

}
