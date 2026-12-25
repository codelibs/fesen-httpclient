/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.deployment;

import org.codelibs.fesen.opensearch.cluster.deployment.Deployment;
import org.codelibs.fesen.opensearch.cluster.deployment.DeploymentState;
import org.codelibs.fesen.opensearch.core.action.ActionResponse;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamInput;
import org.codelibs.fesen.opensearch.core.common.io.stream.StreamOutput;
import org.codelibs.fesen.opensearch.core.xcontent.ToXContentObject;
import org.codelibs.fesen.opensearch.core.xcontent.XContentBuilder;
import org.codelibs.fesen.opensearch.core.xcontent.XContentParser;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Response containing deployment status information.
 *
 * @opensearch.internal
 */
public class GetDeploymentResponse extends ActionResponse implements ToXContentObject {

    private final Map<String, Deployment> deployments;

    /**
     * Creates a new GetDeploymentResponse.
     *
     * @param deployments the deployments
     */
    public GetDeploymentResponse(Map<String, Deployment> deployments) {
        this.deployments = Collections.unmodifiableMap(deployments);
    }

    /**
     * Creates a new GetDeploymentResponse.
     *
     * @param in the in
     * @throws IOException if an I/O error occurs
     */
    public GetDeploymentResponse(StreamInput in) throws IOException {
        int size = in.readVInt();
        Map<String, Deployment> deployments = new HashMap<>(size);
        for (int i = 0; i < size; i++) {
            String id = in.readString();
            Deployment deployment = new Deployment(in);
            deployments.put(id, deployment);
        }
        this.deployments = Collections.unmodifiableMap(deployments);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVInt(deployments.size());
        for (Map.Entry<String, Deployment> entry : deployments.entrySet()) {
            out.writeString(entry.getKey());
            entry.getValue().writeTo(out);
        }
    }

    /**
     * Returns the deployments.
     *
     * @return the deployments
     */
    public Map<String, Deployment> getDeployments() {
        return deployments;
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.startObject("deployments");
        for (Map.Entry<String, Deployment> entry : deployments.entrySet()) {
            builder.field(entry.getKey());
            entry.getValue().toXContent(builder, params);
        }
        builder.endObject();
        builder.endObject();
        return builder;
    }

    /**
     * Parses the response of the API.
     *
     * @param parser the parser of the response
     * @return the response
     * @throws IOException if the response cannot be parsed
     */
    @SuppressWarnings("unchecked")
    public static GetDeploymentResponse fromXContent(final XContentParser parser) throws IOException {
        final Map<String, Deployment> deployments = new HashMap<>();
        ((Map<String, Map<String, Object>>) parser.map().get("deployments")).forEach((id, deployment) -> deployments.put(id,
                new Deployment(DeploymentState.fromString((String) deployment.get("state")),
                        (Map<String, String>) deployment.get("attributes"))));
        return new GetDeploymentResponse(deployments);
    }
}
