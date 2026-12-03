/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.codelibs.fesen.opensearch.action.admin.cluster.settings;

import org.codelibs.fesen.opensearch.action.ActionType;

/** Describes registered cluster settings without reading their values.
 * @opensearch.internal
 */
public class ClusterDescribeSettingsAction extends ActionType<ClusterDescribeSettingsResponse> {
    /**
     * The singleton instance of this action.
     */
    public static final ClusterDescribeSettingsAction INSTANCE = new ClusterDescribeSettingsAction();
    /**
     * The name of this action.
     */
    public static final String NAME = "cluster:monitor/settings/describe";

    private ClusterDescribeSettingsAction() {
        super(NAME, ClusterDescribeSettingsResponse::new);
    }
}
