/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.spi.systemview.view;

import java.util.UUID;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.systemview.Order;
import org.apache.ignite.internal.systemview.SystemViewDescriptor;
import org.apache.ignite.internal.util.distributed.DistributedProcess.DistributedProcessType;
import org.apache.ignite.internal.util.typedef.internal.U;

/** A node whose result is still expected by the distributed process coordinator. */
@SystemViewDescriptor
public class DistributedProcessPendingNodeView {
    /** Process type. */
    private final DistributedProcessType type;

    /** Process id. */
    private final UUID procId;

    /** Coordinator node id. */
    private final UUID crdId;

    /** Process age when the row was collected, in milliseconds. */
    private final long elapsed;

    /** Node whose result is pending. */
    private final ClusterNode node;

    /**
     * @param type Process type.
     * @param procId Process id.
     * @param crdId Coordinator node id.
     * @param elapsed Process age in milliseconds.
     * @param node Node whose result is pending.
     */
    public DistributedProcessPendingNodeView(
        DistributedProcessType type,
        UUID procId,
        UUID crdId,
        long elapsed,
        ClusterNode node
    ) {
        this.type = type;
        this.procId = procId;
        this.crdId = crdId;
        this.elapsed = elapsed;
        this.node = node;
    }

    /** @return Distributed process type. */
    @Order
    public String processType() {
        return type.name();
    }

    /** @return Process id. */
    @Order(1)
    public UUID processId() {
        return procId;
    }

    /** @return Coordinator node id. */
    @Order(2)
    public UUID coordinatorId() {
        return crdId;
    }

    /** @return Time since the coordinator received the init message, in milliseconds. */
    @Order(3)
    public long elapsedMillis() {
        return elapsed;
    }

    /** @return Pending node id. */
    @Order(4)
    public UUID nodeId() {
        return node.id();
    }

    /** @return Pending node consistent id. */
    @Order(5)
    public String consistentId() {
        return U.toStringSafe(node.consistentId());
    }

    /** @return Whether the pending node is a client. */
    @Order(6)
    public boolean client() {
        return node.isClient();
    }
}
