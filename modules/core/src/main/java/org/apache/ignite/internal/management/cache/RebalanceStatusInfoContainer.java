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

package org.apache.ignite.internal.management.cache;

import java.util.UUID;
import org.apache.ignite.internal.Order;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;

/** One partition that is still being demanded from a supplier. */
public class RebalanceStatusInfoContainer extends IgniteDataTransferObject {
    /** */
    private static final long serialVersionUID = 0L;

    /** Cache group name. */
    @Order(0)
    String grpName;

    /** Partition id. */
    @Order(1)
    int partId;

    /** Supplier node id. */
    @Order(2)
    UUID supplierNodeId;

    /** Supplier consistent id. */
    @Order(3)
    String supplierConsistentId;

    /** Demander node id. */
    @Order(4)
    UUID demanderNodeId;

    /** Demander consistent id. */
    @Order(5)
    String demanderConsistentId;

    /**
     * Empty constructor required for Serializable.
     */
    public RebalanceStatusInfoContainer() {
        // No-op.
    }

    /** */
    public RebalanceStatusInfoContainer(
        String grpName,
        int partId,
        UUID supplierNodeId,
        String supplierConsistentId,
        UUID demanderNodeId,
        String demanderConsistentId
    ) {
        this.grpName = grpName;
        this.partId = partId;
        this.supplierNodeId = supplierNodeId;
        this.supplierConsistentId = supplierConsistentId;
        this.demanderNodeId = demanderNodeId;
        this.demanderConsistentId = demanderConsistentId;
    }

    /**
     * @return Cache group name.
     */
    public String grpName() {
        return grpName;
    }

    /**
     * @return Partition id.
     */
    public int partId() {
        return partId;
    }

    /**
     * @return Supplier node id.
     */
    public UUID supplierNodeId() {
        return supplierNodeId;
    }

    /**
     * @return One output line for this transfer.
     */
    public String line() {
        return "grp=" + grpName + ", part=" + partId + ", supplier=" + supplierConsistentId + " (" + supplierNodeId
            + "), demander=" + demanderConsistentId + " (" + demanderNodeId + ")";
    }
}
