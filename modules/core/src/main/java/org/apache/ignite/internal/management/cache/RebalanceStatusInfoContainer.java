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

/** */
public class RebalanceStatusInfoContainer extends IgniteDataTransferObject {
    /** */
    private static final long serialVersionUID = 0L;

    /** */
    @Order(0)
    String grpName;

    /** */
    @Order(1)
    int partId;

    /** */
    @Order(2)
    UUID supplierNodeId;

    /** */
    @Order(3)
    String supplierConsistentId;

    /** */
    @Order(4)
    UUID demanderNodeId;

    /** */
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
     * @return Output line.
     */
    public String line() {
        return "grp=" + grpName + ", part=" + partId + ", supplier=" + supplierConsistentId + " (" + supplierNodeId
            + "), demander=" + demanderConsistentId + " (" + demanderNodeId + ")";
    }
}
