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

package org.apache.ignite.internal.thread.context;

import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteFeature;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry.OP_FEATURES_PROPAGATION_FEATURE;
import static org.apache.ignite.internal.thread.context.OperationContextSnapshotMessage.MAX_ATTRS_CNT;

/**
 * Represents a key that is used to consistently identify {@link OperationContext} attributes across
 * all nodes in the cluster.
 *
 * <p>A key is identified by its explicit id. The ordinals of the keys have no meaning.</p>
 *
 * @see DistributedOperationContext
 */
public enum DistributedAttributeKey {
    /** Key reserved for the distributed Security Context attribute. */
    SECURITY(0),

    /** Key reserved for the distributed attribute that carries the operation initiator's features. */
    RU_FEATURES(1, OP_FEATURES_PROPAGATION_FEATURE);

    /** Keys of all distributed attributes, by id. */
    private static final DistributedAttributeKey[] KEYS_BY_ID = indexKeys();

    /** */
    private final byte id;

    /** */
    @Nullable private final IgniteFeature introducedBy;

    /** */
    DistributedAttributeKey(int id) {
        this(id, null);
    }

    /** */
    DistributedAttributeKey(int id, @Nullable IgniteFeature introducedBy) {
        assert 0 <= id && id < MAX_ATTRS_CNT : "Invalid distributed attribute id [id=" + id + ']';

        this.id = (byte)id;
        this.introducedBy = introducedBy;
    }

    /** @return Key of the distributed attribute with the specified id, or {@code null} if there is none. */
    public static @Nullable DistributedAttributeKey valueForKeyId(int id) {
        if (id < 0 || id >= KEYS_BY_ID.length)
            return null;

        return KEYS_BY_ID[id];
    }

    /** @return Cluster-wide id of the attribute. */
    public byte id() {
        return id;
    }

    /** @return Feature that introduced the attribute. */
    public @Nullable IgniteFeature introducedBy() {
        return introducedBy;
    }

    /** */
    private static DistributedAttributeKey[] indexKeys() {
        DistributedAttributeKey[] res = new DistributedAttributeKey[MAX_ATTRS_CNT];

        for (DistributedAttributeKey key : values()) {
            assert res[key.id] == null : "Duplicated distributed attribute id [id=" + key.id + ']';

            res[key.id] = key;
        }

        return res;
    }
}
