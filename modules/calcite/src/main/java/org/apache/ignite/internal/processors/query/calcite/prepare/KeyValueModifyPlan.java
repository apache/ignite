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

package org.apache.ignite.internal.processors.query.calcite.prepare;

import org.apache.ignite.internal.processors.query.calcite.rel.IgniteKeyValueModify;
import org.jetbrains.annotations.Nullable;

/**
 * Plan representing a simple modify operation that can be executed by a single key-value cache operation on
 * the initiator node, avoiding the common (and much more complex) execution flow.
 */
public class KeyValueModifyPlan extends AbstractQueryPlan {
    /** */
    private final String textPlan;

    /** */
    private final IgniteKeyValueModify modifyNode;

    /** */
    private final FieldsMetadata fieldsMetadata;

    /** */
    private final FieldsMetadata paramsMetadata;

    /**
     * @param qry Original query.
     * @param textPlan Text representation of the plan.
     * @param modifyNode Modify node (must be detached from the planning cluster).
     * @param fieldsMetadata Fields metadata.
     * @param paramsMetadata Parameters metadata.
     */
    public KeyValueModifyPlan(
        String qry,
        String textPlan,
        IgniteKeyValueModify modifyNode,
        FieldsMetadata fieldsMetadata,
        @Nullable FieldsMetadata paramsMetadata
    ) {
        super(qry);

        this.textPlan = textPlan;
        this.modifyNode = modifyNode;
        this.fieldsMetadata = fieldsMetadata;
        this.paramsMetadata = paramsMetadata;
    }

    /** {@inheritDoc} */
    @Override public Type type() {
        return Type.DML;
    }

    /** {@inheritDoc} */
    @Override public QueryPlan copy() {
        return new KeyValueModifyPlan(query(), textPlan, modifyNode, fieldsMetadata, paramsMetadata);
    }

    /**
     * @return Modify node.
     */
    public IgniteKeyValueModify modifyNode() {
        return modifyNode;
    }

    /**
     * @return Fields metadata.
     */
    public FieldsMetadata fieldsMetadata() {
        return fieldsMetadata;
    }

    /**
     * @return Parameters metadata.
     */
    public FieldsMetadata paramsMetadata() {
        return paramsMetadata;
    }

    /**
     * @return Text representation of query plan.
     */
    public String textPlan() {
        return textPlan;
    }
}
