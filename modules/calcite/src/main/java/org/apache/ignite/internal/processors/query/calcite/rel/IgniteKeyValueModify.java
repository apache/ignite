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

package org.apache.ignite.internal.processors.query.calcite.rel;

import java.util.List;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.AbstractRelNode;
import org.apache.calcite.rel.RelInput;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;

/**
 * Relational operator that represents a simple modification that can be translated to a single key-value cache
 * operation, bypassing the regular execution flow (fragments mapping, execution nodes tree, etc.).
 *
 * <p>Note: this node is not supposed to be a part of a distributed query plan, it is always the only node of the
 * plan and it is always executed on the initiator node, so it is never mapped and never converted to an execution
 * node.
 */
public class IgniteKeyValueModify extends AbstractRelNode implements IgniteRel {
    /** Enumeration of supported modification operations. */
    public enum Operation {
        /** Insert of a single row. */
        PUT
    }

    /** Target table. */
    private final RelOptTable tbl;

    /** Modification operation. */
    private final Operation op;

    /** Expressions representing the full row to insert (in terms of the table insert row type). */
    private final List<RexNode> expressions;

    /**
     * @param cluster Cluster this relational expression belongs to.
     * @param traits Traits of this relational expression.
     * @param tbl Target table.
     * @param op Modification operation.
     * @param expressions Expressions representing the row to modify.
     */
    public IgniteKeyValueModify(
        RelOptCluster cluster,
        RelTraitSet traits,
        RelOptTable tbl,
        Operation op,
        List<RexNode> expressions
    ) {
        super(cluster, traits);

        this.tbl = tbl;
        this.op = op;
        this.expressions = expressions;
    }

    /**
     * Creates a node from serialized {@link RelInput input}.
     *
     * @param input The input to create node from.
     */
    public IgniteKeyValueModify(RelInput input) {
        this(
            input.getCluster(),
            input.getTraitSet().replace(IgniteConvention.INSTANCE),
            input.getTable("table"),
            input.getEnum("operation", Operation.class),
            input.getExpressionList("expressions")
        );
    }

    /** {@inheritDoc} */
    @Override protected RelDataType deriveRowType() {
        return RelOptUtil.createDmlRowType(SqlKind.INSERT, getCluster().getTypeFactory());
    }

    /** {@inheritDoc} */
    @Override public RelOptTable getTable() {
        return tbl;
    }

    /** {@inheritDoc} */
    @Override public double estimateRowCount(RelMetadataQuery mq) {
        return 1.0D;
    }

    /** {@inheritDoc} */
    @Override public <T> T accept(IgniteRelVisitor<T> visitor) {
        return visitor.visit(this);
    }

    /** {@inheritDoc} */
    @Override public IgniteRel clone(RelOptCluster cluster, List<IgniteRel> inputs) {
        assert inputs.isEmpty() : inputs;

        return new IgniteKeyValueModify(cluster, getTraitSet(), tbl, op, expressions);
    }

    /** {@inheritDoc} */
    @Override public RelWriter explainTerms(RelWriter pw) {
        return super.explainTerms(pw)
            .item("table", tbl.getQualifiedName())
            .item("operation", op)
            .item("expressions", expressions);
    }

    /** @return Modification operation. */
    public Operation operation() {
        return op;
    }

    /** @return Expressions representing the row to modify. */
    public List<RexNode> expressions() {
        return expressions;
    }
}
