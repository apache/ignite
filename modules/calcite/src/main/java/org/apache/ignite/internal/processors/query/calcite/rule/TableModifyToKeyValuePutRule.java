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

package org.apache.ignite.internal.processors.query.calcite.rule;

import java.util.List;
import com.google.common.collect.ImmutableList;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalTableModify;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.validate.SqlUserDefinedFunction;
import org.apache.calcite.util.ControlFlowException;
import org.apache.calcite.util.Util;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteConvention;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteKeyValueModify;
import org.apache.ignite.internal.processors.query.calcite.schema.CacheTableDescriptor;
import org.apache.ignite.internal.processors.query.calcite.trait.IgniteDistributions;
import org.apache.ignite.internal.util.typedef.F;
import org.immutables.value.Value;

/**
 * Rule that converts {@link TableModify} representing INSERT operation with a determined source (single tuple
 * of values, optionally with a projection on top of it) to a key-value PUT operation.
 *
 * <p>Note: at the moment, this rule supports only single row insert.
 */
@Value.Enclosing
public class TableModifyToKeyValuePutRule extends RelRule<TableModifyToKeyValuePutRule.Config> {
    /** Instance for INSERT with VALUES source. */
    public static final RelOptRule VALUES = Config.VALUES.toRule();

    /** Instance for INSERT with projection over VALUES source. */
    public static final RelOptRule PROJECT = Config.PROJECT.toRule();

    /** */
    private TableModifyToKeyValuePutRule(Config cfg) {
        super(cfg);
    }

    /** {@inheritDoc} */
    @Override public void onMatch(RelOptRuleCall call) {
        LogicalTableModify modify = call.rel(0);

        List<RexNode> expressions;

        if (call.getRelList().size() == 2) {
            // Currently this branch is not involved, https://issues.apache.org/jira/browse/IGNITE-29382
            LogicalValues values = call.rel(1);

            expressions = cast(values.getTuples().get(0));
        }
        else {
            LogicalProject project = call.rel(1);
            LogicalValues values = call.rel(2);

            if (!Values.isSingleValue(values))
                return;

            ImmutableList<RexLiteral> inputExpressions = F.first(values.getTuples());

            try {
                expressions = new RexShuttle() {
                    @Override public RexNode visitInputRef(RexInputRef inputRef) {
                        return inputExpressions.get(inputRef.getIndex());
                    }

                    @Override public RexNode visitCall(RexCall call) {
                        if (call.getOperator() instanceof SqlUserDefinedFunction)
                            throw Util.FoundOne.NULL; // UDF not supported, it can be pushed as single fragment to server node.

                        return super.visitCall(call);
                    }
                }.apply(project.getProjects());
            }
            catch (ControlFlowException ignored) {
                // Fall back.
                return;
            }
        }

        call.transformTo(
            new IgniteKeyValueModify(
                modify.getCluster(),
                modify.getCluster().traitSetOf(IgniteConvention.INSTANCE).replace(IgniteDistributions.single()),
                modify.getTable(),
                IgniteKeyValueModify.Operation.PUT,
                expressions
            )
        );
    }

    /** */
    private static <T> T cast(Object src) {
        return (T)src;
    }

    /** */
    private static boolean supported(LogicalTableModify modify) {
        if (!modify.isInsert())
            return false;

        CacheTableDescriptor desc = modify.getTable().unwrap(CacheTableDescriptor.class);

        // If the interceptor cancels the write, the result of the key-value operation is indistinguishable from
        // the duplicate key case.
        return desc != null && !desc.hasInterceptor();
    }

    /** Rule configuration. */
    @SuppressWarnings("ClassNameSameAsAncestorName")
    @Value.Immutable
    public interface Config extends RelRule.Config {
        /** */
        Config VALUES = ImmutableTableModifyToKeyValuePutRule.Config.of()
            .withDescription("TableModifyToKeyValuePutRule:VALUES")
            .withOperandSupplier(o0 ->
                o0.operand(LogicalTableModify.class)
                    .predicate(TableModifyToKeyValuePutRule::supported)
                    .oneInput(o1 ->
                        o1.operand(LogicalValues.class)
                            .predicate(values -> values.getTuples().size() == 1)
                            .noInputs()))
            .as(Config.class);

        /** */
        Config PROJECT = ImmutableTableModifyToKeyValuePutRule.Config.of()
            .withDescription("TableModifyToKeyValuePutRule:PROJECT")
            .withOperandSupplier(o0 ->
                o0.operand(LogicalTableModify.class)
                    .predicate(TableModifyToKeyValuePutRule::supported)
                    .oneInput(o1 ->
                        o1.operand(LogicalProject.class)
                            .oneInput(o2 ->
                                o2.operand(LogicalValues.class)
                                    .predicate(values -> values.getTuples().size() == 1)
                                    .noInputs())))
            .as(Config.class);

        /** {@inheritDoc} */
        @Override default TableModifyToKeyValuePutRule toRule() {
            return new TableModifyToKeyValuePutRule(this);
        }
    }
}
