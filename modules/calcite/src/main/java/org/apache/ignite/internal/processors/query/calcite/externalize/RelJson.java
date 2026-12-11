/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.ignite.internal.processors.query.calcite.externalize;

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.calcite.avatica.AvaticaUtils;
import org.apache.calcite.avatica.util.ByteString;
import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.avatica.util.TimeUnitRange;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.linq4j.tree.MethodDeclaration;
import org.apache.calcite.linq4j.tree.ParameterExpression;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollationImpl;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelDistribution.Type;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelFieldCollation.Direction;
import org.apache.calcite.rel.RelFieldCollation.NullDirection;
import org.apache.calcite.rel.RelInput;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.Spool;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeFactoryImpl.JavaType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexFieldCollation;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSlot;
import org.apache.calcite.rex.RexVariable;
import org.apache.calcite.rex.RexWindowBound;
import org.apache.calcite.rex.RexWindowBounds;
import org.apache.calcite.rex.RexWindowExclusion;
import org.apache.calcite.runtime.SqlFunctions;
import org.apache.calcite.sql.JoinConditionType;
import org.apache.calcite.sql.JoinType;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlExplain;
import org.apache.calcite.sql.SqlExplainFormat;
import org.apache.calcite.sql.SqlExplainLevel;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlInsertKeyword;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlJsonConstructorNullClause;
import org.apache.calcite.sql.SqlJsonQueryWrapperBehavior;
import org.apache.calcite.sql.SqlJsonValueEmptyOrErrorBehavior;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlMatchRecognize;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.SqlSyntax;
import org.apache.calcite.sql.SqlWindow;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.fun.SqlTrimFunction;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.validate.SqlNameMatchers;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.Util;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.marshaller.ClassLoaderUtils;
import org.apache.ignite.internal.processors.query.calcite.prepare.BaseQueryContext;
import org.apache.ignite.internal.processors.query.calcite.prepare.bounds.ExactBounds;
import org.apache.ignite.internal.processors.query.calcite.prepare.bounds.MultiBounds;
import org.apache.ignite.internal.processors.query.calcite.prepare.bounds.RangeBounds;
import org.apache.ignite.internal.processors.query.calcite.prepare.bounds.SearchBounds;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteRel;
import org.apache.ignite.internal.processors.query.calcite.trait.DistributionFunction;
import org.apache.ignite.internal.processors.query.calcite.trait.DistributionTrait;
import org.apache.ignite.internal.processors.query.calcite.trait.IgniteDistribution;
import org.apache.ignite.internal.processors.query.calcite.trait.IgniteDistributions;
import org.apache.ignite.internal.processors.query.calcite.type.IgniteCustomType;
import org.apache.ignite.internal.processors.query.calcite.type.IgniteTypeFactory;
import org.apache.ignite.internal.processors.query.calcite.util.Commons;
import org.apache.ignite.internal.processors.query.calcite.util.RexUtils;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.internal.U;

/**
 * Utilities for converting {@link RelNode} into JSON format.
 */
@SuppressWarnings({"rawtypes", "unchecked"})
class RelJson {
    /** */
    @SuppressWarnings("PublicInnerClass") @FunctionalInterface
    public static interface RelFactory extends Function<RelInput, RelNode> {
        /** {@inheritDoc} */
        @Override RelNode apply(RelInput input);
    }

    /** */
    private static final LoadingCache<String, RelFactory> FACTORIES_CACHE = CacheBuilder.newBuilder()
        .build(CacheLoader.from(RelJson::relFactory));

    /** */
    private static RelFactory relFactory(String typeName) {
        Class<?> clazz = null;

        if (!typeName.contains(".")) {
            for (String pkg_ : PACKAGES) {
                if ((clazz = classForName(pkg_ + typeName, true)) != null)
                    break;
            }
        }

        if (clazz == null)
            clazz = classForName(typeName, false);

        assert RelNode.class.isAssignableFrom(clazz);

        Constructor<RelNode> constructor;

        try {
            constructor = (Constructor<RelNode>)clazz.getConstructor(RelInput.class);
        }
        catch (NoSuchMethodException e) {
            throw new IgniteException("class does not have required constructor, "
                + clazz + "(RelInput)");
        }

        BlockBuilder builder = new BlockBuilder();
        ParameterExpression input_ = Expressions.parameter(RelInput.class);
        builder.add(Expressions.new_(constructor, input_));
        MethodDeclaration declaration = Expressions.methodDecl(
            Modifier.PUBLIC, RelNode.class, "apply", F.asList(input_), builder.toBlock());
        return Commons.compile(RelFactory.class, Expressions.toString(F.asList(declaration), "\n", true));
    }

    /** */
    private static final ImmutableMap<String, Enum<?>> ENUM_BY_NAME;

    /** Reversed {@link #ENUM_BY_NAME}, allows to skip building of the enum key on each serialization. */
    private static final Map<Enum<?>, String> NAME_BY_ENUM;

    /** */
    static {
        // Build a mapping from enum constants (e.g. LEADING) to the enum
        // that contains them (e.g. SqlTrimFunction.Flag). If there two
        // enum constants have the same name, the builder will throw.
        final ImmutableMap.Builder<String, Enum<?>> enumByName =
            ImmutableMap.builder();

        register(enumByName, JoinConditionType.class);
        register(enumByName, JoinType.class);
        register(enumByName, Direction.class);
        register(enumByName, NullDirection.class);
        register(enumByName, SqlTypeName.class);
        register(enumByName, SqlKind.class);
        register(enumByName, SqlSyntax.class);
        register(enumByName, SqlExplain.Depth.class);
        register(enumByName, SqlExplainFormat.class);
        register(enumByName, SqlExplainLevel.class);
        register(enumByName, SqlInsertKeyword.class);
        register(enumByName, SqlJsonConstructorNullClause.class);
        register(enumByName, SqlJsonQueryWrapperBehavior.class);
        register(enumByName, SqlJsonValueEmptyOrErrorBehavior.class);
        register(enumByName, SqlMatchRecognize.AfterOption.class);
        register(enumByName, SqlSelectKeyword.class);
        register(enumByName, SqlTrimFunction.Flag.class);
        register(enumByName, TimeUnitRange.class);
        register(enumByName, Spool.Type.class);
        register(enumByName, RexWindowExclusion.class);
        ENUM_BY_NAME = enumByName.build();

        Map<Enum<?>, String> nameByEnum = new HashMap<>(U.capacity(ENUM_BY_NAME.size()));

        ENUM_BY_NAME.forEach((name, val) -> nameByEnum.put(val, name));

        NAME_BY_ENUM = nameByEnum;
    }

    /** */
    private static void register(ImmutableMap.Builder<String, Enum<?>> builder, Class<? extends Enum> aClass) {
        String preffix = aClass.getSimpleName() + "#";
        for (Enum enumConstant : aClass.getEnumConstants())
            builder.put(preffix + enumConstant.name(), enumConstant);
    }

    /** */
    private static Class<?> classForName(String typeName, boolean skipNotFound) {
        try {
            return ClassLoaderUtils.forName(typeName);
        }
        catch (ClassNotFoundException e) {
            if (!skipNotFound)
                throw new IgniteException("unknown type " + typeName);
        }

        return null;
    }

    /** */
    private static final List<String> PACKAGES =
        ImmutableList.of(
            "org.apache.ignite.internal.processors.query.calcite.rel.",
            "org.apache.ignite.internal.processors.query.calcite.rel.agg.",
            "org.apache.ignite.internal.processors.query.calcite.rel.set.",
            "org.apache.calcite.rel.",
            "org.apache.calcite.rel.core.",
            "org.apache.calcite.rel.logical.",
            "org.apache.calcite.adapter.jdbc.",
            "org.apache.calcite.adapter.jdbc.JdbcRules$");

    /** Query context. */
    private final BaseQueryContext qctx;

    /** Operators resolved by this instance, the same operator is usually referenced many times within a plan. */
    private final Map<Map<String, Object>, SqlOperator> opCache = new HashMap<>();

    /** Types resolved by this instance (by JSON representation), the same type is usually referenced many times within a plan. */
    private final Map<Map<String, Object>, RelDataType> typeCache = new HashMap<>();

    /** JSON representation of operators serialized by this instance. */
    private final Map<SqlOperator, Object> opJsonCache = new IdentityHashMap<>();

    /** */
    RelJson(BaseQueryContext qctx) {
        this.qctx = qctx;
    }

    /** */
    Function<RelInput, RelNode> factory(String type) {
        return FACTORIES_CACHE.getUnchecked(type);
    }

    /** */
    String classToTypeName(Class<? extends RelNode> class_) {
        if (IgniteRel.class.isAssignableFrom(class_))
            return class_.getSimpleName();

        String canonicalName = class_.getName();
        for (String pkg_ : PACKAGES) {
            if (canonicalName.startsWith(pkg_)) {
                String remaining = canonicalName.substring(pkg_.length());
                if (remaining.indexOf('.') < 0 && remaining.indexOf('$') < 0)
                    return remaining;
            }
        }
        return canonicalName;
    }

    /** */
    Object toJson(Object value) {
        if (value == null
            || value instanceof Number
            || value instanceof String
            || value instanceof Boolean
            || value instanceof UUID)
            return value;
        else if (value instanceof Enum)
            return toJson((Enum)value);
        else if (value instanceof RexNode)
            return toJson((RexNode)value);
        else if (value instanceof Window.Group)
            return toJson((Window.Group)value);
        else if (value instanceof RexFieldCollation)
            return toJson((RexFieldCollation)value);
        else if (value instanceof RexWindowBound)
            return toJson((RexWindowBound)value);
        else if (value instanceof CorrelationId)
            return toJson((CorrelationId)value);
        else if (value instanceof List) {
            List<Object> list = list();
            for (Object o : (List)value)
                list.add(toJson(o));
            return list;
        }
        else if (value instanceof ImmutableBitSet) {
            List<Object> list = list();
            for (Integer integer : (ImmutableBitSet)value)
                list.add(toJson(integer));
            return list;
        }
        else if (value instanceof Set) {
            Set<Object> set = set();
            for (Object o : (Set)value)
                set.add(toJson(o));
            return set;
        }
        else if (value instanceof DistributionTrait)
            return toJson((DistributionTrait)value);
        else if (value instanceof AggregateCall)
            return toJson((AggregateCall)value);
        else if (value instanceof RelCollationImpl)
            return toJson((RelCollationImpl)value);
        else if (value instanceof RelDataType)
            return toJson((RelDataType)value);
        else if (value instanceof RelDataTypeField)
            return toJson((RelDataTypeField)value);
        else if (value instanceof ByteString)
            return toJson((ByteString)value);
        else if (value instanceof SearchBounds)
            return toJson((SearchBounds)value);
        else
            throw new UnsupportedOperationException("type not serializable: "
                + value + " (type " + value.getClass().getCanonicalName() + ")");
    }

    /** */
    RelCollation toCollation(List<Map<String, Object>> jsonFieldCollations) {
        if (jsonFieldCollations == null)
            return RelCollations.EMPTY;

        List<RelFieldCollation> fieldCollations = new ArrayList<>(jsonFieldCollations.size());

        for (Map<String, Object> jsonFieldCollation : jsonFieldCollations)
            fieldCollations.add(toFieldCollation(jsonFieldCollation));

        return RelCollations.of(fieldCollations);
    }

    /** */
    IgniteDistribution toDistribution(Object distribution) {
        if (distribution instanceof String) {
            switch ((String)distribution) {
                case "single":
                    return IgniteDistributions.single();
                case "any":
                    return IgniteDistributions.any();
                case "broadcast":
                    return IgniteDistributions.broadcast();
                case "random":
                    return IgniteDistributions.random();
            }
        }

        Map<String, Object> map = (Map<String, Object>)distribution;
        Number cacheId = (Number)map.get("cacheId");

        if (cacheId != null) {
            return IgniteDistributions.hash((List<Integer>)map.get("keys"),
                DistributionFunction.affinity(cacheId.intValue(), map.get("identity")));
        }

        return IgniteDistributions.hash((List<Integer>)map.get("keys"), DistributionFunction.hash());
    }

    /** */
    RelDataType toType(RelDataTypeFactory typeFactory, Object o) {
        if (o instanceof List) {
            List<Map<String, Object>> jsonList = (List<Map<String, Object>>)o;
            RelDataTypeFactory.Builder builder = typeFactory.builder();
            for (Map<String, Object> jsonMap : jsonList)
                builder.add((String)jsonMap.get("name"), toType(typeFactory, jsonMap));
            return builder.build();
        }
        else if (o instanceof Map) {
            Map<String, Object> map = (Map<String, Object>)o;

            // Parsed JSON tree is not modified, so its node can be used as a key without copying.
            RelDataType cached = typeCache.get(map);

            if (cached == null)
                typeCache.put(map, cached = toType0(typeFactory, map));

            return cached;
        }
        else {
            SqlTypeName sqlTypeName = toEnum(o);
            return typeFactory.createSqlType(sqlTypeName);
        }
    }

    /** */
    private RelDataType toType0(RelDataTypeFactory typeFactory, Map<String, Object> map) {
        String clazz = (String)map.get("class");

        if (clazz != null) {
            RelDataType type = typeFactory.createJavaType(classForName(clazz, false));

            if (Boolean.TRUE == map.get("nullable"))
                type = typeFactory.createTypeWithNullability(type, true);

            return type;
        }

        Object fields = map.get("fields");

        if (fields != null)
            return toType(typeFactory, fields);
        else {
            SqlTypeName sqlTypeName = toEnum(map.get("type"));
            Integer precision = (Integer)map.get("precision");
            Integer scale = (Integer)map.get("scale");
            RelDataType type = null;

            if (SqlTypeName.INTERVAL_TYPES.contains(sqlTypeName)) {
                TimeUnit startUnit = sqlTypeName.getStartUnit();
                TimeUnit endUnit = sqlTypeName.getEndUnit();
                type = typeFactory.createSqlIntervalType(
                    new SqlIntervalQualifier(startUnit, endUnit, SqlParserPos.ZERO));
            }
            else if (sqlTypeName == SqlTypeName.ARRAY) {
                type = typeFactory.createArrayType(toType(typeFactory, map.get("elementType")), -1);

                if (Boolean.TRUE == map.get("nullable"))
                    type = typeFactory.createTypeWithNullability(type, true);
            }
            else if (sqlTypeName == SqlTypeName.MAP)
                type = typeFactory.createMapType(
                    toType(typeFactory, map.get("keyType")),
                    toType(typeFactory, map.get("valueType"))
                );
            else if (sqlTypeName == SqlTypeName.ANY) {
                String customType = (String)map.get("customType");

                if (customType != null)
                    type = ((IgniteTypeFactory)typeFactory).createCustomType(classForName(customType, false));
            }
            else if (precision == null)
                type = typeFactory.createSqlType(sqlTypeName);
            else if (scale == null)
                type = typeFactory.createSqlType(sqlTypeName, precision);

            if (type == null)
                type = typeFactory.createSqlType(sqlTypeName, precision, scale);

            if (Boolean.TRUE == map.get("nullable"))
                type = typeFactory.createTypeWithNullability(type, true);

            return type;
        }
    }

    /** */
    RexNode toRex(RelInput relInput, Object o) {
        RelOptCluster cluster = relInput.getCluster();
        RexBuilder rexBuilder = cluster.getRexBuilder();
        if (o == null)
            return null;
        else if (o instanceof Map) {
            Map map = (Map)o;
            Map<String, Object> opMap = (Map)map.get("op");
            IgniteTypeFactory typeFactory = Commons.typeFactory(cluster);
            if (opMap != null) {
                if (map.containsKey("class"))
                    opMap.put("class", map.get("class"));
                List operands = (List)map.get("operands");
                List<RexNode> rexOperands = toRexList(relInput, operands);
                Object jsonType = map.get("type");

                SqlOperator operator = toOp(opMap);
                RelDataType type;
                if (jsonType != null)
                    type = toType(typeFactory, jsonType);
                else
                    type = rexBuilder.deriveReturnType(operator, rexOperands);

                if (map.containsKey("winAggregate")) {
                    Map<String, Object> winAggregate = (Map<String, Object>)map.get("winAggregate");
                    Integer ordinal = (Integer)winAggregate.get("ordinal");
                    Boolean distinct = (Boolean)winAggregate.get("distinct");
                    Boolean ignoreNulls = (Boolean)winAggregate.get("ignoreNulls");
                    return new Window.RexWinAggCall(
                        (SqlAggFunction)operator,
                        type,
                        rexOperands,
                        ordinal,
                        distinct,
                        ignoreNulls
                    );
                }

                return rexBuilder.makeCall(type, operator, rexOperands);
            }
            Integer input = (Integer)map.get("input");
            if (input != null) {
                // Check if it is a local ref.
                if (map.containsKey("type")) {
                    RelDataType type = toType(typeFactory, map.get("type"));
                    return map.get("dynamic") == Boolean.TRUE
                        ? rexBuilder.makeDynamicParam(type, input)
                        : rexBuilder.makeLocalRef(type, input);
                }

                List<RelNode> inputNodes = relInput.getInputs();
                int i = input;
                for (RelNode inputNode : inputNodes) {
                    RelDataType rowType = inputNode.getRowType();
                    if (i < rowType.getFieldCount()) {
                        RelDataTypeField field = rowType.getFieldList().get(i);
                        return rexBuilder.makeInputRef(field.getType(), input);
                    }
                    i -= rowType.getFieldCount();
                }
                throw new RuntimeException("input field " + input + " is out of range");
            }

            String field = (String)map.get("field");
            if (field != null) {
                Object jsonExpr = map.get("expr");
                RexNode expr = toRex(relInput, jsonExpr);
                return rexBuilder.makeFieldAccess(expr, field, true);
            }

            String correl = (String)map.get("correl");
            if (correl != null) {
                RelDataType type = toType(typeFactory, map.get("type"));
                return rexBuilder.makeCorrel(type, new CorrelationId(correl));
            }

            if (map.containsKey("literal")) {
                Object literal = map.get("literal");
                RelDataType type = toType(typeFactory, map.get("type"));

                if (literal == null)
                    return rexBuilder.makeNullLiteral(type);

                if (type.getSqlTypeName() == SqlTypeName.SYMBOL)
                    literal = toEnum(literal);
                else if (type.getSqlTypeName().getFamily() == SqlTypeFamily.BINARY)
                    literal = toByteString(literal);
                else if (type.getSqlTypeName().getFamily() == SqlTypeFamily.NUMERIC && literal instanceof Number)
                    literal = SqlFunctions.toBigDecimal((Number)literal);
                else if (type.getSqlTypeName() == SqlTypeName.UUID)
                    literal = UUID.fromString(literal.toString());

                return rexBuilder.makeLiteral(literal, type, true);
            }

            throw new UnsupportedOperationException("cannot convert to rex " + o);
        }
        else if (o instanceof Boolean)
            return rexBuilder.makeLiteral((Boolean)o);
        else if (o instanceof String)
            return rexBuilder.makeLiteral((String)o);
        else if (o instanceof Number) {
            Number number = (Number)o;
            if (number instanceof Double || number instanceof Float)
                return rexBuilder.makeApproxLiteral(
                    BigDecimal.valueOf(number.doubleValue()));
            else
                return rexBuilder.makeExactLiteral(
                    BigDecimal.valueOf(number.longValue()));
        }
        else
            throw new UnsupportedOperationException("cannot convert to rex " + o);
    }

    /** */
    SqlOperator toOp(Map<String, Object> map) {
        SqlOperator cached = opCache.get(map);

        if (cached != null)
            return cached;

        // in case different operator has the same kind, check with both name and kind.
        String name = map.get("name").toString();
        SqlKind sqlKind = toEnum(map.get("kind"));
        SqlSyntax sqlSyntax = toEnum(map.get("syntax"));
        List<SqlOperator> operators = new ArrayList<>();

        qctx.opTable().lookupOperatorOverloads(
            new SqlIdentifier(List.of(name.split("\\.")), SqlParserPos.ZERO),
            null,
            sqlSyntax,
            operators,
            SqlNameMatchers.liberal()
        );

        for (SqlOperator operator : operators) {
            if (operator.kind == sqlKind) {
                // The key is copied, because the source map is a part of the parsed JSON tree.
                opCache.put(new HashMap<>(map), operator);

                return operator;
            }
        }
        String cls_ = (String)map.get("class");
        if (cls_ != null)
            return AvaticaUtils.instantiatePlugin(SqlOperator.class, cls_);
        return null;
    }

    /** */
    <T> List<T> list() {
        return new ArrayList<>();
    }

    /** */
    <T> Set<T> set() {
        return new LinkedHashSet<>();
    }

    /** */
    <T> Map<String, T> map() {
        return new LinkedHashMap<>();
    }

    /** */
    <T extends Enum<T>> T toEnum(Object o) {
        if (o instanceof Map) {
            Map<String, Object> map = (Map<String, Object>)o;
            String cls_ = (String)map.get("class");
            String name = map.get("name").toString();
            return Util.enumVal((Class<T>)classForName(cls_, false), name);
        }

        assert o instanceof String && ENUM_BY_NAME.containsKey(o);

        String name = (String)o;
        return (T)ENUM_BY_NAME.get(name);
    }

    /** */
    private ByteString toByteString(Object o) {
        assert o instanceof String;

        return ByteString.of((String)o, 16);
    }

    /** */
    private RelFieldCollation toFieldCollation(Map<String, Object> map) {
        Integer field = (Integer)map.get("field");
        Direction direction = toEnum(map.get("direction"));
        NullDirection nullDirection = toEnum(map.get("nulls"));
        return new RelFieldCollation(field, direction, nullDirection);
    }

    /** */
    private List<RexFieldCollation> toRexFieldCollationList(RelInput relInput, List<Map<String, Object>> order) {
        if (order == null)
            return null;

        List<RexFieldCollation> list = new ArrayList<>(order.size());
        for (Map<String, Object> o : order) {
            RexNode expr = toRex(relInput, o.get("expr"));
            Set<SqlKind> directions = new HashSet<>();
            if (toEnum(o.get("direction")) == Direction.DESCENDING)
                directions.add(SqlKind.DESCENDING);
            if (toEnum(o.get("null-direction")) == NullDirection.FIRST)
                directions.add(SqlKind.NULLS_FIRST);
            else
                directions.add(SqlKind.NULLS_LAST);
            list.add(new RexFieldCollation(expr, directions));
        }
        return list;
    }

    /** */
    private RexWindowBound toRexWindowBound(RelInput input, Map<String, Object> map) {
        if (map == null)
            return null;

        String type = (String)map.get("type");
        switch (type) {
            case "CURRENT_ROW":
                return RexWindowBounds.create(
                    SqlWindow.createCurrentRow(SqlParserPos.ZERO), null);
            case "UNBOUNDED_PRECEDING":
                return RexWindowBounds.create(
                    SqlWindow.createUnboundedPreceding(SqlParserPos.ZERO), null);
            case "UNBOUNDED_FOLLOWING":
                return RexWindowBounds.create(
                    SqlWindow.createUnboundedFollowing(SqlParserPos.ZERO), null);
            case "PRECEDING":
                RexNode precedingOffset = toRex(input, map.get("offset"));
                return RexWindowBounds.create(null,
                    input.getCluster().getRexBuilder().makeCall(
                        SqlWindow.PRECEDING_OPERATOR, precedingOffset));
            case "FOLLOWING":
                RexNode followingOffset = toRex(input, map.get("offset"));
                return RexWindowBounds.create(null,
                    input.getCluster().getRexBuilder().makeCall(
                        SqlWindow.FOLLOWING_OPERATOR, followingOffset));
            default:
                throw new UnsupportedOperationException("cannot convert type to rex window bound " + type);
        }
    }

    /** */
    private List<RexNode> toRexList(RelInput relInput, List<?> operands) {
        List<RexNode> list = new ArrayList<>(operands.size());
        for (Object operand : operands)
            list.add(toRex(relInput, operand));
        return list;
    }

    /** */
    private SearchBounds toSearchBound(RelInput input, Map<String, Object> map) {
        if (map == null)
            return null;

        String type = (String)map.get("type");

        if (SearchBounds.Type.EXACT.name().equals(type))
            return new ExactBounds(null, toRex(input, map.get("bound")));
        else if (SearchBounds.Type.MULTI.name().equals(type))
            return new MultiBounds(null, toSearchBoundList(input, (List<Map<String, Object>>)map.get("bounds")));
        else if (SearchBounds.Type.RANGE.name().equals(type)) {
            return new RangeBounds(null,
                toRex(input, map.get("lowerBound")),
                toRex(input, map.get("upperBound")),
                (Boolean)map.get("lowerInclude"),
                (Boolean)map.get("upperInclude")
            );
        }

        throw new IllegalStateException("Unsupported search bound type: " + type);
    }

    /** */
    List<SearchBounds> toSearchBoundList(RelInput input, List<Map<String, Object>> bounds) {
        if (bounds == null)
            return null;

        List<SearchBounds> res = new ArrayList<>(bounds.size());

        for (Map<String, Object> bound : bounds)
            res.add(toSearchBound(input, bound));

        return res;
    }

    /** */
    Window.Group toWindowGroup(RelInput input, Map<String, Object> grp) {
        if (grp == null)
            return null;

        List<Window.RexWinAggCall> aggCalls = Commons.transform((List<Map<String, Object>>)grp.get("calls"),
            it -> (Window.RexWinAggCall)toRex(input, it));
        ImmutableBitSet partition = grp.get("partition") == null
            ? ImmutableBitSet.of()
            : ImmutableBitSet.of((Iterable<Integer>)grp.get("partition"));
        RelCollation order = grp.get("order") == null
            ? RelCollations.EMPTY
            : toCollation((List<Map<String, Object>>)grp.get("order"));

        RexWindowBound lowerBound;
        RexWindowBound upperBound;
        boolean rows;
        if (grp.get("rows-lower") != null) {
            lowerBound = toRexWindowBound(input, (Map)grp.get("rows-lower"));
            upperBound = toRexWindowBound(input, (Map)grp.get("rows-upper"));
            rows = true;
        }
        else if (grp.get("range-lower") != null) {
            lowerBound = toRexWindowBound(input, (Map)grp.get("range-lower"));
            upperBound = toRexWindowBound(input, (Map)grp.get("range-upper"));
            rows = false;
        }
        else
            throw new IllegalStateException("RANGE or ROWS clause missing");

        RexWindowExclusion exclude = toEnum(grp.get("exclude"));
        return new Window.Group(
            partition,
            rows,
            lowerBound,
            upperBound,
            exclude,
            order,
            aggCalls
        );
    }

    /** */
    private Object toJson(Enum<?> enum0) {
        String key = NAME_BY_ENUM.get(enum0);

        if (key != null)
            return key;

        Map<String, Object> map = map();
        map.put("class", enum0.getDeclaringClass().getName());
        map.put("name", enum0.name());
        return map;
    }

    /** */
    private Object toJson(AggregateCall node) {
        Map<String, Object> map = map();
        map.put("agg", toJson(node.getAggregation()));
        map.put("type", toJson(node.getType()));
        map.put("distinct", node.isDistinct());
        map.put("operands", node.getArgList());
        map.put("filter", node.filterArg);
        map.put("name", node.getName());
        map.put("coll", toJson(node.getCollation()));
        map.put("rexList", toJson(node.rexList));
        return map;
    }

    /** */
    private Object toJson(RelDataType node) {
        if (node instanceof JavaType) {
            Map<String, Object> map = map();
            map.put("class", ((JavaType)node).getJavaClass().getName());
            if (node.isNullable())
                map.put("nullable", true);

            return map;
        }
        if (node.isStruct()) {
            List<Object> list = list();
            for (RelDataTypeField field : node.getFieldList())
                list.add(toJson(field));
            return list;
        }
        else if (node.getSqlTypeName() == SqlTypeName.ARRAY) {
            Map<String, Object> map = map();
            map.put("type", toJson(node.getSqlTypeName()));
            map.put("elementType", toJson(node.getComponentType()));
            map.put("nullable", node.isNullable());
            return map;
        }
        else if (node.getSqlTypeName() == SqlTypeName.MAP) {
            Map<String, Object> map = map();
            map.put("type", toJson(node.getSqlTypeName()));
            map.put("keyType", toJson(node.getKeyType()));
            map.put("valueType", toJson(node.getValueType()));
            return map;
        }
        else {
            Map<String, Object> map = map();
            map.put("type", toJson(node.getSqlTypeName()));
            if (node.getSqlTypeName() == SqlTypeName.ANY && node instanceof IgniteCustomType)
                map.put("customType", ((IgniteCustomType)node).storageType().getTypeName());
            if (node.isNullable())
                map.put("nullable", true);
            if (node.getSqlTypeName().allowsPrec())
                map.put("precision", node.getPrecision());
            if (node.getSqlTypeName().allowsScale())
                map.put("scale", node.getScale());
            return map;
        }
    }

    /** */
    private Object toJson(RelDataTypeField node) {
        Map<String, Object> map;
        if (node.getType().isStruct()) {
            map = map();
            map.put("fields", toJson(node.getType()));
        }
        else
            map = (Map<String, Object>)toJson(node.getType());
        map.put("name", node.getName());
        return map;
    }

    /** */
    private Object toJson(CorrelationId node) {
        return node.getId();
    }

    /** */
    private Object toJson(RexNode node) {
        Map<String, Object> map;
        switch (node.getKind()) {
            case FIELD_ACCESS:
                map = map();
                RexFieldAccess fieldAccess = (RexFieldAccess)node;
                map.put("field", fieldAccess.getField().getName());
                map.put("expr", toJson(fieldAccess.getReferenceExpr()));

                return map;
            case LITERAL:
                RexLiteral literal = (RexLiteral)node;
                Object val = literal.getValue3();
                map = map();
                map.put("literal", toJson(val));
                map.put("type", toJson(node.getType()));

                return map;
            case INPUT_REF:
                map = map();
                map.put("input", ((RexSlot)node).getIndex());
                map.put("name", ((RexVariable)node).getName());

                return map;
            case DYNAMIC_PARAM:
                map = map();
                map.put("input", ((RexDynamicParam)node).getIndex());
                map.put("name", ((RexVariable)node).getName());
                map.put("type", toJson(node.getType()));
                map.put("dynamic", true);

                return map;
            case LOCAL_REF:
                map = map();
                map.put("input", ((RexSlot)node).getIndex());
                map.put("name", ((RexVariable)node).getName());
                map.put("type", toJson(node.getType()));

                return map;
            case CORREL_VARIABLE:
                map = map();
                map.put("correl", ((RexVariable)node).getName());
                map.put("type", toJson(node.getType()));

                return map;
            default:
                if (node instanceof RexCall) {
                    RexCall call = (RexCall)node;

                    // Removes call to SEARCH and the included Sarg and converts them to comparisons. The expansion is done
                    // lazily, when SEARCH is met, instead of rewriting of the whole expression tree on each nesting level.
                    if (call.getOperator() == SqlStdOperatorTable.SEARCH)
                        return toJson(RexUtils.expandSearchNullable(Commons.emptyCluster().getRexBuilder(), null, call));

                    map = map();
                    map.put("op", toJson(call.getOperator()));
                    List<Object> list = list();

                    for (RexNode operand : call.getOperands())
                        list.add(toJson(operand));

                    map.put("operands", list);
                    map.put("type", toJson(node.getType()));

                    if (call.getOperator() instanceof SqlFunction)
                        if (((SqlFunction)call.getOperator()).getFunctionType().isUserDefined()) {
                            SqlOperator op = call.getOperator();
                            map.put("class", op.getClass().getName());
                            map.put("deterministic", op.isDeterministic());
                            map.put("dynamic", op.isDynamicFunction());
                        }

                    if (call instanceof Window.RexWinAggCall) {
                        Map<String, Object> winAggregate = map();
                        winAggregate.put("ordinal", ((Window.RexWinAggCall)call).ordinal);
                        winAggregate.put("distinct", ((Window.RexWinAggCall)call).distinct);
                        winAggregate.put("ignoreNulls", ((Window.RexWinAggCall)call).ignoreNulls);
                        map.put("winAggregate", winAggregate);
                    }

                    return map;
                }
                throw new UnsupportedOperationException("unknown rex " + node);
        }
    }

    /** */
    private Object toJson(Window.Group grp) {
        Map<String, Object> map = map();
        map.put("calls", toJson(grp.aggCalls));
        if (!grp.keys.isEmpty())
            map.put("partition", toJson(grp.keys));
        if (!grp.orderKeys.getKeys().isEmpty())
            map.put("order", toJson(grp.orderKeys));
        if (grp.isRows) {
            map.put("rows-lower", toJson(grp.lowerBound));
            map.put("rows-upper", toJson(grp.upperBound));
        }
        else {
            map.put("range-lower", toJson(grp.lowerBound));
            map.put("range-upper", toJson(grp.upperBound));
        }
        map.put("exclude", toJson(grp.exclude));
        return map;
    }

    /** */
    private Object toJson(DistributionTrait distribution) {
        Type type = distribution.getType();

        switch (type) {
            case ANY:
            case BROADCAST_DISTRIBUTED:
            case RANDOM_DISTRIBUTED:
            case SINGLETON:

                return type.shortName;
            case HASH_DISTRIBUTED:
                Map<String, Object> map = map();
                List<Object> keys = list();
                for (Integer key : distribution.getKeys())
                    keys.add(toJson(key));

                map.put("keys", keys);

                DistributionFunction function = distribution.function();

                if (function.affinity()) {
                    map.put("cacheId", function.cacheId());
                    map.put("identity", function.identity().toString());
                }

                return map;
            default:
                throw new AssertionError("Unexpected distribution type.");
        }
    }

    /** */
    private Object toJson(RelCollationImpl node) {
        List<Object> list = list();
        for (RelFieldCollation fieldCollation : node.getFieldCollations()) {
            Map<String, Object> map = map();
            map.put("field", fieldCollation.getFieldIndex());
            map.put("direction", toJson(fieldCollation.getDirection()));
            map.put("nulls", toJson(fieldCollation.nullDirection));
            list.add(map);
        }
        return list;
    }

    /** */
    private Object toJson(RexFieldCollation collation) {
        Map<String, Object> map = map();
        map.put("expr", toJson(collation.left));
        map.put("direction", toJson(collation.getDirection()));
        map.put("null-direction", toJson(collation.getNullDirection()));
        return map;
    }

    /** */
    private Object toJson(RexWindowBound windowBound) {
        Map<String, Object> map = map();
        if (windowBound.isCurrentRow())
            map.put("type", "CURRENT_ROW");
        else if (windowBound.isUnbounded())
            map.put("type", windowBound.isPreceding() ? "UNBOUNDED_PRECEDING" : "UNBOUNDED_FOLLOWING");
        else {
            map.put("type", windowBound.isPreceding() ? "PRECEDING" : "FOLLOWING");
            map.put("offset", toJson(windowBound.getOffset()));
        }
        return map;
    }

    /** */
    private Object toJson(SqlOperator operator) {
        Object cached = opJsonCache.get(operator);

        if (cached != null)
            return cached;

        // User-defined operators are not yet handled.
        Map map = map();
        map.put("name", operator.getNameAsId().toString());
        map.put("kind", toJson(operator.kind));
        map.put("syntax", toJson(operator.getSyntax()));

        opJsonCache.put(operator, map);

        return map;
    }

    /** */
    private Object toJson(ByteString val) {
        return val.toString();
    }

    /** */
    private Object toJson(SearchBounds val) {
        Map map = map();
        map.put("type", val.type().name());

        if (val instanceof ExactBounds)
            map.put("bound", toJson(((ExactBounds)val).bound()));
        else if (val instanceof MultiBounds)
            map.put("bounds", toJson(((MultiBounds)val).bounds()));
        else {
            assert val instanceof RangeBounds : val;

            RangeBounds val0 = (RangeBounds)val;

            map.put("lowerBound", val0.lowerBound() == null ? null : toJson(val0.lowerBound()));
            map.put("upperBound", val0.upperBound() == null ? null : toJson(val0.upperBound()));
            map.put("lowerInclude", val0.lowerInclude());
            map.put("upperInclude", val0.upperInclude());
        }

        return map;
    }
}
