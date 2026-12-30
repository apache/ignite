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

import java.io.IOException;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.sql.SqlExplainLevel;
import org.apache.calcite.util.Pair;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteSystemProperties;
import org.apache.ignite.internal.processors.query.calcite.prepare.BaseQueryContext;

import static org.apache.ignite.IgniteSystemProperties.IGNITE_CALCITE_REL_JSON_PRETTY_PRINT;

/**
 * Callback for a relational expression to dump itself as JSON.
 *
 * @see RelJsonReader
 */
public class RelJsonWriter implements RelWriter {
    /** */
    private static final boolean PRETTY_PRINT = IgniteSystemProperties.getBoolean(IGNITE_CALCITE_REL_JSON_PRETTY_PRINT, false);

    /** Shared writer. {@link ObjectWriter} is immutable and thread-safe, its serializers cache is reused between calls. */
    private static final ObjectWriter WRITER = new ObjectMapper().writer().withRootName("rels");

    /** Shared pretty-printing writer. */
    private static final ObjectWriter PRETTY_WRITER = WRITER.with(new DefaultPrettyPrinter());

    /** */
    private final RelJson relJson;

    /** */
    private final List<Object> relList = new ArrayList<>();

    /** */
    private final Map<RelNode, String> relIdMap = new IdentityHashMap<>();

    /** */
    private final boolean pretty;

    /** */
    private String previousId;

    /** */
    private List<Pair<String, Object>> items = new ArrayList<>();

    /** */
    public static String toJson(RelNode rel) {
        RelJsonWriter writer = new RelJsonWriter(rel.getCluster(), PRETTY_PRINT);
        rel.explain(writer);

        return writer.asString();
    }

    /** */
    public RelJsonWriter(RelOptCluster cluster, boolean pretty) {
        this.pretty = pretty;

        relJson = new RelJson(cluster.getPlanner().getContext().unwrap(BaseQueryContext.class));
    }

    /** {@inheritDoc} */
    @Override public final void explain(RelNode rel, List<Pair<String, Object>> valueList) {
        explain_(rel, valueList);
    }

    /** {@inheritDoc} */
    @Override public SqlExplainLevel getDetailLevel() {
        return SqlExplainLevel.ALL_ATTRIBUTES;
    }

    /** {@inheritDoc} */
    @Override public RelWriter item(String term, Object value) {
        items.add(Pair.of(term, value));
        return this;
    }

    /** {@inheritDoc} */
    @Override public RelWriter done(RelNode node) {
        List<Pair<String, Object>> current0 = items;
        items = new ArrayList<>();
        explain_(node, current0);
        return this;
    }

    /** {@inheritDoc} */
    @Override public boolean nest() {
        return true;
    }

    /** */
    public String asString() {
        try {
            return (pretty ? PRETTY_WRITER : WRITER).writeValueAsString(relList);
        }
        catch (IOException e) {
            throw new IgniteException(e);
        }
    }

    /** */
    private void explain_(RelNode rel, List<Pair<String, Object>> values) {
        final Map<String, Object> map = relJson.map();

        map.put("id", null); // ensure that id is the first attribute
        map.put("relOp", relJson.classToTypeName(rel.getClass()));

        for (Pair<String, Object> val : values) {
            if (val.right instanceof RelNode)
                continue;

            map.put(val.left, relJson.toJson(val.right));
        }
        // omit 'inputs: ["3"]' if "3" is the preceding rel
        final List<Object> list = explainInputs(rel.getInputs());
        if (list.size() != 1 || !list.get(0).equals(previousId)) {
            map.put("inputs", list);
        }

        final String id = Integer.toString(relIdMap.size());
        relIdMap.put(rel, id);
        map.put("id", id);

        relList.add(map);
        previousId = id;
    }

    /** */
    private List<Object> explainInputs(List<RelNode> inputs) {
        final List<Object> list = relJson.list();
        for (RelNode input : inputs) {
            String id = relIdMap.get(input);
            if (id == null) {
                input.explain(this);
                id = previousId;
            }
            list.add(id);
        }
        return list;
    }
}
