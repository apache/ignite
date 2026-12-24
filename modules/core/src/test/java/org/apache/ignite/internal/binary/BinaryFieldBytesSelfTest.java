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
 * distributed under the License is distributed to you, either express or
 * implied, by the Apache License, Version 2.0.
 */

package org.apache.ignite.internal.binary;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.apache.ignite.binary.BinaryObjectBuilder;
import org.apache.ignite.configuration.BinaryConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.binary.builder.BinaryObjectBuilders;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteUuid;
import org.apache.ignite.marshaller.MarshallerContextTestImpl;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests {@link BinaryFieldBytes} raw byte-field comparison.
 */
public class BinaryFieldBytesSelfTest {
    /** */
    private BinaryContext ctx;

    /** */
    @Before
    public void setUp() {
        BinaryMarshaller marsh = new BinaryMarshaller();

        marsh.setContext(new MarshallerContextTestImpl(null));

        ctx = U.binaryContext(marsh);
    }

    /** */
    @Test
    public void testSameInt() {
        BinaryObjectEx o1 = build("T", "int", 42, "other", "x");
        BinaryObjectEx o2 = build("T", "int", 42, "other", "x");

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "int"));
    }

    /** */
    @Test
    public void testDifferentInt() {
        BinaryObjectEx o1 = build("T", "int", 42, "other", "x");
        BinaryObjectEx o2 = build("T", "int", 43, "other", "x");

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "int"));
    }

    /** */
    @Test
    public void testDifferentOtherField() {
        BinaryObjectEx o1 = build("T", "int", 42, "other", "a");
        BinaryObjectEx o2 = build("T", "int", 42, "other", "b");

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "int"));
        assertFalse(BinaryFieldBytes.sameField(o1, o2, "other"));
    }

    /** */
    @Test
    public void testSameString() {
        BinaryObjectEx o1 = build("T", "str", "hello", "int", 1);
        BinaryObjectEx o2 = build("T", "str", "hello", "int", 1);

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "str"));
    }

    /** */
    @Test
    public void testDifferentStringSameLen() {
        BinaryObjectEx o1 = build("T", "str", "hello", "int", 1);
        BinaryObjectEx o2 = build("T", "str", "jello", "int", 1);

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "str"));
    }

    /** */
    @Test
    public void testDifferentStringDiffLen() {
        BinaryObjectEx o1 = build("T", "str", "hi", "int", 1);
        BinaryObjectEx o2 = build("T", "str", "hello", "int", 1);

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "str"));
    }

    /** */
    @Test
    public void testSameLong() {
        BinaryObjectEx o1 = build("T", "lng", 1234567890123L);
        BinaryObjectEx o2 = build("T", "lng", 1234567890123L);

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "lng"));
    }

    /** */
    @Test
    public void testDifferentLong() {
        BinaryObjectEx o1 = build("T", "lng", 1L);
        BinaryObjectEx o2 = build("T", "lng", 2L);

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "lng"));
    }

    /** */
    @Test
    public void testSameBoolean() {
        BinaryObjectEx o1 = build("T", "bool", true);
        BinaryObjectEx o2 = build("T", "bool", true);

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "bool"));
    }

    /** */
    @Test
    public void testDifferentBoolean() {
        BinaryObjectEx o1 = build("T", "bool", true);
        BinaryObjectEx o2 = build("T", "bool", false);

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "bool"));
    }

    /** */
    @Test
    public void testSameExplicitNull() {
        BinaryObjectEx o1 = buildWithExplicitNull("str");
        BinaryObjectEx o2 = buildWithExplicitNull("str");

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "str"));
    }

    /** */
    @Test
    public void testExplicitNullVsNonNull() {
        BinaryObjectEx o1 = buildWithExplicitNull("str");
        BinaryObjectEx o2 = build("T", "str", "hello", "int", 1);

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "str"));
    }

    /** */
    @Test
    public void testAbsentVsNull() {
        BinaryObjectEx o1 = build("T", "int", 1);
        BinaryObjectEx o2 = buildWithExplicitNull("str");

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "str"));
    }

    /** */
    @Test
    public void testSameShort() {
        BinaryObjectEx o1 = build("T", "s", (short)42);
        BinaryObjectEx o2 = build("T", "s", (short)42);

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "s"));
    }

    /** */
    @Test
    public void testDifferentShort() {
        BinaryObjectEx o1 = build("T", "s", (short)42);
        BinaryObjectEx o2 = build("T", "s", (short)43);

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "s"));
    }

    /** */
    @Test
    public void testSameTimestamp() {
        Timestamp ts = Timestamp.valueOf("2026-12-22 12:00:00.123");

        BinaryObjectEx o1 = build("T", "ts", ts);
        BinaryObjectEx o2 = build("T", "ts", ts);

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "ts"));
    }

    /** */
    @Test
    public void testSameUuid() {
        UUID id = UUID.randomUUID();

        BinaryObjectEx o1 = build("T", "uid", id);
        BinaryObjectEx o2 = build("T", "uid", id);

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "uid"));
    }

    /** */
    @Test
    public void testSameDecimal() {
        BigDecimal dec = new BigDecimal("123.456");

        BinaryObjectEx o1 = build("T", "dec", dec);
        BinaryObjectEx o2 = build("T", "dec", dec);

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "dec"));
    }

    /** */
    @Test
    public void testDifferentDecimal() {
        BinaryObjectEx o1 = build("T", "dec", new BigDecimal("123.456"));
        BinaryObjectEx o2 = build("T", "dec", new BigDecimal("123.457"));

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "dec"));
    }

    /** */
    @Test
    public void testBothNull() {
        assertTrue(BinaryFieldBytes.sameField(null, null, "f"));
    }

    /** */
    @Test
    public void testOneNull() {
        BinaryObjectEx o1 = build("T", "f", 1);

        assertFalse(BinaryFieldBytes.sameField(null, o1, "f"));
        assertFalse(BinaryFieldBytes.sameField(o1, null, "f"));
    }

    /** */
    @Test
    public void testDifferentTypeId() {
        BinaryObjectEx o1 = build("TypeA", "f", 42);
        BinaryObjectEx o2 = build("TypeB", "f", 42);

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "f"));
    }

    /** */
    @Test
    public void testMissingField() {
        BinaryObjectEx o1 = build("T", "a", 1);
        BinaryObjectEx o2 = build("T", "a", 1, "b", 2);

        // Field "b" doesn't exist in o1 → not the same.
        assertFalse(BinaryFieldBytes.sameField(o1, o2, "b"));

        // Field "a" exists in both and is equal.
        assertTrue(BinaryFieldBytes.sameField(o1, o2, "a"));
    }

    /**
     * Complex field values (collections) are compared as raw byte ranges too: different collections must
     * compare as different.
     */
    @Test
    public void testDifferentCollections() {
        BinaryObjectEx o1 = build("T", "list", Arrays.asList(1, 2));
        BinaryObjectEx o2 = build("T", "list", Arrays.asList(1, 2, 3));

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "list"));
    }

    /** */
    @Test
    public void testSameCollections() {
        BinaryObjectEx o1 = build("T", "list", Arrays.asList(1, 2, 3));
        BinaryObjectEx o2 = build("T", "list", Arrays.asList(1, 2, 3));

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "list"));
    }

    /**
     * Differs in the last field: its value end is taken from the raw offset, not from a next field offset.
     */
    @Test
    public void testDifferentLastField() {
        BinaryObjectEx o1 = build("T", "a", 1, "b", "x", "last", 10);
        BinaryObjectEx o2 = build("T", "a", 1, "b", "x", "last", 20);

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "last"));
        assertTrue(BinaryFieldBytes.sameField(o1, o2, "a"));
    }

    /**
     * Non-compact footer: field IDs are written into the footer (4 bytes per entry), which shifts all
     * footer positions.
     */
    @Test
    public void testNonCompactFooter() {
        BinaryContext nonCompact = nonCompactContext();

        BinaryObjectEx o1 = build(nonCompact, "T", "int", 42, "str", "x");
        BinaryObjectEx o2 = build(nonCompact, "T", "int", 42, "str", "y");

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "int"));
        assertFalse(BinaryFieldBytes.sameField(o1, o2, "str"));
    }

    /**
     * Field offset larger than 255 bytes: the footer uses 2-byte field offsets.
     */
    @Test
    public void testTwoByteFieldOffset() {
        String big = "x".repeat(300);

        BinaryObjectEx o1 = build("T", "big", big, "int", 1);
        BinaryObjectEx o2 = build("T", "big", big, "int", 2);

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "int"));
    }

    /**
     * IgniteUuid values are written inline via rawWriter(), but the built object carries no raw flag (the
     * writer rolls rawOffPos back after each nested writeObject), so the field bytes are compared exactly.
     */
    @Test
    public void testIgniteUuidFieldEquality() {
        IgniteUuid uid = new IgniteUuid(UUID.randomUUID(), 1);

        BinaryObjectEx o1 = build("T", "uid", uid, "int", 7);
        BinaryObjectEx o2 = build("T", "uid", uid, "int", 8);

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "uid"));
        assertFalse(BinaryFieldBytes.sameField(o1, o2, "int"));
    }

    /**
     * Regression: two different IgniteUuid values must never compare as the same field, including when the
     * IgniteUuid is the last field (its value end is taken from the object end, not from a next offset).
     */
    @Test
    public void testDifferentIgniteUuid() {
        IgniteUuid uid1 = new IgniteUuid(UUID.randomUUID(), 1);
        IgniteUuid uid2 = new IgniteUuid(UUID.randomUUID(), 1);

        BinaryObjectEx o1 = build("T", "int", 7, "uid", uid1);
        BinaryObjectEx o2 = build("T", "int", 7, "uid", uid2);

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "uid"));
        assertTrue(BinaryFieldBytes.sameField(o1, o2, "int"));
    }

    /**
     * A field that cannot be resolved in either object (name mismatch such as a SQL alias, or schema
     * evolution) is reported as changed: the in-place check treats this conservatively and rejects the
     * update.
     */
    @Test
    public void testNonExistentFieldNameBothAbsent() {
        BinaryObjectEx o1 = build("T", "a", 1);
        BinaryObjectEx o2 = build("T", "a", 1);

        assertFalse(BinaryFieldBytes.sameField(o1, o2, "nonexistent"));
    }

    /** */
    @Test
    public void testSameObject() {
        BinaryObjectEx o1 = build("T", "a", 1, "b", "x");

        assertTrue(BinaryFieldBytes.sameField(o1, o1, "a"));
        assertTrue(BinaryFieldBytes.sameField(o1, o1, "b"));
    }

    /** */
    @Test
    public void testMultipleFieldsAllSame() {
        BinaryObjectEx o1 = build("T", "i", 1, "s", "hello", "b", true);
        BinaryObjectEx o2 = build("T", "i", 1, "s", "hello", "b", true);

        assertTrue(BinaryFieldBytes.sameField(o1, o2, "i"));
        assertTrue(BinaryFieldBytes.sameField(o1, o2, "s"));
        assertTrue(BinaryFieldBytes.sameField(o1, o2, "b"));
    }

    /**
     * Builds a binary object with one field explicitly written as a NULL byte (the field is present in
     * the object, unlike {@code removeField}).
     *
     * @param nullField Name of the field to write as NULL.
     * @return Built binary object.
     */
    private BinaryObjectEx buildWithExplicitNull(String nullField) {
        BinaryObjectBuilder bldr = BinaryObjectBuilders.builder(ctx, "T");

        bldr.setField(nullField, null, String.class);
        bldr.setField("int", 1);

        return (BinaryObjectEx)bldr.build();
    }

    /**
     * Creates a binary context with the non-compact footer (field IDs are stored in the footer).
     *
     * @return Binary context.
     */
    private BinaryContext nonCompactContext() {
        BinaryMarshaller marsh = new BinaryMarshaller();

        marsh.setContext(new MarshallerContextTestImpl(null));

        BinaryConfiguration bcfg = new BinaryConfiguration();
        bcfg.setCompactFooter(false);

        IgniteConfiguration cfg = new IgniteConfiguration();
        cfg.setBinaryConfiguration(bcfg);

        return U.binaryContext(marsh, cfg);
    }

    /**
     * @param typeName Binary type name.
     * @param args Alternating field names and values.
     * @return Built binary object.
     */
    private BinaryObjectEx build(String typeName, Object... args) {
        return build(ctx, typeName, args);
    }

    /**
     * @param c Binary context to build the object with.
     * @param typeName Binary type name.
     * @param args Alternating field names and values.
     * @return Built binary object.
     */
    private BinaryObjectEx build(BinaryContext c, String typeName, Object... args) {
        BinaryObjectBuilder bldr = BinaryObjectBuilders.builder(c, typeName);

        for (int i = 0; i < args.length; i += 2) {
            String name = (String)args[i];

            Object val = args[i + 1];

            if (val == null)
                bldr.removeField(name);
            else if (val instanceof Integer)
                bldr.setField(name, val);
            else if (val instanceof Short)
                bldr.setField(name, val);
            else if (val instanceof Long)
                bldr.setField(name, val);
            else if (val instanceof Boolean)
                bldr.setField(name, val);
            else if (val instanceof String)
                bldr.setField(name, val);
            else if (val instanceof Timestamp)
                bldr.setField(name, val);
            else if (val instanceof UUID)
                bldr.setField(name, val);
            else if (val instanceof BigDecimal)
                bldr.setField(name, val);
            else if (val instanceof List)
                bldr.setField(name, val);
            else if (val instanceof IgniteUuid)
                bldr.setField(name, val);
            else
                throw new IllegalArgumentException("Unsupported type: " + val.getClass());
        }

        return (BinaryObjectEx)bldr.build();
    }
}
