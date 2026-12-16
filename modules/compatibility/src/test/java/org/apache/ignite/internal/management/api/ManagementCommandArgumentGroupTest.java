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

package org.apache.ignite.internal.management.api;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;
import org.apache.ignite.internal.management.api.ManagementCommandFormatTest.InitializedFlags;
import org.apache.ignite.internal.management.api.ManagementCommandFormatTest.NullableFlags;
import org.apache.ignite.internal.management.cache.CacheDistributionCommandArg;
import org.apache.ignite.internal.management.io.IoTestDiscoveryCommandArg;
import org.apache.ignite.internal.management.meta.MetaDetailsCommandArg;
import org.apache.ignite.internal.management.meta.MetaRemoveCommandArg;
import org.apache.ignite.internal.management.property.PropertyGetCommandArg;
import org.junit.Test;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.snapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatCompatibility.compare;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatTest.registry;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Compare snapshots of real argument declarations, including their initial values. */
public class ManagementCommandArgumentGroupTest {
    /** A required group has no selected member. */
    private static final String REQUIRED = "Required group tightened";

    /** An exclusive group has more than one selected member. */
    private static final String CONFLICT = "Arguments became mutually exclusive";

    /** Adding alternatives relaxes a required group. Making them exclusive rejects old combinations. */
    @Test
    public void testArgumentGroups() throws IOException {
        check(RequiredId.class, RequiredIdOrName.class);
        check(RequiredIdOrName.class, RequiredId.class, REQUIRED);
        check(RequiredIdOrName.class, MetaDetailsCommandArg.class, CONFLICT);
        check(MetaDetailsCommandArg.class, RequiredIdOrName.class);
    }

    /** A standalone mandatory option is compatible only if the previous group required the option itself. */
    @Test
    public void testGroupBecameStandalone() throws IOException {
        check(RequiredName.class, PropertyGetCommandArg.class);
        check(OptionalName.class, PropertyGetCommandArg.class, "Mandatory argument added");
    }

    /** A valid --interval previously allowed --samples to be omitted. */
    @Test
    public void testAlternativeBecameMandatory() throws IOException {
        ManagementCommandFormat cur = new ManagementCommandFormat(IoTestDiscoveryCommandArg.class, false);

        cur.required().add(Set.of("--samples"));

        assertEquals(List.of("Mandatory argument added [cmd=--test, args=[--samples]]"),
            compare(format(SamplesOrInterval.class), snapshot(Map.of("--test", cur)), Set.of()));
    }

    /** The CLI supplies false for omitted flags. A null initial value therefore counts in either case. */
    @Test
    public void testGroupedFlagDefaults() throws IOException {
        check(Supplied.class, InitializedFlags.class, REQUIRED);
        check(InitializedFlags.class, Supplied.class, REQUIRED);
        check(Always.class, Supplied.class, REQUIRED);
        check(Always.class, InitializedFlags.class, REQUIRED);
        check(Supplied.class, Always.class);
        check(InitializedFlags.class, Always.class);
    }

    /** A previously valid empty invocation can become invalid even when both added flags are optional. */
    @Test
    public void testNewFlags() throws IOException {
        check(NoArg.class, NullableFlags.class, CONFLICT);
        check(NoArg.class, InitializedFlags.class);
        check(NoArg.class, Supplied.class, REQUIRED);
    }

    /** Two nullable flags always count, so no selection can satisfy this exclusive group. */
    @Test
    public void testUnsatisfiableGroup() {
        IllegalStateException err = assertThrows(IllegalStateException.class, () -> check(NullableFlags.class, NullableFlags.class));

        assertTrue(err.getMessage(), err.getMessage().contains("--test"));
    }

    /** A changed default can make a group member start or stop counting. */
    @Test
    public void testGroupedScalarDefault() throws IOException {
        check(NullableMode.class, ChangedMode.class, REQUIRED);
        check(ChangedMode.class, NullableMode.class, CONFLICT);
        check(MetaDetailsCommandArg.class, ChangedId.class, REQUIRED, CONFLICT);
    }

    /** Only new defaults inside the old range can make a previously valid value stop counting. */
    @Test
    public void testWidenedIntegerDefaultInRequiredGroup() throws IOException {
        check(IntMode.class, BelowMinInt.class);
        check(IntMode.class, MinInt.class, REQUIRED);
    }

    /** An old float default can round a second argument away even when the new double default has the same spelling. */
    @Test
    public void testWidenedFloatDefaultInExclusiveGroup() throws IOException {
        String val = Double.toString(Math.nextUp(1.0));

        assertEquals(Float.valueOf(1), CommandUtils.parseVal(val, Float.class));
        assertEquals(Double.valueOf(Math.nextUp(1.0)), CommandUtils.parseVal(val, Double.class));

        ManagementCommandFormat cmd = new ManagementCommandFormat(NullableMode.class, false);

        cmd.args().put("--mode", ArgumentType.of(float.class));
        cmd.defaults().put("--mode", "1.0");

        String old = snapshot(Map.of("--test", cmd));

        cmd.args().put("--mode", ArgumentType.of(double.class));

        List<String> errs = compare(old, snapshot(Map.of("--test", cmd)), Set.of());

        assertEquals(1, errs.size());
        assertTrue(errs.toString(), errs.get(0).startsWith(CONFLICT));
    }

    /** A new rejection in a setter can break old scripts without changing the argument annotation. */
    @Test
    public void testNewSetterValidation() throws IOException {
        check(RequiredName.class, RestrictedName.class, "Review changed argument validation");
        check(RestrictedName.class, RequiredName.class);
    }

    /** A stricter limit can leave the number of validation checks unchanged. */
    @Test
    public void testStricterSetterValidation() throws IOException {
        check(NonEmptyName.class, RestrictedName.class, "Review changed argument validation");
    }

    /** An interval such as 200 can satisfy the old group without specifying the number of samples. */
    @Test
    public void testNarrowRequiredGroup() throws IOException {
        check(SamplesOrInterval.class, SamplesOnly.class, REQUIRED);
    }

    /** Both --samples 1 and --interval 200 can be supplied together in the old format. */
    @Test
    public void testMakeOptionsExclusive() throws IOException {
        check(IoTestDiscoveryCommandArg.class, Exclusive.class, CONFLICT);
    }

    /** Grouping an optional argument does not require inventing a valid value for the unrelated node ID. */
    @Test
    public void testValidatedPositionalArgument() throws IOException {
        check(CacheDistributionCommandArg.class, GroupedAttributes.class);
    }

    /** Even parsing a command can write to the filesystem. */
    @Test
    public void testDoesNotCallSetters() throws IOException {
        String json = snapshot(registry(GroupedOutput.class));

        assertEquals(List.of(), compare(json, json, Set.of()));
    }

    /** Check all rejection reasons for one command. */
    private static void check(
        Class<? extends IgniteDataTransferObject> oldCls,
        Class<? extends IgniteDataTransferObject> curCls,
        String... reasons
    ) throws IOException {
        List<String> errs = compare(format(oldCls), format(curCls), Set.of());
        String msg = oldCls.getSimpleName() + " -> " + curCls.getSimpleName() + ": " + errs;

        assertEquals(msg, reasons.length, errs.size());

        for (int i = 0; i < reasons.length; i++)
            assertTrue(msg, errs.get(i).startsWith(reasons[i] + " [cmd=--test,"));
    }

    /** @return Snapshot of one command with the given argument declaration. */
    private static String format(Class<? extends IgniteDataTransferObject> cls) throws IOException {
        return snapshot(Map.of("--test", new ManagementCommandFormat(cls, false)));
    }

    /** */
    @ArgumentGroup(value = {"name"}, optional = false)
    public static class RequiredName extends PropertyGetCommandArg {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"name"}, optional = false)
    public static class NonEmptyName extends RequiredName {
        /** */
        private static final long serialVersionUID = 0L;

        /** {@inheritDoc} */
        @Override public void name(String name) {
            if (name.length() < 1)
                throw new IllegalArgumentException("Invalid length");

            super.name(name);
        }
    }

    /** */
    @ArgumentGroup(value = {"name"}, optional = false)
    public static class RestrictedName extends RequiredName {
        /** */
        private static final long serialVersionUID = 0L;

        /** {@inheritDoc} */
        @Override public void name(String name) {
            if (name.length() < 2)
                throw new IllegalArgumentException("Invalid length");

            super.name(name);
        }
    }

    /** */
    @ArgumentGroup(value = {"name"}, optional = true)
    public static class OptionalName extends PropertyGetCommandArg {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"typeId"}, optional = false)
    public static class RequiredId extends MetaDetailsCommandArg {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"typeId", "typeName"}, optional = false)
    public static class RequiredIdOrName extends MetaDetailsCommandArg {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"typeId", "typeName"}, optional = false, onlyOneOf = true)
    public static class ChangedId extends MetaDetailsCommandArg {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public ChangedId() {
            typeId(37);
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = false, onlyOneOf = true)
    public static class NullableMode extends IntMode {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = false, onlyOneOf = true)
    public static class ChangedMode extends IntMode {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public ChangedMode() {
            mode(37);
        }
    }

    /** */
    @ArgumentGroup(value = {"clients", "servers"}, optional = false)
    public static class Supplied extends InitializedFlags {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public Supplied() {
            clients = false;
        }
    }

    /** */
    @ArgumentGroup(value = {"clients", "servers"}, optional = false)
    public static class Always extends NullableFlags {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public Always() {
            servers = false;
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = false)
    public static class IntMode extends PropertyGetCommandArg {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Argument
        private Integer mode;

        /** */
        public Integer mode() {
            return mode;
        }

        /** */
        public void mode(Integer mode) {
            this.mode = mode;
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = false)
    public static class MinInt extends PropertyGetCommandArg {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Argument
        private Long mode = (long)Integer.MIN_VALUE;

        /** */
        public Long mode() {
            return mode;
        }

        /** */
        public void mode(Long mode) {
            this.mode = mode;
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = false)
    public static class BelowMinInt extends MinInt {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public BelowMinInt() {
            mode(Integer.MIN_VALUE - 1L);
        }
    }

    /** */
    @ArgumentGroup(value = {"samples", "interval"}, optional = false)
    public static class SamplesOrInterval extends IoTestDiscoveryCommandArg {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"samples"}, optional = false)
    public static class SamplesOnly extends IoTestDiscoveryCommandArg {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"samples", "interval"}, optional = true, onlyOneOf = true)
    public static class Exclusive extends IoTestDiscoveryCommandArg {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"userAttributes"}, optional = true)
    public static class GroupedAttributes extends CacheDistributionCommandArg {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"typeId", "typeName"}, optional = false, onlyOneOf = true)
    @ArgumentGroup(value = {"out"}, optional = true)
    public static class GroupedOutput extends MetaRemoveCommandArg {
        /** */
        private static final long serialVersionUID = 0L;

        /** {@inheritDoc} */
        @Override public void out(String out) {
            throw new AssertionError("The output setter would open and delete a file.");
        }
    }
}
