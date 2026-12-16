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
import java.math.RoundingMode;
import java.util.List;
import java.util.Set;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.api.ManagementCommandFormatTest.InitializedFlags;
import org.apache.ignite.internal.management.api.ManagementCommandFormatTest.NullableFlags;
import org.apache.ignite.internal.management.meta.MetaDetailsCommandArg;
import org.apache.ignite.internal.management.property.PropertyGetCommandArg;
import org.junit.Test;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.snapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatCompatibility.baseline;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatCompatibility.compare;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatTest.registry;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Compare actual argument declarations so that the CLI validates both sides of each change. */
public class ManagementCommandArgumentGroupTest {
    /** A required group has no selected member. */
    private static final String REQUIRED = "One of ";

    /** An exclusive group has more than one selected member. */
    private static final String CONFLICT = "Only one of ";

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
        check(OptionalName.class, PropertyGetCommandArg.class, "Mandatory argument(s) missing: [--name]");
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

        check(ExclusiveSupplied.class, ExclusiveAlways.class, CONFLICT);
        check(ExclusiveAlways.class, ExclusiveSupplied.class, REQUIRED);
        check(ExclusiveSupplied.class, ExclusiveOmitted.class, REQUIRED, CONFLICT);
    }

    /** Inverting both flags exchanges the required and exclusive constraints. */
    @Test
    public void testInvertedFlagDefaults() throws IOException {
        check(InitializedFlags.class, Inverted.class);
        check(Inverted.class, InitializedFlags.class);
        check(ExclusiveOmitted.class, ExclusiveInverted.class);
        check(InitializedFlags.class, NullableInverted.class, CONFLICT);
        check(NullableInverted.class, InitializedFlags.class);
        check(InitializedFlags.class, ExtraFlag.class, CONFLICT);
    }

    /** A previously valid empty invocation can become invalid even when both added flags are optional. */
    @Test
    public void testNewFlags() throws IOException {
        check(NoArg.class, NullableFlags.class, CONFLICT);
        check(NoArg.class, InitializedFlags.class);
        check(NoArg.class, Supplied.class, REQUIRED);
    }

    /** A group that cannot be exercised must not silently pass the comparison. */
    @Test
    public void testNoAcceptedInvocation() {
        IllegalStateException err = assertThrows(IllegalStateException.class, () -> check(NullableFlags.class, NullableFlags.class));

        assertTrue(err.getMessage(), err.getMessage().contains("--test"));
    }

    /** The old and new defaults must both be tried, alone and alongside a non-default value. */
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
        check(IntMode.class, AboveMaxInt.class);
        check(IntMode.class, MinInt.class, REQUIRED);
        check(IntMode.class, MaxInt.class, REQUIRED);
    }

    /** A spelling ignored by the old parser can count after widening, even with an unchanged default. */
    @Test
    public void testWidenedDefaultInExclusiveGroup() throws IOException {
        check(EnumMode.class, StringMode.class, CONFLICT);
        check(FloatMode.class, DoubleMode.class, CONFLICT);
        check(FloatNaN.class, DoubleNaN.class);
        check(NullableFloat.class, NullableDouble.class);
    }

    /** Check all observed rejection reasons and make sure no unrelated command fails. */
    private static void check(
        Class<? extends IgniteDataTransferObject> oldCls,
        Class<? extends IgniteDataTransferObject> curCls,
        String... reasons
    ) throws IOException {
        IgniteCommandRegistry cur = registry(curCls);
        String curJson = snapshot(cur);
        List<String> errs = compare(baseline(registry(oldCls), curJson), curJson, Set.of(), cur, Set.of());
        String msg = oldCls.getSimpleName() + " -> " + curCls.getSimpleName() + ": " + errs;

        if (reasons.length == 0)
            assertEquals(msg, List.of(), errs);
        else {
            for (String reason : reasons)
                assertTrue(msg, errs.stream().anyMatch(err -> err.contains(reason)));

            for (String err : errs)
                assertTrue(msg, err.contains("cmd=--test,") && List.of(reasons).stream().anyMatch(err::contains));
        }
    }

    /** */
    @ArgumentGroup(value = {"name"}, optional = false)
    public static class RequiredName extends PropertyGetCommandArg {
        /** */
        private static final long serialVersionUID = 0L;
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
    @ArgumentGroup(value = {"clients", "servers"}, optional = false, onlyOneOf = true)
    public static class ExclusiveSupplied extends Supplied {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"clients", "servers"}, optional = false, onlyOneOf = true)
    public static class ExclusiveAlways extends Always {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"clients", "servers"}, optional = false, onlyOneOf = true)
    public static class ExclusiveOmitted extends InitializedFlags {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"clients", "servers"}, optional = true, onlyOneOf = true)
    public static class Inverted extends Supplied {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public Inverted() {
            servers = true;
        }
    }

    /** */
    @ArgumentGroup(value = {"clients", "servers"}, optional = false, onlyOneOf = true)
    public static class ExclusiveInverted extends Inverted {
        /** */
        private static final long serialVersionUID = 0L;
    }

    /** */
    @ArgumentGroup(value = {"clients", "servers"}, optional = true, onlyOneOf = true)
    public static class NullableInverted extends NullableFlags {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public NullableInverted() {
            servers = true;
        }
    }

    /** */
    @ArgumentGroup(value = {"clients", "servers", "extra"}, optional = true, onlyOneOf = true)
    public static class ExtraFlag extends Inverted {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Argument
        private boolean extra = true;

        /** */
        public boolean extra() {
            return extra;
        }

        /** */
        public void extra(boolean extra) {
            this.extra = extra;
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
    @ArgumentGroup(value = {"name", "mode"}, optional = true, onlyOneOf = true)
    public static class EnumMode extends PropertyGetCommandArg {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Argument
        private RoundingMode mode = RoundingMode.UP;

        /** */
        public RoundingMode mode() {
            return mode;
        }

        /** */
        public void mode(RoundingMode mode) {
            this.mode = mode;
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = true, onlyOneOf = true)
    public static class StringMode extends PropertyGetCommandArg {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Argument
        private String mode = "UP";

        /** */
        public String mode() {
            return mode;
        }

        /** */
        public void mode(String mode) {
            this.mode = mode;
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = true, onlyOneOf = true)
    public static class FloatMode extends PropertyGetCommandArg {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Argument
        private Float mode = 1f;

        /** */
        public Float mode() {
            return mode;
        }

        /** */
        public void mode(Float mode) {
            this.mode = mode;
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = true, onlyOneOf = true)
    public static class DoubleMode extends PropertyGetCommandArg {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Argument
        private Double mode = 1d;

        /** */
        public Double mode() {
            return mode;
        }

        /** */
        public void mode(Double mode) {
            this.mode = mode;
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = false)
    public static class MaxInt extends MinInt {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public MaxInt() {
            mode((long)Integer.MAX_VALUE);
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
    @ArgumentGroup(value = {"name", "mode"}, optional = false)
    public static class AboveMaxInt extends MinInt {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public AboveMaxInt() {
            mode(Integer.MAX_VALUE + 1L);
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = true, onlyOneOf = true)
    public static class FloatNaN extends FloatMode {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public FloatNaN() {
            mode(Float.NaN);
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = true, onlyOneOf = true)
    public static class DoubleNaN extends DoubleMode {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public DoubleNaN() {
            mode(Double.NaN);
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = true, onlyOneOf = true)
    public static class NullableFloat extends FloatMode {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public NullableFloat() {
            mode(null);
        }
    }

    /** */
    @ArgumentGroup(value = {"name", "mode"}, optional = true, onlyOneOf = true)
    public static class NullableDouble extends DoubleMode {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public NullableDouble() {
            mode(null);
        }
    }
}
