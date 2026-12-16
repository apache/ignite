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
        check(IntMode.class, MinInt.class, REQUIRED);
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
}
