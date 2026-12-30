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

import java.math.RoundingMode;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.HashMultiset;
import org.apache.ignite.internal.commandline.ArgumentParser;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.api.CommandFormat.ArgumentType;
import org.apache.ignite.internal.management.api.TestCommands.Registry;
import org.apache.ignite.internal.management.cache.CacheIdleVerifyCommandArg;
import org.apache.ignite.internal.management.cache.CacheMetricsCommandArg;
import org.apache.ignite.internal.management.meta.MetaDetailsCommandArg;
import org.apache.ignite.internal.management.meta.MetaRemoveCommandArg;
import org.apache.ignite.internal.management.tx.TxCommandArg;
import org.apache.ignite.lang.IgniteUuid;
import org.apache.ignite.logger.NullLogger;
import org.junit.BeforeClass;
import org.junit.Test;

import static org.apache.commons.io.IOUtils.resourceToByteArray;
import static org.apache.ignite.internal.management.api.CommandFormat.compare;
import static org.apache.ignite.internal.management.api.CommandFormat.readSnapshot;
import static org.apache.ignite.internal.management.api.CommandFormat.snapshot;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Tests CLI command snapshots and backward compatibility. */
public class CommandFormatTest {
    /** */
    private static TestCommands old;

    /** */
    private static TestCommands cur;

    /** */
    @BeforeClass
    public static void compileCommands() throws Exception {
        old = TestCommands.compile("old");
        cur = TestCommands.compile("new");
    }

    /** */
    @Test
    public void testCommandSnapshots() throws Exception {
        checkSnapshot("old", old.snapshotCommands);
        checkSnapshot("new", cur.snapshotCommands);
    }

    /** */
    @Test
    public void testUnchangedCommandsAreCompatible() throws Exception {
        for (TestCommands cmds : List.of(old, cur)) {
            for (Registry reg : List.of(cmds.snapshotCommands, cmds.rootCollisions, cmds.subcommandCollisions, cmds.argumentChanges)) {
                String json = snapshot(reg);

                assertEquals(List.of(), compare(json, json, Set.of()));
            }
        }
    }

    /** */
    @Test
    public void testCommandRemovalsAndExperimentalStatus() throws Exception {
        String oldJson = snapshot(old.snapshotCommands);
        String curJson = snapshot(cur.snapshotCommands);

        List<String> errs = List.of(
            "Command removed [cmd=--list]",
            "Command removed [cmd=--list details]",
            "Command removed [cmd=--lists]",
            "Command became experimental [cmd=--status]"
        );

        assertEquals(errs, compare(oldJson, curJson, Set.of()));

        // --lists is a separate command.
        assertEquals(List.of("Command removed [cmd=--lists]", "Command became experimental [cmd=--status]"),
            compare(oldJson, curJson, Set.of("--list")));

        assertEquals(List.of(), compare(curJson, oldJson, Set.of("--status --auto-adjust")));
    }

    /** */
    @Test
    public void testWiderQueueSizeAndOptionalArgumentsAreCompatible() throws Exception {
        assertCompatible("Contention");
    }

    /** */
    @Test
    public void testIncompatibleCheckpointOptions() throws Exception {
        assertIncompatible("Checkpoint",
            "Argument removed [cmd=--checkpoint, arg=--wait-for-finish]",
            "Argument type changed [cmd=--checkpoint, arg=--timeout, old=long, cur=int]",
            "Mandatory argument added [cmd=--checkpoint, args=[--reason]]",
            "Mandatory argument added [cmd=--checkpoint, args=[--force]]"
        );
    }

    /** */
    @Test
    public void testReorderedPositionalArguments() throws Exception {
        assertIncompatible("Copy",
            "Positional argument moved [cmd=--copy, arg=source, old=0, cur=1]",
            "Positional argument moved [cmd=--copy, arg=destination, old=1, cur=0]",
            "Argument removed [cmd=--copy, arg=count]"
        );
    }

    /** A zero type ID counts as absent. */
    @Test
    public void testTypeIdAndNameGroup() throws Exception {
        IllegalArgumentException err = assertThrows(IllegalArgumentException.class, () -> parse("--meta", "details", "--typeId", "0"));

        assertTrue(err.getMessage(), err.getMessage().startsWith("One of "));

        MetaDetailsCommandArg arg = parse("--meta", "details", "--typeId", "0", "--typeName", "T");

        assertEquals("T", arg.typeName());

        assertIncompatible("Details", "Required group tightened [cmd=--details, args=[--typeid]]");
        assertIncompatible("ById", "Mandatory argument added [cmd=--by-id, args=[--typeid]]");
        assertIncompatible("Lookup", "Review changed group default [cmd=--lookup, arg=--typeid]");
    }

    /** */
    @Test
    public void testNodeSelectorGroup() throws Exception {
        assertIncompatible("Nodes", "Arguments became mutually exclusive [cmd=--nodes, args=[--clients, --nodes, --servers]]");
        assertCompatible("Hosts");
        assertIncompatible("Flags", "Omitted flags count as set in exclusive group [cmd=--flags, flags=[--remote]]");
    }

    /** */
    @Test
    public void testVersionGroupDefault() throws Exception {
        assertIncompatible("Version", "Review changed group default [cmd=--version, arg=topologyVersion]");
        assertCompatible("BoxedVersion");
    }

    /** */
    @Test
    public void testMetricNameSatisfiesGroupWithZeroInterval() throws Exception {
        assertCompatible("Hitrate");
    }

    /** */
    @Test
    public void testRootCommandCollisions() throws Exception {
        TxCommandArg tx = parse("--limit", "5", "--tx");
        CacheIdleVerifyCommandArg verify = parse("--limit", "--cache", "idle_verify");

        assertEquals(Integer.valueOf(5), tx.limit());
        assertArrayEquals(new String[] {"--limit"}, verify.caches());

        assertIncompatible(old.rootCollisions, cur.rootCollisions,
            "Command shadows argument [cmd=--tx, arg=--limit]",
            "Command shadows argument [cmd=--tx, arg=--min-size]",
            "Commands may shadow positional arguments [cmds=[--limit, --limits, --min-size]]"
        );
    }

    /** A subcommand can consume an option, its value, or a positional argument. */
    @Test
    public void testSubcommandCollisions() throws Exception {
        CacheMetricsCommandArg arg = parse("--caches", "--cache", "metrics", "list_items", "enable");

        assertArrayEquals(new String[] {"list_items"}, arg.caches());

        assertIncompatible(old.subcommandCollisions, cur.subcommandCollisions,
            "Subcommand shadows argument [cmd=--tx, arg=--limit]",
            "Review possible subcommand collision [cmd=--scan, arg=cacheName, subcommand=list]",
            "Review possible subcommand collision [cmd=--cache metrics, arg=operation, subcommand=enable]",
            "Review possible subcommand collision [cmd=--cache metrics, arg=--caches, subcommand=list_items]"
        );
    }

    /** Checks options that shadow positional values. */
    @Test
    public void testOptionCollisions() throws Exception {
        assertIncompatible("Scan", "Review possible option collision [cmd=--scan, arg=cacheName, option=--dry-run]");
        assertIncompatible("Verify", "Review possible option collision [cmd=--verify, arg=caches, option=--dry-run]");
        assertIncompatible("Metrics", "Review possible option collision [cmd=--metrics, arg=operation, option=enable]");
    }

    /** CLI argument names must be unique regardless of case. */
    @Test
    public void testDuplicateArgumentName() {
        IllegalStateException err = assertThrows(IllegalStateException.class, () -> new CommandFormat(DuplicateArgs.class, false));

        assertEquals("Duplicate argument [class=" + DuplicateArgs.class.getName() + ", arg=--typeid]", err.getMessage());
    }

    /** */
    @Test
    public void testDoesNotCallSetters() {
        assertTrue(new CommandFormat(GroupedOutput.class, false).defaults().containsKey("--out"));
    }

    /** Scalars and arrays follow the same widening rules. */
    @Test
    public void testArgumentTypes() {
        assertTrue(canChangeType(int.class, Long.class));
        assertTrue(canChangeType(Integer[].class, long[].class));
        assertTrue(canChangeType(float.class, double.class));

        assertFalse(canChangeType(IgniteUuid.class, UUID.class));
        assertFalse(canChangeType(long[].class, int[].class));
        assertFalse(canChangeType(int.class, long[].class));

        for (Class<?> integer : List.of(int.class, long.class)) {
            assertEquals(16, ((Number)CommandUtils.parseVal("0x10", integer)).intValue());

            for (Class<?> floating : List.of(float.class, double.class)) {
                assertThrows(NumberFormatException.class, () -> CommandUtils.parseVal("0x10", floating));
                assertFalse(canChangeType(integer, floating));
            }
        }
    }

    /** A char[] holds one CLI value, while an enum array holds multiple values. */
    @Test
    public void testTextAndEnumTypes() {
        assertEquals("a,b", new String(CommandUtils.parseVal("a,b", char[].class)));
        assertTrue(canChangeType(char[].class, String.class));
        assertFalse(canChangeType(char[].class, String[].class));
        assertTrue(canChangeType(RoundingMode.class, String.class));
        assertTrue(canChangeType(RoundingMode[].class, String[].class));
        assertFalse(canChangeType(RoundingMode[].class, String.class));
        assertFalse(canChangeType(String.class, RoundingMode.class));

        ArgumentType allModes = ArgumentType.of(RoundingMode[].class);
        ArgumentType onlyUp = new ArgumentType("enum", true, Set.of("UP"));

        assertEquals("enum[] [UP]", onlyUp.toString());
        assertFalse(onlyUp.accepts(allModes));
        assertTrue(allModes.accepts(onlyUp));
    }

    /** */
    private static boolean canChangeType(Class<?> from, Class<?> to) {
        return ArgumentType.of(to).accepts(ArgumentType.of(from));
    }

    /** */
    private static <A extends IgniteDataTransferObject> A parse(String... args) {
        return new ArgumentParser(NullLogger.INSTANCE, new IgniteCommandRegistry(), null).<A>parseAndValidate(List.of(args)).commandArg();
    }

    /** Verifies the JSON independently of formatting and property order. */
    private static void checkSnapshot(String ver, Registry reg) throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        byte[] exp = resourceToByteArray("/command-format/" + ver + "/TestCommand.json");

        assertEquals(ver, mapper.readTree(exp), mapper.readTree(snapshot(reg)));
    }

    /** */
    private static void assertCompatible(String name) throws Exception {
        assertEquals(name, List.of(), checkChanges(old.argumentChanges.only(name), cur.argumentChanges.only(name)));
    }

    /** */
    private static void assertIncompatible(String name, String... expErrs) throws Exception {
        assertIncompatible(old.argumentChanges.only(name), cur.argumentChanges.only(name), expErrs);
    }

    /** Checks error counts in any order. */
    private static void assertIncompatible(Registry oldReg, Registry curReg, String... expErrs) throws Exception {
        assertTrue("Specify at least one expected error", expErrs.length > 0);
        assertEquals(HashMultiset.create(List.of(expErrs)), HashMultiset.create(checkChanges(oldReg, curReg)));
    }

    /** */
    private static List<String> checkChanges(Registry oldReg, Registry curReg) throws Exception {
        String oldJson = snapshot(oldReg);
        String curJson = snapshot(curReg);

        assertNotEquals("Identical command fixtures", readSnapshot(oldJson), readSnapshot(curJson));

        return compare(oldJson, curJson, Set.of());
    }

    /** Declares typeid alongside the inherited typeId. */
    public static class DuplicateArgs extends MetaDetailsCommandArg {
        /** */
        @Argument private String typeid;
    }

    /** */
    @ArgumentGroup(value = {"out"}, optional = true)
    public static class GroupedOutput extends MetaRemoveCommandArg {
        /** {@inheritDoc} */
        @Override public void out(String out) {
            throw new AssertionError("The output setter would open and delete a file.");
        }
    }
}
