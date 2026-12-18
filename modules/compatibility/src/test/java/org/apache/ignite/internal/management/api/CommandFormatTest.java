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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.ignite.internal.commandline.ArgumentParser;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.StateCommand;
import org.apache.ignite.internal.management.SystemViewCommandArg;
import org.apache.ignite.internal.management.api.CommandFormat.ArgumentType;
import org.apache.ignite.internal.management.baseline.BaselineAutoAdjustCommandArg;
import org.apache.ignite.internal.management.baseline.BaselineVersionCommandArg;
import org.apache.ignite.internal.management.meta.MetaDetailsCommandArg;
import org.apache.ignite.internal.management.meta.MetaRemoveCommandArg;
import org.apache.ignite.internal.management.tx.TxCommandArg;
import org.apache.ignite.lang.IgniteExperimental;
import org.apache.ignite.lang.IgniteUuid;
import org.apache.ignite.logger.NullLogger;
import org.junit.Test;

import static org.apache.ignite.internal.management.api.CommandFormat.readSnapshot;
import static org.apache.ignite.internal.management.api.CommandFormat.snapshot;
import static org.apache.ignite.internal.management.api.CommandFormatChecker.compare;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Tests CLI command snapshots and backward compatibility. */
public class CommandFormatTest {
    /** Newly registered commands are covered automatically. */
    @Test
    public void testCommandRemoval() throws IOException {
        IgniteCommandRegistry reg = new IgniteCommandRegistry();
        String original = snapshot(reg);

        assertCompatible(original, original);

        reg.register(new TestStateCommand());

        String extended = snapshot(reg);

        assertTrue(readSnapshot(extended).get("--test-state").experimental());
        assertCompatible(original, extended);
        assertErrors(extended, original, "Command removed [cmd=--test-state]");
    }

    /** Removal exceptions apply only to the specified command subtree. */
    @Test
    public void testAllowedRemovals() throws IOException {
        CommandFormat cmd = emptyCommand();
        String oldJson = snapshot(Map.of("--test list", cmd, "--test list details", cmd, "--test lists", cmd));

        assertEquals(List.of("Command removed [cmd=--test lists]"), compare(oldJson, "{}", Set.of("--test list")));
        assertEquals(List.of(), compare(oldJson, "{}", Set.of("--test")));
    }

    /** Stable commands must remain available by default. */
    @Test
    public void testExperimentalCommand() throws IOException {
        String stable = commandJson(emptyCommand());
        String experimental = commandJson(new CommandFormat(NoArg.class, true));

        assertErrors(stable, experimental, "Command became experimental [cmd=--test]");
        assertCompatible(experimental, stable);
    }

    /** An option before the command can match a new root name. */
    @Test
    public void testCommandShadowsArgument() throws IOException {
        IgniteCommandRegistry reg = new IgniteCommandRegistry();
        TxCommandArg args = new ArgumentParser(NullLogger.INSTANCE, reg, null)
            .<TxCommandArg>parseAndValidate(List.of("--limit", "5", "--tx")).commandArg();

        assertEquals(Integer.valueOf(5), args.limit());

        CommandFormat cmd = readSnapshot(snapshot(reg)).get("--tx");
        String oldJson = snapshot(Map.of("--tx", cmd));
        String err = "Command shadows argument [cmd=--tx, arg=--limit]";

        for (String path : List.of("--limit", "--limit list")) {
            String curJson = snapshot(Map.of("--tx", cmd, path, emptyCommand()));

            assertErrors(oldJson, curJson, err);
            assertCompatible(curJson, curJson);
        }

        assertCompatible(oldJson, snapshot(Map.of("--tx", cmd, "--limits", cmd)));
    }

    /** A subcommand can shadow its parent's arguments. */
    @Test
    public void testSubcommandShadowsArgument() throws IOException {
        assertRegistryChange(cmds -> cmds.put("--tx --limit", emptyCommand()), "Subcommand shadows argument [cmd=--tx, arg=--limit]");

        // The node ID can precede --kill scan, leaving the cache name immediately after the command.
        assertRegistryChange(cmds -> cmds.put("--kill scan list", emptyCommand()),
            "Review possible subcommand collision [cmd=--kill scan, arg=cacheName, subcommand=list]");

        // A non-executable intermediate registry also consumes its name.
        assertRegistryChange(cmds -> cmds.put("--cache metrics enable list", emptyCommand()),
            "Review possible subcommand collision [cmd=--cache metrics, arg=operation, subcommand=enable]");
        assertRegistryChange(cmds -> cmds.put("--cache metrics list_items", emptyCommand()));
    }

    /** Options take precedence over positional strings and enum values. */
    @Test
    public void testOptionShadowsPositionalValue() throws IOException {
        assertOptionShadowsValue("--kill scan", "cacheName", "--dry-run");
        assertOptionShadowsValue("--cache idle_verify", "caches", "--dry-run");
        assertOptionShadowsValue("--cache metrics", "operation", "enable");
        assertRegistryChange(cmds -> cmds.get("--cache contention").args().put("--dry-run", ArgumentType.of(boolean.class)));
    }

    /** Existing optional arguments must remain available and optional. */
    @Test
    public void testArgumentChanges() throws IOException {
        CommandFormat cmd = emptyCommand();
        String empty = commandJson(cmd);

        cmd.args().put("--size", ArgumentType.of(int.class));

        String optional = commandJson(cmd);

        cmd.required().add(Set.of("--size"));

        String mandatory = commandJson(cmd);
        String added = "Mandatory argument added [cmd=--test, args=[--size]]";

        assertCompatible(empty, optional);
        assertErrors(empty, mandatory, added);
        assertErrors(optional, empty, "Argument removed [cmd=--test, arg=--size]");
        assertErrors(optional, mandatory, added);
        assertCompatible(mandatory, optional);

        cmd.args().put("--size", ArgumentType.of(boolean.class));

        assertErrors(empty, commandJson(cmd), added);
    }

    /** Positional order matters even for identical types. */
    @Test
    public void testPositionalOrder() throws IOException {
        CommandFormat cmd = emptyCommand();

        addPositional(cmd, "first", String.class);
        addPositional(cmd, "second", String.class);

        String oldJson = commandJson(cmd);

        addPositional(cmd, "count", int.class);
        assertCompatible(oldJson, commandJson(cmd));
        assertErrors(commandJson(cmd), oldJson, "Argument removed [cmd=--test, arg=count]");

        Collections.swap(cmd.positional(), 0, 1);

        assertErrors(oldJson, commandJson(cmd),
            "Positional argument moved [cmd=--test, arg=first, old=0, cur=1]",
            "Positional argument moved [cmd=--test, arg=second, old=1, cur=0]");

        Collections.swap(cmd.positional(), 0, 1);
        cmd.positional().set(1, "last");

        assertCompatible(oldJson, commandJson(cmd));
    }

    /** Node selectors are optional and mutually exclusive. */
    @Test
    public void testOptionalArgumentGroup() {
        CommandFormat view = new CommandFormat(SystemViewCommandArg.class, false);

        assertEquals(List.of(Set.of("0")), view.required());
        assertEquals(List.of(Set.of("--node-ids", "--node-id", "--all-nodes")), view.onlyOneOf());
        assertEquals(ArgumentType.of(UUID[].class), view.args().get("--node-ids"));
    }

    /** Auto-adjust accepts a positional enum or an unprefixed timeout. */
    @Test
    public void testBaselineAutoAdjustGroup() {
        CommandFormat cmd = new CommandFormat(BaselineAutoAdjustCommandArg.class, false);

        assertEquals(List.of(Set.of("0", "timeout")), cmd.required());
        assertEquals(Set.of("ENABLE", "DISABLE"), cmd.args().get("0").values());
        assertEquals(Set.of("0", "timeout"), cmd.defaults().keySet());
    }

    /** CLI argument names must be unique regardless of case. */
    @Test
    public void testDuplicateArgumentName() {
        IllegalStateException err = assertThrows(IllegalStateException.class, () -> new CommandFormat(DuplicateArgs.class, false));

        assertEquals("Duplicate argument [class=" + DuplicateArgs.class.getName() + ", arg=--typeid]", err.getMessage());
    }

    /** Reading defaults must avoid setter side effects. */
    @Test
    public void testDoesNotCallSetters() {
        CommandFormat cmd = new CommandFormat(GroupedOutput.class, false);

        assertTrue(cmd.defaults().containsKey("--out"));
    }

    /** A zero type ID counts as absent. */
    @Test
    public void testTypeIdDefault() {
        IgniteCommandRegistry reg = new IgniteCommandRegistry();

        IllegalArgumentException err = assertThrows(IllegalArgumentException.class,
            () -> new ArgumentParser(NullLogger.INSTANCE, reg, null).parseAndValidate(List.of("--meta", "details", "--typeId", "0")));

        assertTrue(err.getMessage(), err.getMessage().startsWith("One of "));

        MetaDetailsCommandArg parsed = new ArgumentParser(NullLogger.INSTANCE, reg, null)
            .<MetaDetailsCommandArg>parseAndValidate(List.of("--meta", "details", "--typeId", "0", "--typeName", "T")).commandArg();

        assertEquals("T", parsed.typeName());

        CommandFormat cmd = new CommandFormat(MetaDetailsCommandArg.class, false);

        assertEquals(ArgumentType.of(int.class), cmd.args().get("--typeid"));
        assertEquals("0", cmd.defaults().get("--typeid"));
        assertNull(cmd.defaults().get("--typename"));
    }

    /** Required groups must retain all existing alternatives. */
    @Test
    public void testRequiredGroup() throws IOException {
        CommandFormat cmd = new CommandFormat(MetaDetailsCommandArg.class, false);
        String alternatives = commandJson(cmd);

        cmd.required().set(0, Set.of("--typeid"));

        String narrowed = commandJson(cmd);

        assertCompatible(narrowed, alternatives);
        assertErrors(alternatives, narrowed, "Required group tightened [cmd=--test, args=[--typeid]]");

        cmd.defaults().clear();
        cmd.onlyOneOf().clear();

        assertErrors(alternatives, commandJson(cmd), "Mandatory argument added [cmd=--test, args=[--typeid]]");
        assertCompatible(narrowed, commandJson(cmd));
    }

    /** A topology version of zero stops counting when it becomes the group default. */
    @Test
    public void testStandaloneArgumentJoinsRequiredGroup() throws IOException {
        CommandFormat cmd = new CommandFormat(BaselineVersionCommandArg.class, false);
        String standalone = commandJson(cmd);

        cmd.args().put("--latest", ArgumentType.of(boolean.class));
        cmd.defaults().put("--latest", "false");
        cmd.defaults().put("0", "0");
        cmd.required().set(0, Set.of("0", "--latest"));

        assertErrors(standalone, commandJson(cmd), "Review changed group default [cmd=--test, arg=topologyVersion]");

        cmd.defaults().put("0", null);

        assertCompatible(standalone, commandJson(cmd));
    }

    /** The metric name still satisfies the group when the interval is zero. */
    @Test
    public void testMandatoryArgumentsJoinRequiredGroup() throws IOException {
        assertRegistryChange(cmds -> {
            CommandFormat cmd = cmds.get("--metric --configure-hitrate");

            cmd.required().clear();
            cmd.required().add(Set.of("0", "1"));
            cmd.defaults().put("0", null);
            cmd.defaults().put("1", "0");
        });
    }

    /** Exclusive groups must preserve valid option combinations. */
    @Test
    public void testExclusiveGroup() throws IOException {
        CommandFormat cmd = new CommandFormat(TxCommandArg.class, false);
        String exclusive = commandJson(cmd);

        cmd.onlyOneOf().clear();

        String unrestricted = commandJson(cmd);

        assertCompatible(exclusive, unrestricted);
        assertErrors(unrestricted, exclusive, "Arguments became mutually exclusive [cmd=--test, args=[--clients, --nodes, --servers]]");

        cmd.args().remove("--nodes");
        cmd.defaults().remove("--nodes");
        cmd.onlyOneOf().add(Set.of("--servers", "--clients"));

        assertCompatible(commandJson(cmd), exclusive);
    }

    /** A new default can make a supplied argument count as absent. */
    @Test
    public void testGroupDefault() throws IOException {
        assertRegistryChange(cmds -> cmds.get("--meta details").defaults().put("--typeid", "1"),
            "Review changed group default [cmd=--meta details, arg=--typeid]");
    }

    /** Scalars and arrays share widening rules. */
    @Test
    public void testArgumentTypeChange() throws IOException {
        CommandFormat cmd = emptyCommand();

        cmd.args().put("--limit", ArgumentType.of(int.class));

        String oldJson = commandJson(cmd);

        cmd.args().put("--limit", ArgumentType.of(long.class));

        String wide = commandJson(cmd);

        assertCompatible(oldJson, wide);
        assertErrors(wide, oldJson, "Argument type changed [cmd=--test, arg=--limit, old=" + ArgumentType.of(long.class)
            + ", cur=" + ArgumentType.of(int.class) + ']');

        assertTrue(ArgumentType.of(Long.class).accepts(ArgumentType.of(int.class)));
        assertTrue(ArgumentType.of(long[].class).accepts(ArgumentType.of(Integer[].class)));
        assertTrue(ArgumentType.of(double.class).accepts(ArgumentType.of(float.class)));

        assertFalse(ArgumentType.of(UUID.class).accepts(ArgumentType.of(IgniteUuid.class)));
        assertFalse(ArgumentType.of(int[].class).accepts(ArgumentType.of(long[].class)));
        assertFalse(ArgumentType.of(long[].class).accepts(ArgumentType.of(int.class)));
    }

    /** Floating-point types reject hexadecimal integers. */
    @Test
    public void testHexadecimalIntegers() {
        for (Class<?> integer : List.of(int.class, long.class)) {
            assertEquals(16, ((Number)CommandUtils.parseVal("0x10", integer)).intValue());

            for (Class<?> floating : List.of(float.class, double.class)) {
                assertThrows(NumberFormatException.class, () -> CommandUtils.parseVal("0x10", floating));
                assertFalse(ArgumentType.of(floating).accepts(ArgumentType.of(integer)));
            }
        }
    }

    /** A char[] holds one CLI value even when it contains commas. */
    @Test
    public void testTextWidening() {
        assertEquals("a,b", new String(CommandUtils.parseVal("a,b", char[].class)));
        assertTrue(ArgumentType.of(String.class).accepts(ArgumentType.of(char[].class)));
        assertFalse(ArgumentType.of(String[].class).accepts(ArgumentType.of(char[].class)));
        assertTrue(ArgumentType.of(String.class).accepts(ArgumentType.of(RoundingMode.class)));
        assertTrue(ArgumentType.of(String[].class).accepts(ArgumentType.of(RoundingMode[].class)));
        assertFalse(ArgumentType.of(String.class).accepts(ArgumentType.of(RoundingMode[].class)));
        assertFalse(ArgumentType.of(RoundingMode.class).accepts(ArgumentType.of(String.class)));
    }

    /** Enum arrays must accept all old constants. */
    @Test
    public void testEnumValues() {
        ArgumentType old = ArgumentType.of(RoundingMode[].class);
        ArgumentType cur = new ArgumentType("enum", true, Set.of("UP"));

        assertFalse(cur.accepts(old));
        assertTrue(old.accepts(cur));
    }

    /** Checks for a positional value collision. */
    private static void assertOptionShadowsValue(String cmd, String arg, String option) throws IOException {
        assertRegistryChange(cmds -> cmds.get(cmd).args().put(option, ArgumentType.of(boolean.class)),
            "Review possible option collision [cmd=" + cmd + ", arg=" + arg + ", option=" + option + ']');
    }

    /** Compares a modified snapshot with its baseline. */
    private static void assertRegistryChange(Consumer<Map<String, CommandFormat>> change, String... expected) throws IOException {
        String oldJson = snapshot(new IgniteCommandRegistry());
        Map<String, CommandFormat> cmds = readSnapshot(oldJson);

        change.accept(cmds);

        assertErrors(oldJson, snapshot(cmds), expected);
    }

    /** Expects no compatibility errors. */
    private static void assertCompatible(String oldJson, String curJson) throws IOException {
        assertErrors(oldJson, curJson);
    }

    /** Checks the exact list of errors. */
    private static void assertErrors(String oldJson, String curJson, String... expected) throws IOException {
        assertEquals(List.of(expected), compare(oldJson, curJson, Set.of()));
    }

    /** @return A command format with no arguments. */
    private static CommandFormat emptyCommand() {
        return new CommandFormat(NoArg.class, false);
    }

    /** Appends a positional argument. */
    private static void addPositional(CommandFormat cmd, String name, Class<?> type) {
        cmd.args().put(String.valueOf(cmd.positional().size()), ArgumentType.of(type));
        cmd.positional().add(name);
    }

    /** @return JSON snapshot of the test command. */
    private static String commandJson(CommandFormat cmd) throws IOException {
        return snapshot(Map.of("--test", cmd));
    }

    /** Command registered after the first snapshot. */
    @IgniteExperimental
    private static class TestStateCommand extends StateCommand {
        // No-op.
    }

    /** Declares typeid alongside the inherited typeId. */
    public static class DuplicateArgs extends MetaDetailsCommandArg {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Argument
        private String typeid;
    }

    /** Fails if the snapshot calls the output setter. */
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
