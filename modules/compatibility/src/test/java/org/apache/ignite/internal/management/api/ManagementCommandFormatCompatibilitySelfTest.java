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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import com.google.common.collect.Iterators;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.StateCommand;
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;
import org.apache.ignite.internal.management.tx.TxCommandArg;
import org.junit.Test;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.readSnapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormat.snapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatCompatibility.compare;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatTest.registry;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Tests whether a change to the command format breaks existing CLI invocations. */
public class ManagementCommandFormatCompatibilitySelfTest {
    /** The registry must be compatible with itself, including existing command and option names. */
    @Test
    public void testUnchangedRegistry() throws IOException {
        String json = snapshot(new IgniteCommandRegistry());

        assertCompatible(json, json);
    }

    /** A newly registered command is covered as soon as it appears in the baseline. */
    @Test
    public void testCommandRemoval() throws IOException {
        String original = snapshot(registry(NoArg.class));
        String extended = snapshot(registry(NoArg.class, new TestStateCommand()));

        assertCompatible(original, extended);
        assertErrors(extended, original, "Command removed [cmd=--test --state]");
        assertErrors(original, snapshot(new IgniteCommandRegistry()), "Command removed [cmd=--test]");
    }

    /** A removal exception covers a command and its descendants without hiding similarly named siblings. */
    @Test
    public void testAllowedRemovals() throws IOException {
        ManagementCommandFormat cmd = command();
        String oldJson = snapshot(Map.of("--test list", cmd, "--test list details", cmd, "--test lists", cmd));

        assertEquals(List.of("Command removed [cmd=--test lists]"), compare(oldJson, "{}", Set.of("--test list")));
        assertEquals(List.of(), compare(oldJson, "{}", Set.of("--test")));
    }

    /** Previously stable commands must remain available without enabling experimental commands. */
    @Test
    public void testExperimentalCommand() throws IOException {
        String stable = commandJson(command());
        String experimental = commandJson(new ManagementCommandFormat(NoArg.class, true));

        assertErrors(stable, experimental, "Command became experimental [cmd=--test]");
        assertCompatible(experimental, stable);
    }

    /** An option preceding the command can select a newly introduced top-level command or registry. */
    @Test
    public void testCommandShadowsArgument() throws IOException {
        ManagementCommandFormat cmd = new ManagementCommandFormat(TxCommandArg.class, false);
        String oldJson = commandJson(cmd);

        for (String path : List.of("--limit", "--limit list")) {
            String curJson = snapshot(Map.of("--test", cmd, path, command()));

            assertErrors(oldJson, curJson, "Command shadows argument [cmd=--test, arg=--limit]");
            assertEquals(List.of("Command shadows argument [cmd=--test, arg=--limit]"),
                compare(oldJson, curJson, Set.of(), Set.of("--limit")));
            assertCompatible(curJson, curJson);
        }

        assertCompatible(oldJson, snapshot(Map.of("--test", cmd, "--limits", cmd)));
    }

    /** A root can consume a positional value before the intended command, even after an earlier positional value. */
    @Test
    public void testCommandShadowsPositionalValue() throws IOException {
        IgniteCommandRegistry old = new IgniteCommandRegistry();

        assertTrue(Iterators.removeIf(old.commands(), e -> e.getKey().equals("Event")));

        String oldJson = snapshot(old);
        String curJson = snapshot(new IgniteCommandRegistry());
        List<String> errs = compare(oldJson, curJson, Set.of());

        assertTrue(errs.toString(), errs.contains(
            "Command shadows positional argument [cmd=--change-tag, arg=newTagValue, command=--event]"));
        assertTrue(errs.toString(), errs.contains(
            "Command shadows positional argument [cmd=--cache distribution, arg=caches, command=--event]"));
        assertEquals(List.of(), compare(oldJson, curJson, Set.of(), Set.of("--event")));
    }

    /** New subcommands can consume an option or the first positional value of an executable parent. */
    @Test
    public void testSubcommandShadowsArgument() throws IOException {
        assertChanges(cmds -> cmds.put("--tx --limit", command()), "Subcommand shadows argument [cmd=--tx, arg=--limit]");

        // A non-executable intermediate registry also consumes its name.
        assertChanges(cmds -> cmds.put("--cache metrics enable list", command()),
            "Subcommand shadows argument [cmd=--cache metrics, arg=enable]");
        assertChanges(cmds -> cmds.put("--cache metrics list_items", command()));
    }

    /** Both the formatted key and the spelling accepted by command lookup matter. */
    @Test
    public void testNumericSubcommandShadowsPositionalValue() throws IOException {
        assertSubcommandShadowsValue("--cache contention", "4_2");
        assertSubcommandShadowsValue("--cache contention", "0x_1_0");
        assertSubcommandShadowsValue("--encryption reencryption_rate_limit", "nan");
        assertSubcommandShadowsValue("--encryption reencryption_rate_limit", "infinity");
        assertChanges(cmds -> cmds.put("--cache metrics 0", command()));
    }

    /** The CLI validates query, transaction and node identifiers more strictly than free text. */
    @Test
    public void testOptionShadowsValidatedString() throws IOException {
        assertChanges(cmds -> cmds.get("--kill sql").args().put("--dry-run", ArgumentType.of(boolean.class)));
        assertOptionShadowsValue("--kill sql", "queryId", "a-b-c-d-e_1");
        assertChanges(cmds -> cmds.get("--tx --info").args().put("--dry-run", ArgumentType.of(boolean.class)));
        assertOptionShadowsValue("--tx --info", "value", "a-b-c-d-e-f");
        assertOptionShadowsValue("--cache list", "regex", "--dry-run");
        assertOptionShadowsValue("--cache distribution", "caches", "--dry-run");
    }

    /** Named options take precedence over positional values at any index. */
    @Test
    public void testOptionShadowsPositionalValue() throws IOException {
        assertOptionShadowsValue("--kill scan", "cacheName", "--dry-run");
        assertOptionShadowsValue("--kill scan", "cacheName", "dry-run");
        assertOptionShadowsValue("--cache metrics", "operation", "enable");
        assertOptionShadowsValue("--encryption reencryption_rate_limit", "newLimit", "nan");
        assertOptionShadowsValue("--cache contention", "nodeId", "a-b-c-d-e");
        assertOptionShadowsValue("--kill compute", "sessionId", "a-b-c-d-e-f");
        assertChanges(cmds -> cmds.get("--kill compute").args().put("timeout", ArgumentType.of(boolean.class)));
    }

    /** Optional arguments can be added but cannot be removed or made mandatory. */
    @Test
    public void testArgumentChanges() throws IOException {
        ManagementCommandFormat cmd = command();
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

    /** Scalar and array arguments follow the same widening rules. */
    @Test
    public void testArgumentTypeChange() throws IOException {
        ManagementCommandFormat cmd = command();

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

        assertFalse(ArgumentType.of(int.class).accepts(ArgumentType.of(long.class)));
        assertFalse(ArgumentType.of(int[].class).accepts(ArgumentType.of(long[].class)));
        assertFalse(ArgumentType.of(long[].class).accepts(ArgumentType.of(int.class)));
    }

    /** Moving a positional field changes the meaning of an invocation even if the types match. */
    @Test
    public void testPositionalOrder() throws IOException {
        ManagementCommandFormat cmd = command();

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

    /** Check a new child against the first positional value of the old command. */
    private static void assertSubcommandShadowsValue(String cmd, String child) throws IOException {
        assertChanges(cmds -> cmds.put(cmd + " " + child, command()),
            "Subcommand shadows argument [cmd=" + cmd + ", arg=" + child + ']');
    }

    /** Check a new option against the named positional field. */
    private static void assertOptionShadowsValue(String cmd, String arg, String option) throws IOException {
        assertChanges(cmds -> cmds.get(cmd).args().put(option, ArgumentType.of(boolean.class)),
            "Option shadows positional argument [cmd=" + cmd + ", arg=" + arg + ", option=" + option + ']');
    }

    /** Change the current snapshot without modifying the baseline. */
    private static void assertChanges(Consumer<Map<String, ManagementCommandFormat>> change, String... expected) throws IOException {
        String oldJson = snapshot(new IgniteCommandRegistry());
        Map<String, ManagementCommandFormat> cmds = readSnapshot(oldJson);

        change.accept(cmds);

        assertErrors(oldJson, snapshot(cmds), expected);
    }

    /** Check that scripts using the old format remain valid. */
    private static void assertCompatible(String oldJson, String curJson) throws IOException {
        assertErrors(oldJson, curJson);
    }

    /** Check all diagnostics, including unexpected ones. */
    private static void assertErrors(String oldJson, String curJson, String... expected) throws IOException {
        assertEquals(List.of(expected), compare(oldJson, curJson, Set.of()));
    }

    /** @return A fresh command format that can be changed between snapshots. */
    private static ManagementCommandFormat command() {
        return new ManagementCommandFormat(NoArg.class, false);
    }

    /** Add the field name and its type at the same positional index. */
    private static void addPositional(ManagementCommandFormat cmd, String name, Class<?> type) {
        cmd.args().put(String.valueOf(cmd.positional().size()), ArgumentType.of(type));
        cmd.positional().add(name);
    }

    /** Freeze the test command before changing its arguments for the next version. */
    private static String commandJson(ManagementCommandFormat cmd) throws IOException {
        return snapshot(Map.of("--test", cmd));
    }

    /** A new subcommand of the no-argument test command. */
    private static class TestStateCommand extends StateCommand {
        // No-op.
    }
}
