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
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.StateCommand;
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;
import org.apache.ignite.internal.management.meta.MetaDetailsCommandArg;
import org.apache.ignite.internal.management.tx.TxCommandArg;
import org.apache.ignite.lang.IgniteExperimental;
import org.junit.Test;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.readSnapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormat.snapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatCompatibility.compare;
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
        IgniteCommandRegistry reg = new IgniteCommandRegistry();
        String original = snapshot(reg);

        reg.register(new TestStateCommand());

        String extended = snapshot(reg);

        assertTrue(readSnapshot(extended).get("--test-state").experimental());
        assertErrors(extended, original, "Command removed [cmd=--test-state]");
    }

    /** A removal exception covers a command and its descendants without hiding similarly named siblings. */
    @Test
    public void testAllowedRemovals() throws IOException {
        ManagementCommandFormat cmd = command();
        String oldJson = snapshot(Map.of("--test list", cmd, "--test list details", cmd, "--test lists", cmd));

        assertEquals(List.of("Command removed [cmd=--test lists]"), compare(oldJson, "{}", Set.of("--test list"), Set.of()));
        assertEquals(List.of(), compare(oldJson, "{}", Set.of("--test"), Set.of()));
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

    /** Report one positional example per root, including roots that are only registries. */
    @Test
    public void testCommandShadowsPositionalValue() throws IOException {
        ManagementCommandFormat cmd = command();

        addPositional(cmd, "id", int.class);
        addPositional(cmd, "name", String.class);

        String oldJson = snapshot(Map.of("--first", cmd, "--second", cmd));
        String curJson = snapshot(Map.of("--first", cmd, "--second", cmd, "--event list", command()));
        List<String> errs = compare(oldJson, curJson, Set.of(), Set.of());

        assertEquals(1, errs.size());
        assertTrue(errs.toString(), errs.get(0).endsWith(", arg=name, command=--event]"));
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

    /** Named options take precedence over strings and enum literals at any position. */
    @Test
    public void testOptionShadowsPositionalValue() throws IOException {
        assertOptionShadowsValue("--kill scan", "cacheName", "--dry-run");
        assertOptionShadowsValue("--cache idle_verify", "caches", "--dry-run");
        assertOptionShadowsValue("--cache metrics", "operation", "enable");
        assertChanges(cmds -> cmds.get("--cache contention").args().put("--dry-run", ArgumentType.of(boolean.class)));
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

    /** Adding a required alternative is safe. Removing it or requiring one option alone breaks old invocations. */
    @Test
    public void testRequiredGroup() throws IOException {
        ManagementCommandFormat cmd = new ManagementCommandFormat(MetaDetailsCommandArg.class, false);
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

    /** A new option can join an exclusive group without affecting combinations of existing options. */
    @Test
    public void testExclusiveGroup() throws IOException {
        ManagementCommandFormat cmd = new ManagementCommandFormat(TxCommandArg.class, false);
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

    /** A value equal to a new default can stop satisfying the required group. */
    @Test
    public void testGroupDefault() throws IOException {
        assertChanges(cmds -> cmds.get("--meta details").defaults().put("--typeid", "1"),
            "Review changed group default [cmd=--meta details, arg=--typeid]");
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
        assertEquals(List.of(expected), compare(oldJson, curJson, Set.of(), Set.of()));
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

    /** A command added to the registry after the initial snapshot. */
    @IgniteExperimental
    private static class TestStateCommand extends StateCommand {
        // No-op.
    }
}
