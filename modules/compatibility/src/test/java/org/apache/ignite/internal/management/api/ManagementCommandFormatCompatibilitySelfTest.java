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
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;
import org.apache.ignite.internal.management.tx.TxCommandArg;
import org.junit.Test;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.commands;
import static org.apache.ignite.internal.management.api.ManagementCommandFormat.readSnapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormat.snapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatCompatibility.baseline;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Tests whether a change to the command format breaks existing CLI invocations. */
public class ManagementCommandFormatCompatibilitySelfTest {
    /** The registry must be compatible with itself, including existing command and option names. */
    @Test
    public void testUnchangedRegistry() throws IOException {
        IgniteCommandRegistry registry = new IgniteCommandRegistry();
        String json = snapshot(registry);

        assertCompatible(baseline(registry, json), json);
    }

    /** A removal exception covers a command and its descendants without hiding similarly named siblings. */
    @Test
    public void testCommandRemoval() throws IOException {
        ManagementCommandFormat cmd = command();
        String json = commandJson(cmd);

        assertCompatible("{}", json);
        assertErrors(json, "{}", "Command removed [cmd=--test]");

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
            assertCompatible(curJson, curJson);
        }

        assertCompatible(oldJson, snapshot(Map.of("--test", cmd, "--limits", cmd)));
    }

    /** A positional value preceding the command can select a newly introduced root, including a non-executable one. */
    @Test
    public void testCommandShadowsPositionalValue() throws IOException {
        IgniteCommandRegistry old = new IgniteCommandRegistry();
        IgniteCommandRegistry cur = new IgniteCommandRegistry();

        assertTrue(Iterators.removeIf(old.commands(), e -> e.getKey().equals("Event")));

        String curJson = snapshot(cur);
        String oldJson = baseline(old, curJson);

        assertTrue(readSnapshot(oldJson).get("--change-tag").invocations().contains(List.of("--event", "--change-tag")));

        List<String> errs = ManagementCommandFormatCompatibility.compare(oldJson, curJson, Set.of(), cur, Set.of("--ssl"));

        assertTrue(errs.toString(), errs.stream().anyMatch(err -> err.contains("cmd=--change-tag,")));

        // The second position can hold --event only after a valid node ID or the literal null.
        assertTrue(errs.toString(), errs.stream().anyMatch(err -> err.contains("cmd=--cache distribution,")));
        assertEquals(List.of(), ManagementCommandFormatCompatibility.compare(oldJson, curJson, Set.of(), cur, Set.of("--event")));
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

    /** The CLI also accepts the unformatted numeric keys "42" and "0x10" and the case-sensitive floating-point literals. */
    @Test
    public void testNumericSubcommandShadowsPositionalValue() throws IOException {
        assertSubcommandShadowsValue("--cache contention", "4_2");
        assertSubcommandShadowsValue("--cache contention", "0x_1_0");
        assertSubcommandShadowsValue("--encryption reencryption_rate_limit", "nan");
        assertSubcommandShadowsValue("--encryption reencryption_rate_limit", "infinity");

        // The positional index "0" is not a valid enum value.
        assertChanges(cmds -> cmds.put("--cache metrics 0", command()));
    }

    /** A String argument can have stricter validation than its declared type. */
    @Test
    public void testOptionShadowsValidatedString() throws IOException {
        assertChanges(cmds -> cmds.get("--kill sql").args().put("--dry-run", ArgumentType.of(boolean.class)));
        assertOptionShadowsValue("--cache list", "regex", "--dry-run");
        assertOptionShadowsValue("--cache distribution", "caches", "--dry-run");
    }

    /** Named options are recognized before positional values at any index. */
    @Test
    public void testOptionShadowsPositionalValue() throws IOException {
        for (String option : List.of("--dry-run", "dry-run"))
            assertOptionShadowsValue("--kill scan", "cacheName", option);

        assertOptionShadowsValue("--cache metrics", "operation", "enable");

        // UUID.fromString accepts abbreviated hexadecimal groups.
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

        Collections.swap(cmd.positional(), 0, 1);

        assertErrors(oldJson, commandJson(cmd),
            "Positional argument moved [cmd=--test, arg=first, old=0, cur=1]",
            "Positional argument moved [cmd=--test, arg=second, old=1, cur=0]");

        Collections.swap(cmd.positional(), 0, 1);
        cmd.positional().set(1, "last");

        assertCompatible(oldJson, commandJson(cmd));
    }

    /** Check a new child against the first positional value accepted by the old CLI. */
    private static void assertSubcommandShadowsValue(String cmd, String child) throws IOException {
        assertChanges(cmds -> cmds.put(cmd + " " + child, command()),
            "Subcommand shadows argument [cmd=" + cmd + ", arg=" + child + ']');
    }

    /** Check a new option against a previously accepted positional token. */
    private static void assertOptionShadowsValue(String cmd, String arg, String option) throws IOException {
        assertChanges(cmds -> cmds.get(cmd).args().put(option, ArgumentType.of(boolean.class)),
            "Option shadows positional argument [cmd=" + cmd + ", arg=" + arg + ", option=" + option + ']');
    }

    /** Apply a format change and probe the original registry for accepted inputs. */
    private static void assertChanges(Consumer<Map<String, ManagementCommandFormat>> change, String... expected) throws IOException {
        IgniteCommandRegistry registry = new IgniteCommandRegistry();
        Map<String, ManagementCommandFormat> cmds = commands(registry);

        change.accept(cmds);

        String curJson = snapshot(cmds);

        assertErrors(baseline(registry, curJson), curJson, expected);
    }

    /** Compare synthetic structural snapshots without invoking any commands. */
    private static List<String> compare(String oldJson, String curJson, Set<String> allowedRemovals) throws IOException {
        return ManagementCommandFormatCompatibility.compare(oldJson, curJson, allowedRemovals, new IgniteCommandRegistry(), Set.of());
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
}
