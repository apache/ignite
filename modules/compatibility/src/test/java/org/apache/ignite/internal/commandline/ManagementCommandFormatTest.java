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

package org.apache.ignite.internal.commandline;

import java.io.IOException;
import java.math.RoundingMode;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.ignite.internal.commandline.ManagementCommandFormat.ArgumentType;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.StateCommand;
import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.management.api.ArgumentGroup;
import org.apache.ignite.internal.management.api.CliSubcommandsWithPrefix;
import org.apache.ignite.internal.management.api.Command;
import org.apache.ignite.internal.management.api.CommandRegistryImpl;
import org.apache.ignite.internal.management.api.OfflineCommand;
import org.apache.ignite.internal.management.api.Positional;
import org.junit.Test;

import static org.apache.ignite.internal.commandline.ManagementCommandFormat.compare;
import static org.apache.ignite.internal.commandline.ManagementCommandFormat.read;
import static org.apache.ignite.internal.commandline.ManagementCommandFormat.snapshot;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** Regression tests for the command format comparison. */
public class ManagementCommandFormatTest {
    /** Check extraction independently because both versions use the same snapshot builder. */
    @Test
    public void testRegistry() throws IOException {
        String json = registry(new TestLimitCommand());
        Map<String, ManagementCommandFormat> cmds = read(json);
        ManagementCommandFormat cmd = cmds.get("--test");

        assertTrue(cmds.containsKey("--test --limit"));
        assertEquals(ArgumentType.of(int.class), cmd.args().get("--limit"));
        assertEquals(List.of("modes"), cmd.positional());
        assertTrue(cmd.args().get("0").array());
        assertTrue(cmd.args().get("0").values().contains("UP"));
        assertEquals(List.of(Set.of("0")), cmd.required());
        assertEquals(List.of(Set.of("--clients", "--servers")), cmd.onlyOneOf());
        assertEquals(Set.of("--clients", "--servers"), cmd.flagDefaults().keySet());
        assertNull(cmd.flagDefaults().get("--clients"));
        assertEquals(Boolean.FALSE, cmd.flagDefaults().get("--servers"));

        List<String> errs = compare(json, json, Set.of());

        assertTrue(String.join("\n", errs), errs.isEmpty());
    }

    /** A command can be added but cannot be removed once it appears in the baseline. */
    @Test
    public void testCommandRemoval() throws IOException {
        String json = command(Map.of(), List.of(), List.of(), List.of());

        assertTrue(compare("{}", json, Set.of()).isEmpty());
        assertEquals(List.of("Command removed [cmd=--test]"), compare(json, "{}", Set.of()));
    }

    /** A new subcommand may consume an existing option before the parent can parse it. */
    @Test
    public void testSubcommandShadowsArgument() throws IOException {
        String old = registry();
        String cur = registry(new TestLimitCommand());

        assertEquals(List.of("Subcommand shadows argument [cmd=--test, arg=--limit]"), compare(old, cur, Set.of()));
    }

    /** Optional arguments can be added but cannot be removed or made mandatory. */
    @Test
    public void testArgumentChanges() throws IOException {
        Map<String, ArgumentType> args = Map.of("--size", ArgumentType.of(int.class));
        String empty = command(Map.of(), List.of(), List.of(), List.of());
        String optional = command(args, List.of(), List.of(), List.of());
        String mandatory = command(args, List.of(), List.of(Set.of("--size")), List.of());

        assertTrue(compare(empty, optional, Set.of()).isEmpty());
        assertEquals(List.of("Argument removed [cmd=--test, arg=--size]"), compare(optional, empty, Set.of()));
        assertEquals(List.of("Mandatory argument added [cmd=--test, args=[--size]]"), compare(optional, mandatory, Set.of()));
        assertTrue(compare(mandatory, optional, Set.of()).isEmpty());
    }

    /** Adding alternatives relaxes a required group. Requiring fewer alternatives or excluding combinations breaks scripts. */
    @Test
    public void testArgumentGroups() throws IOException {
        ArgumentType type = ArgumentType.of(String.class);
        Map<String, ArgumentType> args = Map.of("--a", type, "--b", type);
        List<Set<String>> both = List.of(args.keySet());
        String single = command(args, List.of(), List.of(Set.of("--a")), List.of());
        String either = command(args, List.of(), both, List.of());
        String exclusive = command(args, List.of(), both, both);

        assertTrue(compare(single, either, Set.of()).isEmpty());
        assertTrue(compare(either, single, Set.of()).get(0).startsWith("Mandatory argument added"));
        assertTrue(compare(either, exclusive, Set.of()).get(0).startsWith("Arguments became mutually exclusive"));
        assertTrue(compare(exclusive, either, Set.of()).isEmpty());
    }

    /** An omitted nullable flag satisfies a required group and conflicts with any other member. */
    @Test
    public void testGroupedFlagDefaults() throws IOException {
        ManagementCommandFormat cmd = read(registry()).get("--test");
        Set<String> group = Set.of("--clients", "--servers");
        List<Set<String>> required = List.of(Set.of("0"), group);
        String old = command(cmd.args(), cmd.positional(), required, List.of(group));
        String cur = command(cmd);
        String inverted = command(new ManagementCommandFormat(cmd.args(), cmd.positional(), required, List.of(group),
            Map.of("--clients", true), false));

        String err = "Flag default excludes other arguments [cmd=--test, arg=--clients]";

        assertEquals(List.of(err), compare(old, cur, Set.of()));
        assertTrue(compare(cur, old, Set.of()).get(0).startsWith("Mandatory argument added"));
        assertTrue(compare(old, inverted, Set.of()).contains(err));
    }

    /** Moving a positional field changes the meaning of an invocation even if the types match. */
    @Test
    public void testPositionalOrder() throws IOException {
        ArgumentType type = ArgumentType.of(String.class);
        Map<String, ArgumentType> args = Map.of("0", type, "1", type);
        String old = command(args, List.of("first", "second"), List.of(), List.of());
        String swapped = command(args, List.of("second", "first"), List.of(), List.of());
        String renamed = command(args, List.of("first", "last"), List.of(), List.of());

        assertTrue(compare(old, swapped, Set.of()).contains("Positional argument moved [cmd=--test, arg=first, old=0, cur=1]"));
        assertTrue(compare(old, renamed, Set.of()).isEmpty());
    }

    /** Scalar and array arguments follow the same widening rules. */
    @Test
    public void testWidening() {
        assertTrue(ArgumentType.of(Long.class).accepts(ArgumentType.of(int.class)));
        assertTrue(ArgumentType.of(long[].class).accepts(ArgumentType.of(Integer[].class)));
        assertTrue(ArgumentType.of(double.class).accepts(ArgumentType.of(float.class)));
        assertFalse(ArgumentType.of(int.class).accepts(ArgumentType.of(long.class)));
        assertFalse(ArgumentType.of(int[].class).accepts(ArgumentType.of(long[].class)));
        assertFalse(ArgumentType.of(long[].class).accepts(ArgumentType.of(int.class)));
    }

    /** Removing an accepted enum constant breaks arrays as well as scalar arguments. */
    @Test
    public void testEnumValues() {
        ArgumentType old = ArgumentType.of(RoundingMode[].class);
        ArgumentType cur = new ArgumentType("enum", true, Set.of("UP"));

        assertFalse(cur.accepts(old));
        assertTrue(old.accepts(cur));
    }

    /** @return A registry containing one command with the supplied argument constraints. */
    private static String command(
        Map<String, ArgumentType> args,
        List<String> positional,
        List<Set<String>> required,
        List<Set<String>> onlyOneOf
    ) {
        return command(new ManagementCommandFormat(args, positional, required, onlyOneOf, Map.of(), false));
    }

    /** @return A snapshot containing just the test command. */
    private static String command(ManagementCommandFormat cmd) {
        return new ObjectMapper().valueToTree(Map.of("--test", cmd)).toString();
    }

    /** Add an executable parent and its children to the real registry. */
    private static String registry(Command<?, ?>... children) {
        IgniteCommandRegistry reg = new IgniteCommandRegistry();

        reg.register(new TestCommand(children));

        return snapshot(reg);
    }

    /** Test command whose options can also be subcommand names. */
    @CliSubcommandsWithPrefix
    private static class TestCommand extends CommandRegistryImpl<TestArgs, Void> implements OfflineCommand<TestArgs, Void> {
        /** */
        TestCommand(Command<?, ?>... children) {
            super(children);
        }

        /** {@inheritDoc} */
        @Override public Class<TestArgs> argClass() {
            return TestArgs.class;
        }

        /** {@inheritDoc} */
        @Override public Void execute(TestArgs arg, Consumer<String> printer) {
            throw new UnsupportedOperationException();
        }
    }

    /** Subcommand with the same name as a parent option. */
    private static class TestLimitCommand extends StateCommand {
        // No-op.
    }

    /** Boxed flags with different initial values. */
    @ArgumentGroup(value = {"clients", "servers"}, optional = false, onlyOneOf = true)
    public static class TestArgs extends IgniteDataTransferObject {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Positional
        @Argument
        private RoundingMode[] modes;

        /** */
        @Argument(optional = true)
        private int limit;

        /** */
        @Argument
        private Boolean clients;

        /** */
        @Argument
        private Boolean servers = false;

        /** */
        public Boolean clients() {
            return clients;
        }

        /** */
        public Boolean servers() {
            return servers;
        }
    }
}
