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
import java.util.ArrayList;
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
        Set<String> types = Set.of("--typeid", "--typename");

        assertTrue(cmds.containsKey("--test --limit"));
        assertTrue(cmds.containsKey("--plain list_items"));
        assertEquals(ArgumentType.of(int.class), cmd.args().get("--limit"));
        assertEquals(ArgumentType.of(int.class), cmd.args().get("--typeid"));
        assertEquals(List.of("modes"), cmd.positional());
        assertTrue(cmd.args().get("0").array());
        assertTrue(cmd.args().get("0").values().contains("UP"));
        assertEquals(List.of(Set.of("0"), types), cmd.required());
        assertEquals(List.of(Set.of("--clients", "--servers"), types), cmd.onlyOneOf());
        assertEquals(Map.of("--typeid", "0"), cmd.valueDefaults());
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

    /** A removal exception covers a path and its descendants without hiding similarly named siblings. */
    @Test
    public void testAllowedRemoval() throws IOException {
        ManagementCommandFormat cmd = read(registry()).get("--test");
        String old = new ObjectMapper().writeValueAsString(Map.of(
            "--test list", cmd, "--test list details", cmd, "--test lists", cmd));

        assertEquals(List.of("Command removed [cmd=--test lists]"), compare(old, "{}", Set.of("--test list")));
        assertEquals(List.of(), compare(old, "{}", Set.of("--test")));
    }

    /** Previously stable commands must remain available without enabling experimental commands. */
    @Test
    public void testExperimentalCommand() throws IOException {
        String stable = command(Map.of(), List.of(), List.of(), List.of());
        String experimental = command(new ManagementCommandFormat(Map.of(), List.of(), List.of(), List.of(), Map.of(), Map.of(), true));

        assertEquals(List.of("Command became experimental [cmd=--test]"), compare(stable, experimental, Set.of()));
        assertEquals(List.of(), compare(experimental, stable, Set.of()));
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

    /** Check the direction of type compatibility through the JSON comparator. */
    @Test
    public void testArgumentTypeChange() throws IOException {
        ArgumentType intType = ArgumentType.of(int.class);
        ArgumentType longType = ArgumentType.of(long.class);
        String narrow = command(Map.of("--size", intType), List.of(), List.of(), List.of());
        String wide = command(Map.of("--size", longType), List.of(), List.of(), List.of());

        assertEquals(List.of(), compare(narrow, wide, Set.of()));
        assertEquals(List.of("Argument type changed [cmd=--test, arg=--size, old=" + longType + ", cur=" + intType + ']'),
            compare(wide, narrow, Set.of()));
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
        assertEquals(List.of("Mandatory argument added [cmd=--test, args=[--a]]"), compare(either, single, Set.of()));
        assertEquals(List.of("Arguments became mutually exclusive [cmd=--test, args=[--a, --b]]"), compare(either, exclusive, Set.of()));
        assertTrue(compare(exclusive, either, Set.of()).isEmpty());
    }

    /** An omitted nullable flag satisfies a required group and conflicts with any other member. */
    @Test
    public void testGroupedFlagDefaults() throws IOException {
        ManagementCommandFormat cmd = read(registry()).get("--test");
        List<Set<String>> required = new ArrayList<>(cmd.required());

        required.add(Set.of("--clients", "--servers"));

        String old = command(new ManagementCommandFormat(cmd.args(), cmd.positional(), required, cmd.onlyOneOf(),
            Map.of("--clients", false, "--servers", false), cmd.valueDefaults(), false));
        String cur = command(cmd);
        String inverted = command(new ManagementCommandFormat(cmd.args(), cmd.positional(), required, cmd.onlyOneOf(),
            Map.of("--clients", true, "--servers", false), cmd.valueDefaults(), false));
        String conflict = "Argument default excludes other arguments [cmd=--test, arg=--clients]";

        assertEquals(List.of(conflict), compare(old, cur, Set.of()));
        assertEquals(List.of("Mandatory argument added [cmd=--test, args=[--clients, --servers]]"), compare(cur, old, Set.of()));
        assertEquals(List.of("Default changed in required group [cmd=--test, args=[--clients, --servers]]", conflict),
            compare(old, inverted, Set.of()));
    }

    /** A flag initialized to true no longer satisfies a required group when supplied on its own. */
    @Test
    public void testRequiredFlagDefault() throws IOException {
        Map<String, ArgumentType> args = Map.of("--all", ArgumentType.of(boolean.class), "--name", ArgumentType.of(String.class));
        List<Set<String>> required = List.of(args.keySet());
        String old = command(new ManagementCommandFormat(args, List.of(), required, List.of(), Map.of("--all", false), Map.of(), false));
        String cur = command(new ManagementCommandFormat(args, List.of(), required, List.of(), Map.of("--all", true), Map.of(), false));

        assertEquals(List.of("Default changed in required group [cmd=--test, args=[--all, --name]]"), compare(old, cur, Set.of()));
    }

    /** The new default no longer satisfies the group, and the old default can now conflict with another member. */
    @Test
    public void testGroupedScalarDefault() throws IOException {
        ManagementCommandFormat cmd = read(registry()).get("--test");
        String noDefault = command(new ManagementCommandFormat(cmd.args(), cmd.positional(), cmd.required(), cmd.onlyOneOf(),
            cmd.flagDefaults(), Map.of(), false));
        String old = command(cmd);
        String cur = command(new ManagementCommandFormat(cmd.args(), cmd.positional(), cmd.required(), cmd.onlyOneOf(),
            cmd.flagDefaults(), Map.of("--typeid", "1"), false));
        String required = "Default changed in required group [cmd=--test, args=[--typeid, --typename]]";
        String conflict = "Argument default excludes other arguments [cmd=--test, arg=--typeid]";

        assertEquals(List.of(required), compare(noDefault, cur, Set.of()));
        assertEquals(List.of(conflict), compare(cur, noDefault, Set.of()));
        assertEquals(List.of(required, conflict), compare(old, cur, Set.of()));
    }

    /** Moving a positional field changes the meaning of an invocation even if the types match. */
    @Test
    public void testPositionalOrder() throws IOException {
        ArgumentType type = ArgumentType.of(String.class);
        Map<String, ArgumentType> args = Map.of("0", type, "1", type);
        String old = command(args, List.of("first", "second"), List.of(), List.of());
        String swapped = command(args, List.of("second", "first"), List.of(), List.of());
        String renamed = command(args, List.of("first", "last"), List.of(), List.of());

        assertEquals(List.of(
            "Positional argument moved [cmd=--test, arg=first, old=0, cur=1]",
            "Positional argument moved [cmd=--test, arg=second, old=1, cur=0]"
        ), compare(old, swapped, Set.of()));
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
        return command(new ManagementCommandFormat(args, positional, required, onlyOneOf, Map.of(), Map.of(), false));
    }

    /** @return A snapshot containing just the test command. */
    private static String command(ManagementCommandFormat cmd) {
        return new ObjectMapper().valueToTree(Map.of("--test", cmd)).toString();
    }

    /** Add an executable parent and its children to the real registry. */
    private static String registry(Command<?, ?>... children) {
        IgniteCommandRegistry reg = new IgniteCommandRegistry();

        reg.register(new TestCommand(children));
        reg.register(new PlainCommand());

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

    /** Registry using the default unprefixed subcommand syntax. */
    private static class PlainCommand extends TestCommand {
        /** */
        PlainCommand() {
            super(new PlainListItemsCommand());
        }
    }

    /** Multiword subcommand formatted with an underscore. */
    private static class PlainListItemsCommand extends StateCommand {
        // No-op.
    }

    /** Groups of flags and scalar arguments with different initial values. */
    @ArgumentGroup(value = {"clients", "servers"}, optional = false, onlyOneOf = true)
    @ArgumentGroup(value = {"typeId", "typeName"}, optional = false, onlyOneOf = true)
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
        @Argument(javaStyleName = true)
        private int typeId;

        /** */
        @Argument(javaStyleName = true)
        private String typeName;

        /** */
        public Boolean clients() {
            return clients;
        }

        /** */
        public Boolean servers() {
            return servers;
        }

        /** */
        public int typeId() {
            return typeId;
        }

        /** */
        public String typeName() {
            return typeName;
        }
    }
}
