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
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.StateCommand;
import org.apache.ignite.internal.management.SystemViewCommandArg;
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;
import org.apache.ignite.lang.IgniteExperimental;
import org.junit.Test;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.compare;
import static org.apache.ignite.internal.management.api.ManagementCommandFormat.readSnapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormat.snapshot;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Regression tests for the command format comparison. */
public class ManagementCommandFormatTest {
    /** Stable command without arguments. */
    private static final String EMPTY_CMD = commandJson(Map.of(), List.of(), List.of(), List.of());

    /** Check extraction independently because both versions use the same snapshot builder. */
    @Test
    public void testRegistry() throws IOException {
        String json = registryJson(new TestLimitCommand(new TestLimitListItemsCommand()));
        Map<String, ManagementCommandFormat> cmds = readSnapshot(json);
        ManagementCommandFormat cmd = cmds.get("--test");
        Set<String> types = Set.of("--typeid", "--typename");

        assertTrue(cmds.containsKey("--test --limit"));
        assertTrue(cmds.containsKey("--test --limit list_items"));
        assertEquals(ArgumentType.of(int.class), cmd.args().get("--limit"));
        assertEquals(ArgumentType.of(int.class), cmd.args().get("--typeid"));
        assertEquals(List.of("modes"), cmd.positional());
        assertTrue(cmd.args().get("0").array());
        assertTrue(cmd.args().get("0").values().contains("UP"));
        assertEquals(List.of(Set.of("0"), Set.of("--name"), types), cmd.required());
        assertEquals(List.of(Set.of("--clients", "--servers"), types), cmd.onlyOneOf());
        assertEquals(Map.of("--typeid", "0"), cmd.valueDefaults());
        assertEquals(Set.of("--clients", "--servers"), cmd.flagDefaults().keySet());
        assertNull(cmd.flagDefaults().get("--clients"));
        assertEquals(Boolean.FALSE, cmd.flagDefaults().get("--servers"));

        assertCompatible(json, json);
    }

    /** The optional node selector includes an array and a flag with a non-null default. */
    @Test
    public void testOptionalArgumentGroup() {
        ManagementCommandFormat view = new ManagementCommandFormat(SystemViewCommandArg.class, false);

        assertEquals(List.of(Set.of("0")), view.required());
        assertEquals(List.of(Set.of("--node-ids", "--node-id", "--all-nodes")), view.onlyOneOf());
        assertEquals(ArgumentType.of(UUID[].class), view.args().get("--node-ids"));
    }

    /** An omitted positional Boolean and an initialized array leave the group required. */
    @Test
    public void testGroupedArgumentDefaults() {
        ManagementCommandFormat cmd = new ManagementCommandFormat(IntervalArgs.class, false);

        assertEquals(List.of(Set.of("0", "--intervals", "--unit")), cmd.required());
        assertTrue(cmd.flagDefaults().isEmpty());

        // ChronoUnit.SECONDS prints "Seconds", but the parser uses the constant name.
        assertEquals(Map.of("--unit", "SECONDS"), cmd.valueDefaults());
        assertTrue(cmd.args().get("--unit").values().contains("SECONDS"));
    }

    /** A custom registry must not silently overwrite an earlier command in the snapshot. */
    @Test
    public void testDuplicateCommandPath() {
        CommandsRegistry<NoArg, Void> reg = new CommandRegistryImpl<>() {
            /** {@inheritDoc} */
            @Override public Iterator<Map.Entry<String, Command<?, ?>>> commands() {
                Map.Entry<String, Command<?, ?>> entry = Map.entry("State", new StateCommand());

                return List.of(entry, entry).iterator();
            }
        };

        IllegalStateException err = assertThrows(IllegalStateException.class, () -> snapshot(reg));

        assertEquals("Duplicate command: --state", err.getMessage());
    }

    /** The parser capitalizes the first letter of each registry key. */
    @Test
    public void testUnresolvableKey() {
        IllegalStateException err = assertThrows(IllegalStateException.class, () -> registryJson(new TestingCommand()));

        assertEquals("Cannot resolve command path --test --ing to registry key ing", err.getMessage());
    }

    /** A command can be added but cannot be removed once it appears in the baseline. */
    @Test
    public void testCommandRemoval() throws IOException {
        assertCompatible("{}", EMPTY_CMD);
        assertErrors(EMPTY_CMD, "{}", "Command removed [cmd=--test]");
    }

    /** A removal exception covers a path and its descendants without hiding similarly named siblings. */
    @Test
    public void testAllowedRemoval() throws IOException {
        ManagementCommandFormat cmd = commandFormat();
        String oldJson = snapshot(Map.of("--test list", cmd, "--test list details", cmd, "--test lists", cmd));

        assertEquals(List.of("Command removed [cmd=--test lists]"), compare(oldJson, "{}", Set.of("--test list")));
        assertEquals(List.of(), compare(oldJson, "{}", Set.of("--test")));
    }

    /** Previously stable commands must remain available without enabling experimental commands. */
    @Test
    public void testExperimentalCommand() throws IOException {
        String stable = commandJson(commandFormat());
        String experimental = commandJson(new ManagementCommandFormat(new TestLimitCommand()));

        assertErrors(stable, experimental, "Command became experimental [cmd=--test]");
        assertCompatible(experimental, stable);
    }

    /** A new subcommand may consume an existing option before the parent can parse it. */
    @Test
    public void testSubcommandShadowsArgument() throws IOException {
        assertErrors(registryJson(), registryJson(new TestLimitCommand()), "Subcommand shadows argument [cmd=--test, arg=--limit]");
    }

    /** A child may consume the first positional value, even when only a descendant is executable. */
    @Test
    public void testSubcommandShadowsPositionalValue() throws IOException {
        String oldJson = registryJson(new TestLimitCommand());
        String curJson = registryJson(new TestLimitCommand(new TestLimitHalfUpCommand()));

        assertErrors(oldJson, curJson, "Subcommand shadows argument [cmd=--test --limit, arg=half_up]");
        assertCompatible(curJson, curJson);
        assertCompatible(oldJson, registryJson(new TestLimitCommand(new TestLimitListItemsCommand())));
    }

    /** Named options are recognized before positional values at any index. */
    @Test
    public void testOptionShadowsPositionalValue() throws IOException {
        Map<String, ArgumentType> args = Map.of("0", ArgumentType.of(int.class), "1", ArgumentType.of(String.class));
        String oldJson = commandJson(args, List.of("id", "tag"), List.of(), List.of());
        ManagementCommandFormat cur = readSnapshot(oldJson).get("--test");

        cur.args().put("2", ArgumentType.of(int.class));
        cur.positional().add("count");

        assertCompatible(oldJson, commandJson(cur));

        for (String option : List.of("--dry-run", "dry-run")) {
            cur.args().put(option, ArgumentType.of(boolean.class));

            assertErrors(oldJson, commandJson(cur), "Option shadows positional argument [cmd=--test, arg=tag, option=" + option + ']');

            cur.args().remove(option);
        }

        ManagementCommandFormat cmd = commandFormat();
        String oldEnumJson = commandJson(cmd);

        cmd.args().put("up", ArgumentType.of(boolean.class));

        assertErrors(oldEnumJson, commandJson(cmd), "Option shadows positional argument [cmd=--test, arg=modes, option=up]");
    }

    /** A new option can consume a token previously parsed as a positional false. */
    @Test
    public void testBooleanPositionalValue() throws IOException {
        assertEquals(Boolean.FALSE, CommandUtils.parseVal("--extra", Boolean.class));

        String oldJson = commandJson(Map.of("0", ArgumentType.of(Boolean.class)), List.of("active"), List.of(Set.of("0")), List.of());
        ManagementCommandFormat cur = readSnapshot(oldJson).get("--test");

        cur.args().put("--extra", ArgumentType.of(boolean.class));

        assertErrors(oldJson, commandJson(cur), "Option shadows positional argument [cmd=--test, arg=active, option=--extra]");
    }

    /** Optional arguments can be added but cannot be removed or made mandatory. */
    @Test
    public void testArgumentChanges() throws IOException {
        Map<String, ArgumentType> args = Map.of("--size", ArgumentType.of(int.class));
        String optional = commandJson(args, List.of(), List.of(), List.of());
        String mandatory = commandJson(args, List.of(), List.of(args.keySet()), List.of());
        String added = "Mandatory argument added [cmd=--test, args=[--size]]";

        assertCompatible(EMPTY_CMD, optional);
        assertErrors(EMPTY_CMD, mandatory, added);
        assertErrors(optional, EMPTY_CMD, "Argument removed [cmd=--test, arg=--size]");
        assertErrors(optional, mandatory, added);
        assertCompatible(mandatory, optional);
    }

    /** Check the direction of type compatibility through the JSON comparator. */
    @Test
    public void testArgumentTypeChange() throws IOException {
        ManagementCommandFormat cmd = commandFormat();
        String oldJson = commandJson(cmd);

        cmd.args().put("--limit", ArgumentType.of(long.class));

        String wide = commandJson(cmd);

        assertCompatible(oldJson, wide);
        assertErrors(wide, oldJson, "Argument type changed [cmd=--test, arg=--limit, old=" + ArgumentType.of(long.class)
            + ", cur=" + ArgumentType.of(int.class) + ']');
    }

    /** Adding alternatives relaxes a required group. Requiring fewer alternatives or excluding combinations breaks scripts. */
    @Test
    public void testArgumentGroups() throws IOException {
        ArgumentType type = ArgumentType.of(String.class);
        Map<String, ArgumentType> args = Map.of("--a", type, "--b", type);
        List<Set<String>> both = List.of(args.keySet());
        String single = commandJson(args, List.of(), List.of(Set.of("--a")), List.of());
        String either = commandJson(args, List.of(), both, List.of());
        String exclusive = commandJson(args, List.of(), both, both);

        assertCompatible(single, either);
        assertErrors(either, single, "Mandatory argument added [cmd=--test, args=[--a]]");
        assertErrors(either, exclusive, "Arguments became mutually exclusive [cmd=--test, args=[--a, --b]]");
        assertCompatible(exclusive, either);
    }

    /** An omitted nullable flag satisfies a required group and conflicts with any other member. */
    @Test
    public void testGroupedFlagDefaults() throws IOException {
        ManagementCommandFormat cmd = commandFormat();
        String nullable = commandJson(cmd);
        String conflict = "Argument default excludes other arguments [cmd=--test, arg=--clients]";

        cmd.required().add(Set.of("--clients", "--servers"));
        cmd.flagDefaults().put("--clients", false);

        String supplied = commandJson(cmd);

        assertErrors(supplied, nullable, conflict);
        assertErrors(nullable, supplied, "Mandatory argument added [cmd=--test, args=[--clients, --servers]]");

        cmd.flagDefaults().put("--clients", true);

        assertErrors(supplied, commandJson(cmd), "Default changed in required group [cmd=--test, args=[--clients, --servers]]", conflict);
    }

    /** A null default always counts, false counts a supplied flag and true counts an omitted flag. */
    @Test
    public void testRequiredFlagDefault() throws IOException {
        String supplied = requiredFlag(false);
        String omitted = requiredFlag(true);
        String always = requiredFlag(null);
        String changed = "Default changed in required group [cmd=--test, args=[--all, --name]]";

        assertErrors(supplied, omitted, changed);
        assertErrors(omitted, supplied, changed);
        assertErrors(always, supplied, changed);
        assertErrors(always, omitted, changed);
        assertCompatible(supplied, always);
        assertCompatible(omitted, always);
    }

    /** Inverting both defaults preserves exactly one counted flag and swaps the two individual constraints. */
    @Test
    public void testInvertedFlagDefaults() throws IOException {
        ManagementCommandFormat old = new ManagementCommandFormat(InitializedFlags.class, false);
        ManagementCommandFormat cur = invertedFlags();
        String required = commandJson(old);
        String exclusive = commandJson(cur);

        assertCompatible(required, exclusive);
        assertCompatible(exclusive, required);

        old.onlyOneOf().addAll(old.required());
        cur.required().addAll(cur.onlyOneOf());

        assertCompatible(commandJson(old), commandJson(cur));
    }

    /** A flag with a null default counts both when supplied and when omitted. */
    @Test
    public void testInvertedFlagDefaultsWithNull() throws IOException {
        String oldJson = commandJson(new ManagementCommandFormat(InitializedFlags.class, false));
        ManagementCommandFormat cur = invertedFlags();

        cur.flagDefaults().put("--clients", null);

        List<String> errs = compare(oldJson, commandJson(cur), Set.of());

        assertTrue(errs.toString(), errs.contains("Argument default excludes other arguments [cmd=--test, arg=--clients]"));
    }

    /** An omitted new flag can conflict with either member of the inverted pair. */
    @Test
    public void testInvertedFlagDefaultsWithNewFlag() throws IOException {
        String oldJson = commandJson(new ManagementCommandFormat(InitializedFlags.class, false));
        ManagementCommandFormat cur = invertedFlags();

        cur.args().put("--extra", ArgumentType.of(boolean.class));
        cur.flagDefaults().put("--extra", true);
        cur.onlyOneOf().set(0, Set.of("--clients", "--servers", "--extra"));

        List<String> errs = compare(oldJson, commandJson(cur), Set.of());

        assertTrue(errs.toString(), errs.contains("Argument default excludes other arguments [cmd=--test, arg=--extra]"));
    }

    /** Old scripts omit both new flags. The parser supplies false for each, which differs from both null defaults. */
    @Test
    public void testNewExclusiveFlags() throws IOException {
        IllegalArgumentException err = assertThrows(IllegalArgumentException.class,
            () -> CommandUtils.argument(NullableFlags.class, (fld, pos) -> null, fld -> false));

        assertTrue(err.getMessage(), err.getMessage().startsWith("Only one of "));

        String curJson = commandJson(new ManagementCommandFormat(NullableFlags.class, false));

        assertErrors(EMPTY_CMD, curJson, "Conflicting flag defaults [cmd=--test, args=[--clients, --servers]]");
    }

    /** An omitted new flag initialized to true satisfies the new required group. */
    @Test
    public void testNewRequiredFlags() throws IOException {
        InitializedFlags parsed = CommandUtils.argument(InitializedFlags.class, (fld, pos) -> null, fld -> false);

        assertEquals(Boolean.FALSE, parsed.clients());

        String curJson = commandJson(new ManagementCommandFormat(InitializedFlags.class, false));

        assertCompatible(EMPTY_CMD, curJson);
    }

    /** Changing the ignored value affects required and exclusive groups in opposite directions. */
    @Test
    public void testGroupedScalarDefault() throws IOException {
        ManagementCommandFormat cmd = commandFormat();
        String oldJson = commandJson(cmd);
        String required = "Default changed in required group [cmd=--test, args=[--typeid, --typename]]";
        String conflict = "Argument default excludes other arguments [cmd=--test, arg=--typeid]";

        cmd.valueDefaults().put("--typeid", "1");

        String curJson = commandJson(cmd);

        cmd.valueDefaults().remove("--typeid");

        String noDflt = commandJson(cmd);

        assertErrors(noDflt, curJson, required);
        assertErrors(curJson, noDflt, conflict);
        assertErrors(oldJson, curJson, required, conflict);
    }

    /** Moving a positional field changes the meaning of an invocation even if the types match. */
    @Test
    public void testPositionalOrder() throws IOException {
        ArgumentType type = ArgumentType.of(String.class);
        Map<String, ArgumentType> args = Map.of("0", type, "1", type);
        String oldJson = commandJson(args, List.of("first", "second"), List.of(), List.of());
        String swapped = commandJson(args, List.of("second", "first"), List.of(), List.of());
        String renamed = commandJson(args, List.of("first", "last"), List.of(), List.of());

        assertErrors(oldJson, swapped,
            "Positional argument moved [cmd=--test, arg=first, old=0, cur=1]",
            "Positional argument moved [cmd=--test, arg=second, old=1, cur=0]");
        assertCompatible(oldJson, renamed);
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

    /** Floating-point parsers reject hexadecimal integers accepted by the CLI. */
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

    /** Widening to text preserves the number of values. A character array is a single value even with commas. */
    @Test
    public void testTextWidening() {
        assertEquals("a,b", new String(CommandUtils.parseVal("a,b", char[].class)));
        assertTrue(ArgumentType.of(char[].class).acceptsToken("--dry-run"));
        assertTrue(ArgumentType.of(String.class).accepts(ArgumentType.of(char[].class)));
        assertFalse(ArgumentType.of(String[].class).accepts(ArgumentType.of(char[].class)));
        assertTrue(ArgumentType.of(String.class).accepts(ArgumentType.of(RoundingMode.class)));
        assertTrue(ArgumentType.of(String[].class).accepts(ArgumentType.of(RoundingMode[].class)));
        assertFalse(ArgumentType.of(String.class).accepts(ArgumentType.of(RoundingMode[].class)));
        assertFalse(ArgumentType.of(RoundingMode.class).accepts(ArgumentType.of(String.class)));
    }

    /** An enum ignores "up" when the default is UP. A string counts it and can conflict with another option. */
    @Test
    public void testEnumDefaultInExclusiveGroup() throws IOException {
        Map<String, ArgumentType> args = Map.of("--mode", ArgumentType.of(RoundingMode.class), "--name", ArgumentType.of(String.class));
        String oldJson = commandJson(new ManagementCommandFormat(args, List.of(), List.of(), List.of(args.keySet()),
            Map.of(), Map.of("--mode", "UP"), false));
        ManagementCommandFormat cur = readSnapshot(oldJson).get("--test");

        cur.args().put("--mode", ArgumentType.of(String.class));

        assertErrors(oldJson, commandJson(cur), "Argument default excludes other arguments [cmd=--test, arg=--mode]");
    }

    /** Removing an accepted enum constant breaks arrays as well as scalar arguments. */
    @Test
    public void testEnumValues() {
        ArgumentType old = ArgumentType.of(RoundingMode[].class);
        ArgumentType cur = new ArgumentType("enum", true, Set.of("UP"));

        assertFalse(cur.accepts(old));
        assertTrue(old.accepts(cur));
    }

    /** Check that scripts using the old format remain valid. */
    private static void assertCompatible(String oldJson, String curJson) throws IOException {
        assertErrors(oldJson, curJson);
    }

    /** Check all diagnostics, including unexpected ones. */
    private static void assertErrors(String oldJson, String curJson, String... expected) throws IOException {
        assertEquals(List.of(expected), compare(oldJson, curJson, Set.of()));
    }

    /** @return A fresh format of the test command. */
    private static ManagementCommandFormat commandFormat() {
        return new ManagementCommandFormat(new TestCommand());
    }

    /** Keep the group required for all three defaults to test comparison independently of extraction. */
    private static String requiredFlag(Boolean dflt) {
        Map<String, ArgumentType> args = Map.of("--all", ArgumentType.of(boolean.class), "--name", ArgumentType.of(String.class));

        return commandJson(new ManagementCommandFormat(args, List.of(), List.of(args.keySet()), List.of(),
            Collections.singletonMap("--all", dflt), Map.of(), false));
    }

    /** @return The two flags from {@link InitializedFlags} with inverted defaults and an exclusive group. */
    private static ManagementCommandFormat invertedFlags() {
        ManagementCommandFormat cmd = new ManagementCommandFormat(InitializedFlags.class, false);

        cmd.onlyOneOf().add(Set.of("--clients", "--servers"));
        cmd.required().clear();
        cmd.flagDefaults().put("--clients", false);
        cmd.flagDefaults().put("--servers", true);

        return cmd;
    }

    /** @return JSON for one command with the supplied argument constraints. */
    private static String commandJson(
        Map<String, ArgumentType> args,
        List<String> positional,
        List<Set<String>> required,
        List<Set<String>> onlyOneOf
    ) {
        return commandJson(new ManagementCommandFormat(args, positional, required, onlyOneOf, Map.of(), Map.of(), false));
    }

    /** Freeze the test command before changing its arguments for the next version. */
    private static String commandJson(ManagementCommandFormat cmd) {
        return snapshot(Map.of("--test", cmd));
    }

    /** Add an executable parent and its children to the real registry. */
    private static String registryJson(Command<?, ?>... children) {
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

    /** Shadows the parent's option and has an unprefixed subcommand of its own. */
    @IgniteExperimental
    private static class TestLimitCommand extends TestCommand {
        /** */
        TestLimitCommand(Command<?, ?>... children) {
            super(children);
        }
    }

    /** Multiword subcommand formatted with an underscore. */
    private static class TestLimitListItemsCommand extends StateCommand {
        // No-op.
    }

    /** Its name is also a positional rounding mode. */
    private static class TestLimitHalfUpCommand extends CommandRegistryImpl<NoArg, Void> {
        /** */
        TestLimitHalfUpCommand() {
            super(new TestLimitHalfUpListCommand());
        }
    }

    /** */
    private static class TestLimitHalfUpListCommand extends StateCommand {
        // No-op.
    }

    /** Removing the parent name "Test" leaves the unreachable subcommand key "ing". */
    private static class TestingCommand extends StateCommand {
        // No-op.
    }

    /** Required group with a positional Boolean, an initialized array and an enum default. */
    @ArgumentGroup(value = {"enabled", "intervals", "unit"}, optional = false)
    public static class IntervalArgs extends IgniteDataTransferObject {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Positional
        @Argument(optional = true)
        private Boolean enabled;

        /** */
        @Argument
        private int[] intervals = {1};

        /** */
        @Argument
        private ChronoUnit unit = ChronoUnit.SECONDS;

        /** */
        public Boolean enabled() {
            return enabled;
        }

        /** */
        public int[] intervals() {
            return intervals;
        }

        /** */
        public ChronoUnit unit() {
            return unit;
        }
    }

    /** Two optional flags that conflict even when omitted. */
    @ArgumentGroup(value = {"clients", "servers"}, optional = true, onlyOneOf = true)
    public static class NullableFlags extends IgniteDataTransferObject {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Argument
        Boolean clients;

        /** */
        @Argument
        Boolean servers;

        /** */
        public Boolean clients() {
            return clients;
        }

        /** */
        public void clients(Boolean clients) {
            this.clients = clients;
        }

        /** */
        public Boolean servers() {
            return servers;
        }

        /** */
        public void servers(Boolean servers) {
            this.servers = servers;
        }
    }

    /** */
    @ArgumentGroup(value = {"clients", "servers"}, optional = false)
    public static class InitializedFlags extends NullableFlags {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        public InitializedFlags() {
            clients = true;
            servers = false;
        }
    }

    /** Groups of flags and scalar arguments with different initial values. */
    @ArgumentGroup(value = {"clients", "servers"}, optional = false, onlyOneOf = true)
    @ArgumentGroup(value = {"typeId", "typeName"}, optional = false, onlyOneOf = true)
    public static class TestArgs extends NullableFlags {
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
        private String name;

        /** */
        @Argument(javaStyleName = true)
        private int typeId;

        /** */
        @Argument(javaStyleName = true)
        private String typeName;

        /** */
        public TestArgs() {
            servers = false;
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
