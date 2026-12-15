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
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;
import org.apache.ignite.internal.management.api.ManagementCommandFormatTest.InitializedFlags;
import org.apache.ignite.internal.management.api.ManagementCommandFormatTest.NullableFlags;
import org.apache.ignite.internal.management.meta.MetaDetailsCommandArg;
import org.apache.ignite.internal.management.tx.TxCommandArg;
import org.apache.ignite.lang.IgniteUuid;
import org.junit.Test;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.snapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatCompatibility.compare;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Tests whether a change to the command format breaks existing CLI invocations. */
public class ManagementCommandFormatCompatibilitySelfTest {
    /** Named flags used together in required and exclusive groups. */
    private static final Set<String> FLAGS = Set.of("--clients", "--servers");

    /** The registry must be compatible with itself, including existing command and option names. */
    @Test
    public void testUnchangedRegistry() throws IOException {
        String json = snapshot(new IgniteCommandRegistry());

        assertCompatible(json, json);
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

    /** New subcommands can consume an option or the first positional value of an executable parent. */
    @Test
    public void testSubcommandShadowsArgument() throws IOException {
        ManagementCommandFormat parent = new ManagementCommandFormat(TxCommandArg.class, false);
        ManagementCommandFormat child = positional("modes", RoundingMode[].class);
        String oldJson = snapshot(Map.of("--test", parent, "--test --limit", child));

        assertErrors(commandJson(parent), oldJson, "Subcommand shadows argument [cmd=--test, arg=--limit]");

        // A non-executable intermediate registry also consumes its name.
        String curJson = snapshot(Map.of("--test", parent, "--test --limit", child, "--test --limit half_up list", command()));

        assertErrors(oldJson, curJson, "Subcommand shadows argument [cmd=--test --limit, arg=half_up]");
        assertCompatible(curJson, curJson);
        assertCompatible(oldJson, snapshot(Map.of("--test", parent, "--test --limit", child, "--test --limit list_items", command())));
    }

    /** A numeric subcommand is a real token even though positional indices are also stored as numbers. */
    @Test
    public void testNumericSubcommandShadowsPositionalValue() throws IOException {
        for (Class<?> type : List.of(String.class, int.class, long.class, float.class, double.class))
            assertSubcommandShadowsValue(type, "2");

        // The parser also resolves the unformatted numeric keys "42" and "0x10".
        assertSubcommandShadowsValue(int.class, "4_2");
        assertSubcommandShadowsValue(int.class, "0x_1_0");
        assertSubcommandShadowsValue(float.class, "nan");
        assertSubcommandShadowsValue(double.class, "infinity");

        ManagementCommandFormat cmd = positional("modes", RoundingMode[].class);

        // The first positional argument is an enum array. Its index "0" is not a valid enum value.
        assertCompatible(commandJson(cmd), snapshot(Map.of("--test", cmd, "--test 0", cmd)));

        assertFalse(ArgumentType.of(int.class).acceptsToken("2147483648"));
        assertFalse(ArgumentType.of(long.class).acceptsToken("list"));
    }

    /** Named options are recognized before positional values at any index. */
    @Test
    public void testOptionShadowsPositionalValue() throws IOException {
        ManagementCommandFormat cmd = command();

        addPositional(cmd, "id", int.class);
        addPositional(cmd, "tag", String.class);

        String oldJson = commandJson(cmd);

        addPositional(cmd, "count", int.class);

        assertCompatible(oldJson, commandJson(cmd));

        for (String option : List.of("--dry-run", "dry-run")) {
            cmd.args().put(option, ArgumentType.of(boolean.class));

            assertErrors(oldJson, commandJson(cmd), "Option shadows positional argument [cmd=--test, arg=tag, option=" + option + ']');

            cmd.args().remove(option);
        }

        assertOptionShadowsValue("modes", RoundingMode[].class, "up");

        // UUID.fromString accepts abbreviated hexadecimal groups.
        assertOptionShadowsValue("nodeId", UUID.class, "a-b-c-d-e");
        assertOptionShadowsValue("sessionId", IgniteUuid.class, "a-b-c-d-e-f");
        assertFalse(ArgumentType.of(UUID.class).acceptsToken("timeout"));
        assertFalse(ArgumentType.of(IgniteUuid.class).acceptsToken("timeout"));

        // Boolean.parseBoolean accepts even an unrecognized token as false.
        assertEquals(Boolean.FALSE, CommandUtils.parseVal("--extra", Boolean.class));
        assertOptionShadowsValue("active", Boolean.class, "--extra");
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

    /** Adding alternatives relaxes a required group. Requiring fewer alternatives or excluding combinations breaks scripts. */
    @Test
    public void testArgumentGroups() throws IOException {
        ManagementCommandFormat cmd = new ManagementCommandFormat(MetaDetailsCommandArg.class, false);
        String exclusive = commandJson(cmd);

        cmd.onlyOneOf().clear();

        String either = commandJson(cmd);

        cmd.required().set(0, Set.of("--typeid"));

        String single = commandJson(cmd);

        assertCompatible(single, either);
        assertErrors(either, single, "Mandatory argument added [cmd=--test, args=[--typeid]]");
        assertErrors(either, exclusive, "Arguments became mutually exclusive [cmd=--test, args=[--typeid, --typename]]");
        assertCompatible(exclusive, either);
    }

    /** A null default always counts, false counts a supplied flag and true counts an omitted flag. */
    @Test
    public void testGroupedFlagDefaults() throws IOException {
        ManagementCommandFormat omitted = requiredFlags();
        ManagementCommandFormat supplied = requiredFlags();
        ManagementCommandFormat always = requiredFlags();

        supplied.defaults().put("--clients", "false");
        always.defaults().put("--clients", null);
        always.required().clear();

        String changed = "Default changed in required group [cmd=--test, args=[--clients, --servers]]";
        String added = "Mandatory argument added [cmd=--test, args=[--clients, --servers]]";
        String conflict = "Argument default excludes other arguments [cmd=--test, arg=--clients]";

        assertErrors(commandJson(supplied), commandJson(omitted), changed);
        assertErrors(commandJson(omitted), commandJson(supplied), changed);
        assertErrors(commandJson(always), commandJson(supplied), added);
        assertErrors(commandJson(always), commandJson(omitted), added);
        assertCompatible(commandJson(supplied), commandJson(always));
        assertCompatible(commandJson(omitted), commandJson(always));

        for (ManagementCommandFormat cmd : List.of(omitted, supplied, always))
            cmd.onlyOneOf().add(FLAGS);

        assertErrors(commandJson(supplied), commandJson(always), conflict);
        assertErrors(commandJson(always), commandJson(supplied), added);
        assertErrors(commandJson(supplied), commandJson(omitted), changed, conflict);
    }

    /** Inverting both defaults preserves exactly one counted flag and swaps the two individual constraints. */
    @Test
    public void testInvertedFlagDefaults() throws IOException {
        ManagementCommandFormat old = requiredFlags();
        ManagementCommandFormat cur = invertedFlags();

        String required = commandJson(old);
        String exclusive = commandJson(cur);

        assertCompatible(required, exclusive);
        assertCompatible(exclusive, required);

        old.onlyOneOf().addAll(old.required());
        cur.required().addAll(cur.onlyOneOf());

        assertCompatible(commandJson(old), commandJson(cur));
    }

    /** A nullable flag or an omitted new flag can make the inverted pair conflict. */
    @Test
    public void testConflictingInvertedFlagDefaults() throws IOException {
        String oldJson = commandJson(requiredFlags());
        ManagementCommandFormat cur = invertedFlags();

        cur.defaults().put("--clients", null);

        List<String> errs = compare(oldJson, commandJson(cur), Set.of());

        assertTrue(errs.toString(), errs.contains("Argument default excludes other arguments [cmd=--test, arg=--clients]"));

        // The exclusive group forces --servers to be supplied, which satisfies the required group in reverse.
        assertCompatible(commandJson(cur), oldJson);

        cur = invertedFlags();

        cur.args().put("--extra", ArgumentType.of(boolean.class));
        cur.defaults().put("--extra", "true");
        cur.onlyOneOf().set(0, Set.of("--clients", "--servers", "--extra"));

        errs = compare(oldJson, commandJson(cur), Set.of());

        assertTrue(errs.toString(), errs.contains("Argument default excludes other arguments [cmd=--test, arg=--extra]"));
    }

    /** Old scripts omit new flags. The parser supplies false, which differs from both true and null. */
    @Test
    public void testNewFlags() throws IOException {
        String empty = commandJson(command());
        ManagementCommandFormat nullable = new ManagementCommandFormat(NullableFlags.class, false);

        assertErrors(empty, commandJson(nullable), "Conflicting flag defaults [cmd=--test, args=[--clients, --servers]]");
        assertCompatible(empty, commandJson(requiredFlags()));
    }

    /** A changed scalar default can prevent a value from satisfying a group or make it conflict with another value. */
    @Test
    public void testGroupedScalarDefault() throws IOException {
        ManagementCommandFormat cmd = new ManagementCommandFormat(MetaDetailsCommandArg.class, false);
        String oldJson = commandJson(cmd);

        cmd.defaults().put("--typeid", "1");

        String curJson = commandJson(cmd);

        cmd.defaults().remove("--typeid");

        String noDflt = commandJson(cmd);
        String required = "Default changed in required group [cmd=--test, args=[--typeid, --typename]]";
        String conflict = "Argument default excludes other arguments [cmd=--test, arg=--typeid]";

        assertErrors(noDflt, curJson, required);
        assertErrors(curJson, noDflt, conflict);
        assertErrors(oldJson, curJson, required, conflict);
    }

    /** A new default can only exclude values accepted by the old integer type. */
    @Test
    public void testWidenedIntegerDefaultInRequiredGroup() throws IOException {
        String oldJson = scalarGroup(Integer.class, null, false);
        String changed = "Default changed in required group [cmd=--test, args=[--mode, --name]]";

        for (int bound : List.of(Integer.MIN_VALUE, Integer.MAX_VALUE)) {
            long outside = (long)bound + Integer.signum(bound);

            assertCompatible(oldJson, scalarGroup(long.class, String.valueOf(outside), false));
            assertErrors(oldJson, scalarGroup(long.class, String.valueOf(bound), false), changed);
        }
    }

    /** Moving a positional field changes the meaning of an invocation even if the types match. */
    @Test
    public void testPositionalOrder() throws IOException {
        ManagementCommandFormat cmd = command();

        addPositional(cmd, "first", String.class);
        addPositional(cmd, "second", String.class);

        String oldJson = commandJson(cmd);

        Collections.swap(cmd.positional(), 0, 1);

        assertErrors(oldJson, commandJson(cmd),
            "Positional argument moved [cmd=--test, arg=first, old=0, cur=1]",
            "Positional argument moved [cmd=--test, arg=second, old=1, cur=0]");

        Collections.swap(cmd.positional(), 0, 1);
        cmd.positional().set(1, "last");

        assertCompatible(oldJson, commandJson(cmd));
    }

    /** An enum ignores "up" when the default is UP. A string counts it and can conflict with another option. */
    @Test
    public void testEnumDefaultInExclusiveGroup() throws IOException {
        assertErrors(scalarGroup(RoundingMode.class, "UP", true), scalarGroup(String.class, "UP", true),
            "Argument default excludes other arguments [cmd=--test, arg=--mode]");
    }

    /** A value rounded to the float default can count as a second argument after widening to double. */
    @Test
    public void testWidenedFloatDefaultInExclusiveGroup() throws IOException {
        String token = "1.00000001";

        assertEquals(Float.valueOf(1), CommandUtils.parseVal(token, Float.class));
        assertTrue(CommandUtils.parseVal(token, Double.class) > 1);

        assertErrors(scalarGroup(float.class, "1.0", true), scalarGroup(double.class, "1.0", true),
            "Argument default excludes other arguments [cmd=--test, arg=--mode]");
        assertCompatible(scalarGroup(float.class, "NaN", true), scalarGroup(double.class, "NaN", true));
        assertCompatible(scalarGroup(Float.class, null, true), scalarGroup(Double.class, null, true));
    }

    /** Check an executable parent with one required positional argument. */
    private static void assertSubcommandShadowsValue(Class<?> type, String child) throws IOException {
        ManagementCommandFormat cmd = positional("value", type);
        String curJson = snapshot(Map.of("--test", cmd, "--test " + child, command()));

        assertErrors(commandJson(cmd), curJson, "Subcommand shadows argument [cmd=--test, arg=" + child + ']');
    }

    /** Check a new option against a previously accepted positional token. */
    private static void assertOptionShadowsValue(String name, Class<?> type, String option) throws IOException {
        ManagementCommandFormat cmd = positional(name, type);
        String oldJson = commandJson(cmd);

        cmd.args().put(option, ArgumentType.of(boolean.class));

        assertErrors(oldJson, commandJson(cmd), "Option shadows positional argument [cmd=--test, arg=" + name + ", option=" + option + ']');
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

    /** @return A command with one required positional argument. */
    private static ManagementCommandFormat positional(String name, Class<?> type) {
        ManagementCommandFormat cmd = command();

        addPositional(cmd, name, type);
        cmd.required().add(Set.of("0"));

        return cmd;
    }

    /** Add the field name and its type at the same positional index. */
    private static void addPositional(ManagementCommandFormat cmd, String name, Class<?> type) {
        cmd.args().put(String.valueOf(cmd.positional().size()), ArgumentType.of(type));
        cmd.positional().add(name);
    }

    /** @return A pair of flags, at least one of which must count. */
    private static ManagementCommandFormat requiredFlags() {
        return new ManagementCommandFormat(InitializedFlags.class, false);
    }

    /** @return The required pair with inverted defaults and an exclusive group. */
    private static ManagementCommandFormat invertedFlags() {
        ManagementCommandFormat cmd = new ManagementCommandFormat(NullableFlags.class, false);

        cmd.defaults().put("--clients", "false");
        cmd.defaults().put("--servers", "true");

        return cmd;
    }

    /** @return Two scalar options in a required or mutually exclusive group. */
    private static String scalarGroup(Class<?> type, String dflt, boolean onlyOneOf) throws IOException {
        Map<String, ArgumentType> args = Map.of("--mode", ArgumentType.of(type), "--name", ArgumentType.of(String.class));
        List<Set<String>> grp = List.of(args.keySet());
        Map<String, String> dflts = dflt == null ? Map.of() : Map.of("--mode", dflt);

        return commandJson(new ManagementCommandFormat(args, List.of(), onlyOneOf ? List.of() : grp,
            onlyOneOf ? grp : List.of(), dflts, false));
    }

    /** Freeze the test command before changing its arguments for the next version. */
    private static String commandJson(ManagementCommandFormat cmd) throws IOException {
        return snapshot(Map.of("--test", cmd));
    }
}
