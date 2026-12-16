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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.ignite.internal.commandline.ArgumentParser;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.SystemViewCommandArg;
import org.apache.ignite.internal.management.api.CommandFormat.ArgumentType;
import org.apache.ignite.internal.management.baseline.BaselineAutoAdjustCommandArg;
import org.apache.ignite.internal.management.meta.MetaDetailsCommandArg;
import org.apache.ignite.internal.management.meta.MetaRemoveCommandArg;
import org.apache.ignite.logger.NullLogger;
import org.junit.Test;

import static org.apache.ignite.internal.management.api.CommandFormat.readSnapshot;
import static org.apache.ignite.internal.management.api.CommandFormat.snapshot;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Tests CLI command snapshots. */
public class CommandFormatTest {
    /** Checks executable parents and inherited subcommand arguments. */
    @Test
    public void testRegistry() throws IOException {
        Map<String, CommandFormat> cmds = readSnapshot(snapshot(new IgniteCommandRegistry()));

        assertFalse(cmds.containsKey("--cache"));
        assertTrue(cmds.containsKey("--cache idle_verify"));

        CommandFormat dump = cmds.get("--cache idle_verify --dump");

        assertEquals(List.of("caches"), dump.positional());
        assertEquals(ArgumentType.of(String[].class), dump.args().get("--exclude-caches"));
        assertEquals(List.of("originNodeId", "cacheName", "queryId"), cmds.get("--kill scan").positional());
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
