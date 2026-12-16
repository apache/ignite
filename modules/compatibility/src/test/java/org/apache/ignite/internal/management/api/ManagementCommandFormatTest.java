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
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.ignite.internal.commandline.ArgumentParser;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.StateCommand;
import org.apache.ignite.internal.management.SystemViewCommandArg;
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;
import org.apache.ignite.internal.management.meta.MetaDetailsCommandArg;
import org.apache.ignite.lang.IgniteExperimental;
import org.apache.ignite.logger.NullLogger;
import org.junit.Test;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.readSnapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormat.snapshot;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Tests how the CLI format is extracted from a command registry and its argument classes. */
public class ManagementCommandFormatTest {
    /** Check extraction independently because both versions use the same snapshot builder. */
    @Test
    public void testRegistry() throws IOException {
        String json = snapshot(registry(TestArgs.class, new TestLimitCommand()));
        Map<String, ManagementCommandFormat> cmds = readSnapshot(json);
        ManagementCommandFormat cmd = cmds.get("--test");
        Set<String> limits = Set.of("--limit", "timeout");

        assertFalse(cmd.experimental());
        assertTrue(cmds.get("--test --limit").experimental());
        assertFalse(cmds.containsKey("--test --limit half_up"));
        assertTrue(cmds.containsKey("--test --limit half_up list_items"));

        assertTrue(cmd.isFlag("--verbose"));
        assertEquals(ArgumentType.of(int.class), cmd.args().get("--limit"));
        assertEquals(ArgumentType.of(Long.class), cmd.args().get("timeout"));
        assertEquals(List.of("modes"), cmd.positional());
        assertTrue(cmd.args().get("0").array());
        assertTrue(cmd.args().get("0").values().contains("UP"));
        assertEquals(List.of(Set.of("0"), Set.of("--name"), Set.of("--clients", "--servers"), limits), cmd.required());
        assertEquals(List.of(Set.of("--clients", "--servers"), limits), cmd.onlyOneOf());
        assertEquals(Set.of("--clients", "--servers", "--limit", "timeout"), cmd.defaults().keySet());
        assertNull(cmd.defaults().get("--clients"));
        assertEquals("false", cmd.defaults().get("--servers"));
        assertEquals("0", cmd.defaults().get("--limit"));

        assertEquals(cmds, readSnapshot(snapshot(cmds)));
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
        assertFalse(cmd.isFlag("0"));

        // ChronoUnit.SECONDS prints "Seconds", but the parser uses the constant name.
        assertNull(cmd.defaults().get("0"));
        assertNull(cmd.defaults().get("--intervals"));
        assertEquals("SECONDS", cmd.defaults().get("--unit"));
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

    /** Java-style and formatted field names must remain distinct after the CLI lowercases them. */
    @Test
    public void testDuplicateArgumentName() {
        IllegalStateException err = assertThrows(IllegalStateException.class,
            () -> new ManagementCommandFormat(DuplicateArgs.class, false));

        assertEquals("Duplicate argument [class=" + DuplicateArgs.class.getName() + ", arg=--typeid]", err.getMessage());
    }

    /** The parser capitalizes the first letter of each registry key. */
    @Test
    public void testUnresolvableKey() {
        IllegalStateException err = assertThrows(IllegalStateException.class,
            () -> snapshot(registry(TestArgs.class, new TestingCommand())));

        assertEquals("Cannot resolve command path --test --ing to registry key ing", err.getMessage());
    }

    /** The parser supplies false for omitted flags, including flags whose getters initially return null. */
    @Test
    public void testOmittedFlags() {
        IllegalArgumentException err = assertThrows(IllegalArgumentException.class, () -> parse(NullableFlags.class, "--test"));

        assertTrue(err.getMessage(), err.getMessage().startsWith("Only one of "));

        ManagementCommandFormat nullable = new ManagementCommandFormat(NullableFlags.class, false);

        assertEquals(Set.of("--clients", "--servers"), nullable.defaults().keySet());
        assertNull(nullable.defaults().get("--clients"));
        assertNull(nullable.defaults().get("--servers"));
        assertEquals(List.of(Set.of("--clients", "--servers")), nullable.onlyOneOf());

        InitializedFlags parsed = parse(InitializedFlags.class, "--test");

        assertEquals(Boolean.FALSE, parsed.clients());

        ManagementCommandFormat initialized = new ManagementCommandFormat(InitializedFlags.class, false);

        assertEquals(Map.of("--clients", "true", "--servers", "false"), initialized.defaults());
        assertEquals(List.of(Set.of("--clients", "--servers")), initialized.required());
    }

    /** A zero type ID neither satisfies the required group nor conflicts with a supplied type name. */
    @Test
    public void testTypeIdDefault() {
        IllegalArgumentException err = assertThrows(IllegalArgumentException.class,
            () -> parse(MetaDetailsCommandArg.class, "--test", "--typeId", "0"));

        assertTrue(err.getMessage(), err.getMessage().startsWith("One of "));

        MetaDetailsCommandArg parsed = parse(MetaDetailsCommandArg.class, "--test", "--typeId", "0", "--typeName", "T");

        assertEquals("T", parsed.typeName());

        ManagementCommandFormat cmd = new ManagementCommandFormat(MetaDetailsCommandArg.class, false);

        assertEquals(ArgumentType.of(int.class), cmd.args().get("--typeid"));
        assertEquals("0", cmd.defaults().get("--typeid"));
        assertNull(cmd.defaults().get("--typename"));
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

    /** Removing an accepted enum constant breaks arrays as well as scalar arguments. */
    @Test
    public void testEnumValues() {
        ArgumentType old = ArgumentType.of(RoundingMode[].class);
        ArgumentType cur = new ArgumentType("enum", true, Set.of("UP"));

        assertFalse(cur.accepts(old));
        assertTrue(old.accepts(cur));
    }

    /** Parse the test command with the real CLI, including its defaults for omitted arguments. */
    private static <A extends IgniteDataTransferObject> A parse(Class<A> cls, String... args) {
        return new ArgumentParser(new NullLogger(), registry(cls), null).<A>parseAndValidate(List.of(args)).commandArg();
    }

    /** Register a test command with the given arguments and children. */
    static IgniteCommandRegistry registry(Class<? extends IgniteDataTransferObject> args, Command<?, ?>... children) {
        IgniteCommandRegistry reg = new IgniteCommandRegistry();

        reg.register(new TestCommand(args, children));

        return reg;
    }

    /** An executable registry with prefixed children. */
    @CliSubcommandsWithPrefix
    private static class TestCommand extends CommandRegistryImpl<IgniteDataTransferObject, Void>
        implements OfflineCommand<IgniteDataTransferObject, Void> {
        /** Argument declaration for the version being tested. */
        private final Class<? extends IgniteDataTransferObject> args;

        /** */
        TestCommand(Class<? extends IgniteDataTransferObject> args, Command<?, ?>... children) {
            super(children);

            this.args = args;
        }

        /** {@inheritDoc} */
        @Override public Class<? extends IgniteDataTransferObject> argClass() {
            return args;
        }

        /** {@inheritDoc} */
        @Override public Void execute(IgniteDataTransferObject arg, Consumer<String> printer) {
            throw new UnsupportedOperationException();
        }
    }

    /** Experimental child with an unprefixed subcommand of its own. */
    @IgniteExperimental
    private static class TestLimitCommand extends TestCommand {
        /** */
        TestLimitCommand() {
            super(TestArgs.class, new TestLimitHalfUpCommand());
        }
    }

    /** Non-executable registry with an unprefixed, multiword name. */
    private static class TestLimitHalfUpCommand extends CommandRegistryImpl<NoArg, Void> {
        /** */
        TestLimitHalfUpCommand() {
            super(new TestLimitHalfUpListItemsCommand());
        }
    }

    /** Executable multiword subcommand. */
    private static class TestLimitHalfUpListItemsCommand extends StateCommand {
        // No-op.
    }

    /** Removing the parent name "Test" leaves the unreachable subcommand key "ing". */
    private static class TestingCommand extends StateCommand {
        // No-op.
    }

    /** The inherited Java-style typeId and the new typeid have the same case-insensitive CLI name. */
    public static class DuplicateArgs extends MetaDetailsCommandArg {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Argument
        private String typeid;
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
    @ArgumentGroup(value = {"limit", "timeout"}, optional = false, onlyOneOf = true)
    public static class TestArgs extends NullableFlags {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @Positional
        @Argument
        private RoundingMode[] modes;

        /** */
        @Argument(optional = true)
        private boolean verbose;

        /** */
        @Argument(optional = true)
        private int limit;

        /** */
        @Argument(optional = true, withoutPrefix = true)
        private Long timeout;

        /** */
        @Argument
        private String name;

        /** */
        public TestArgs() {
            servers = false;
        }

        /** */
        public int limit() {
            return limit;
        }

        /** */
        public Long timeout() {
            return timeout;
        }
    }
}
