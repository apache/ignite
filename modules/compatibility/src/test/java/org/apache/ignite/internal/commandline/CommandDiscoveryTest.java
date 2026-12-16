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

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.management.api.Command;
import org.apache.ignite.internal.management.api.CommandFormat;
import org.apache.ignite.internal.management.api.CommandFormat.ArgumentType;
import org.apache.ignite.internal.management.api.CommandUtils;
import org.apache.ignite.internal.management.api.CommandsRegistry;
import org.apache.ignite.internal.management.api.Positional;
import org.junit.Test;

import static org.apache.ignite.internal.management.api.CommandFormat.readSnapshot;
import static org.apache.ignite.internal.management.api.CommandFormat.snapshot;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/** Checks that the snapshot includes every executable command and argument. */
public class CommandDiscoveryTest {
    /** Checks the snapshot against CLI help paths and annotated fields. */
    @Test
    public void testAllCommandsAndArguments() throws Exception {
        IgniteCommandRegistry root = new IgniteCommandRegistry();
        Map<String, CommandFormat> formats = readSnapshot(snapshot(root));

        // Both traversals use visitCommandParams, so check the positional order independently.
        assertFalse(formats.containsKey("--cache"));
        assertTrue(formats.containsKey("--cache idle_verify"));

        CommandFormat dump = formats.get("--cache idle_verify --dump");

        assertEquals(List.of("caches"), dump.positional());
        assertEquals(ArgumentType.of(String[].class), dump.args().get("--exclude-caches"));
        assertEquals(List.of("originNodeId", "cacheName", "queryId"), formats.get("--kill scan").positional());

        checkCommands(root, root, List.of(), formats);

        assertTrue("Unexpected commands: " + formats.keySet(), formats.isEmpty());
    }

    /** Checks executable parents and their descendants. */
    private static void checkCommands(
        IgniteCommandRegistry root,
        CommandsRegistry<?, ?> reg,
        List<Command<?, ?>> parents,
        Map<String, CommandFormat> formats
    ) {
        reg.commands().forEachRemaining(entry -> {
            Command<?, ?> cmd = entry.getValue();
            List<Command<?, ?>> path = new ArrayList<>(parents);

            path.add(cmd);

            if (CommandUtils.executable(cmd)) {
                CommandHandler.CommandName printer = new CommandHandler.CommandName();

                path.forEach(printer);

                String name = printer.name.toString().trim();
                List<String> tokens = new ArrayList<>(List.of(name.split(" ")));
                ArgumentParser parser = new ArgumentParser(null, root, null);

                parser.findCommand(tokens.iterator());

                assertTrue(name, tokens.isEmpty());
                assertSame(name, cmd, parser.cmdPath.peek());

                CommandFormat fmt = formats.remove(name);

                assertNotNull(name, fmt);
                checkArguments(name, cmd.argClass(), fmt);
            }

            if (cmd instanceof CommandsRegistry<?, ?> children)
                checkCommands(root, children, path, formats);
        });
    }

    /** Checks declared and inherited arguments. */
    private static void checkArguments(String cmd, Class<? extends IgniteDataTransferObject> cls, CommandFormat fmt) {
        List<Field> fields = new ArrayList<>();

        CommandUtils.visitCommandParams(cls, fields::add, fields::add, (grp, flds) -> fields.addAll(flds));

        List<String> positional = fields.stream()
            .filter(fld -> fld.isAnnotationPresent(Positional.class))
            .map(Field::getName)
            .toList();

        assertEquals(cmd, positional, fmt.positional());

        Map<String, ArgumentType> args = new LinkedHashMap<>();
        List<Set<String>> grps = CommandUtils.argumentGroupsValues(cls);

        for (Class<?> type = cls; type != IgniteDataTransferObject.class; type = type.getSuperclass()) {
            for (Field fld : type.getDeclaredFields()) {
                Argument arg = fld.getAnnotation(Argument.class);

                if (arg == null)
                    continue;

                String name = fld.isAnnotationPresent(Positional.class)
                    ? String.valueOf(positional.indexOf(fld.getName()))
                    : CommandUtils.toFormattedFieldName(fld).toLowerCase(Locale.ROOT);

                args.put(name, ArgumentType.of(fld.getType()));

                boolean grouped = CommandUtils.argumentGroupIdx(grps, fld.getName()) >= 0;
                String msg = cmd + ' ' + fld.getName();

                assertEquals(msg, grouped, fmt.defaults().containsKey(name));

                if (!grouped)
                    assertEquals(msg, !arg.optional(), fmt.required().contains(Set.of(name)));
            }
        }

        assertEquals(cmd, args, fmt.args());
    }
}
