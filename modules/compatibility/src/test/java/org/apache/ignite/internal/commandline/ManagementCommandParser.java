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

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.api.Command;
import org.apache.ignite.internal.management.api.CommandUtils;
import org.apache.ignite.internal.management.api.ManagementCommandFormat;
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;
import org.apache.ignite.lang.IgniteUuid;
import org.apache.ignite.logger.NullLogger;
import org.jetbrains.annotations.Nullable;

/** Exercise the CLI and its argument classes in the JVM that owns the registry. Never execute a command. */
public class ManagementCommandParser {
    /** Registry of the version being tested. */
    private final IgniteCommandRegistry registry;

    /** Command path as consumed by the parser. */
    private final List<String> path;

    /** Command expected to receive the arguments. */
    private final Command<?, ?> cmd;

    /** Resolve the path independently of the values that follow it. */
    public ManagementCommandParser(IgniteCommandRegistry registry, String path) {
        this.registry = registry;
        this.path = List.of(path.split(" "));

        ArgumentParser parser = parser();
        List<String> tokens = new ArrayList<>(this.path);

        parser.findCommand(tokens.iterator());

        if (!tokens.isEmpty())
            throw new IllegalStateException("Unresolved command path: " + path);

        cmd = parser.cmdPath.peek();
    }

    /** The parser keeps the resolved command path, so each invocation needs a fresh instance. */
    private ArgumentParser parser() {
        return new ArgumentParser(new NullLogger(), registry, null);
    }

    /** Collect group combinations and positional values that may select a new command before the old one. */
    public void collect(ManagementCommandFormat old, ManagementCommandFormat cur, Set<String> added) {
        if (!old.defaults().isEmpty() || !cur.defaults().isEmpty()) {
            inputs(old, cur, List.of()).stream().filter(input -> error(input, Set.of()) == null)
                .forEach(old.invocations()::add);

            if (old.invocations().isEmpty())
                throw new IllegalStateException("No valid baseline invocation for " + path);
        }

        if (added.isEmpty())
            return;

        // findCommand leaves preceding tokens for the argument parser, including positional values.
        List<String> prefix = new ArrayList<>();

        for (int i = 0; i < old.positional().size(); i++) {
            prefix.add(values(String.valueOf(i), old, cur).iterator().next());

            for (String name : added) {
                List<String> before = new ArrayList<>(prefix);

                before.set(i, name);

                // One accepted invocation proves that the new command name was a valid positional value.
                inputs(old, cur, before).stream().filter(input -> error(input, Set.of()) == null)
                    .findFirst().ifPresent(old.invocations()::add);
            }
        }
    }

    /** Combine required options, positional slots and members of either version's groups. */
    private List<List<String>> inputs(ManagementCommandFormat old, ManagementCommandFormat cur, List<String> prefix) {
        List<String> base = new ArrayList<>(prefix);

        base.addAll(path);

        if (old.experimental())
            base.add(ArgumentParser.CMD_ENABLE_EXPERIMENTAL);

        List<List<String>> inputs = List.of(base);

        for (String name : old.args().keySet()) {
            boolean positional = Character.isDigit(name.charAt(0));

            if (positional && Integer.parseInt(name) < prefix.size())
                continue;

            boolean mandatory = old.mandatory(name);
            boolean grouped = old.defaults().containsKey(name) || cur.defaults().containsKey(name);

            // An optional positional slot may have to be filled to reach a later group member.
            if (!positional && !grouped && !mandatory)
                continue;

            List<List<String>> next = new ArrayList<>();

            if (!mandatory)
                next.addAll(inputs);

            for (String val : values(name, old, cur)) {
                for (List<String> input : inputs) {
                    List<String> args = new ArrayList<>(input);

                    if (!positional)
                        args.add(name);

                    if (!old.isFlag(name))
                        args.add(val);

                    next.add(args);
                }
            }

            inputs = next;
        }

        return inputs;
    }

    /** Exercise both initial values and a value distinct from either. The CLI decides which ones count. */
    private static Set<String> values(String name, ManagementCommandFormat old, ManagementCommandFormat cur) {
        ArgumentType type = old.args().get(name);

        if (old.isFlag(name))
            return Set.of("true");

        Set<String> vals = new LinkedHashSet<>();
        String dflt = old.defaults().get(name);

        if (dflt != null)
            vals.add(dflt);

        if (cur.defaults().get(name) != null)
            vals.add(cur.defaults().get(name));

        if (!type.values().isEmpty()) {
            vals.addAll(type.values());

            // Enum input is case insensitive, but the same default after widening to String is not.
            if (dflt != null)
                vals.add(dflt.toLowerCase(Locale.ROOT));
        }
        else if (type.name().equals("boolean"))
            vals.addAll(List.of("true", "false"));
        else {
            // A neighbouring double still rounds to the float default, except for NaN.
            if ("float".equals(type.name()) && dflt != null) {
                double val = Float.parseFloat(dflt);

                vals.add(String.valueOf(Math.nextAfter(val, val == 0 ? Math.copySign(1.0, val) : 0.0)));
            }

            int n = 1;

            while (!vals.add(sample(type, n)))
                n++;
        }

        return vals;
    }

    /** Use the same spelling as the default's toString so that a different sample also parses to a different value. */
    private static String sample(ArgumentType type, int n) {
        if (type.name().equals(UUID.class.getName()))
            return new UUID(0, n).toString();

        if (type.name().equals(IgniteUuid.class.getName()))
            return new IgniteUuid(new UUID(0, n), n).toString();

        if ("float".equals(type.name()) || "double".equals(type.name()))
            return Double.toString(n);

        return Integer.toString(n);
    }

    /** @return CLI rejection or unexpected command selection, or null on success. */
    @Nullable public String error(List<String> input, Set<String> knownCollisions) {
        ArgumentParser parser = parser();

        try {
            Command<?, ?> actual = parser.parseAndValidate(input).command();

            return actual == cmd ? null : "Selected " + actual.getClass().getSimpleName();
        }
        catch (IllegalArgumentException e) {
            // Only ignore a known non-executable root that intercepted a positional value before the command.
            if (parser.cmdPath.size() == 1 && !CommandUtils.executable(parser.cmdPath.peek())) {
                String root = CommandUtils.cmdText(parser.cmdPath.peek());
                int idx = input.indexOf(path.get(0));

                if (idx > 0 && root.equals(input.get(idx - 1)) && knownCollisions.contains(root))
                    return null;
            }

            return e.getMessage() == null ? e.toString() : e.getMessage();
        }
    }
}
