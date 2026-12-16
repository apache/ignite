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
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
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

    /** Check group combinations and names that could consume an old positional value. */
    public void collect(ManagementCommandFormat old, ManagementCommandFormat cur, Set<String> roots, Set<String> children) {
        if (!old.defaults().isEmpty() || !cur.defaults().isEmpty()) {
            inputs(old, cur, path).stream().filter(input -> error(input, Set.of()) == null)
                .forEach(old.invocations()::add);

            if (old.invocations().isEmpty())
                throw new IllegalStateException("No valid baseline invocation for " + path);
        }

        Set<String> options = cur.addedOptions(old);

        if (roots.isEmpty() && options.isEmpty() && children.isEmpty())
            return;

        List<List<String>> preceding = new ArrayList<>();

        for (int i = 0; i < old.positional().size(); i++) {
            // The CLI searches for a root command even after positional values.
            for (String root : roots) {
                List<String> input = acceptedInput(old, cur, preceding, root, true);

                if (input != null)
                    old.invocations().add(input);
            }

            Set<String> names = i == 0 ? Sets.union(options, children) : options;

            // A new option can silently take a positional value even when the new CLI still accepts the input.
            for (String name : names) {
                if (acceptedInput(old, cur, preceding, positionalToken(name), false) != null)
                    old.positionalValues().computeIfAbsent(i, k -> new LinkedHashSet<>()).add(name);
            }

            if (i + 1 < old.positional().size())
                preceding.add(positionalValues(i, old, cur));
        }
    }

    /** Earlier slots must pass their setters before the CLI can accept a later positional value. */
    private static List<String> positionalValues(int idx, ManagementCommandFormat old, ManagementCommandFormat cur) {
        String name = String.valueOf(idx);
        List<String> vals = new ArrayList<>(values(name, old, cur));

        // Some String setters parse a node ID, e.g. the first argument of cache distribution.
        if (old.args().get(name).name().equals(String.class.getName()))
            vals.add(new UUID(0, 1).toString());

        return vals;
    }

    /** Exercise spellings accepted by both the command lookup and the positional value parser. */
    private static String positionalToken(String name) {
        // A numeric subcommand key such as "42" is printed as "4_2".
        if (Character.isDigit(name.charAt(0)))
            return CommandUtils.fromFormattedCommandName(name, CommandUtils.PARAM_WORDS_DELIM);

        if ("nan".equals(name))
            return "NaN";

        return "infinity".equals(name) ? "Infinity" : name;
    }

    /** Try each prefix until the old parser accepts the entire invocation, including the argument setters. */
    @Nullable private List<String> acceptedInput(
        ManagementCommandFormat old,
        ManagementCommandFormat cur,
        List<List<String>> preceding,
        String token,
        boolean beforeCmd
    ) {
        for (List<String> prefix : Lists.cartesianProduct(preceding)) {
            List<String> start = new ArrayList<>(prefix);

            start.add(token);
            start.addAll(beforeCmd ? start.size() : 0, path);

            for (List<String> input : inputs(old, cur, start)) {
                if (error(input, Set.of()) == null)
                    return input;
            }
        }

        return null;
    }

    /** Combine required options, positional slots and members of either version's groups. */
    private List<List<String>> inputs(ManagementCommandFormat old, ManagementCommandFormat cur, List<String> start) {
        List<String> base = new ArrayList<>(start);

        if (old.experimental())
            base.add(ArgumentParser.CMD_ENABLE_EXPERIMENTAL);

        List<List<String>> inputs = List.of(base);

        for (String name : old.args().keySet()) {
            boolean positional = Character.isDigit(name.charAt(0));

            if (positional && Integer.parseInt(name) < start.size() - path.size())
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
