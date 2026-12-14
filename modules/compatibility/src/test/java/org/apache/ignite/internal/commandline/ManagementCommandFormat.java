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
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.primitives.Primitives;
import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.management.api.Command;
import org.apache.ignite.internal.management.api.CommandUtils;
import org.apache.ignite.internal.management.api.CommandsRegistry;
import org.apache.ignite.internal.management.api.Positional;

/**
 * CLI format of one executable command.
 *
 * @param args Types by option name or positional index.
 * @param positional Field names in the order the parser consumes positional arguments.
 * @param required At least one member of each group must be supplied.
 * @param onlyOneOf At most one member of each group may be supplied.
 * @param flagDefaults Initial getter values for named flags in argument groups.
 * @param valueDefaults Scalar values ignored by the parser when checking argument groups.
 * @param experimental Whether the invocation requires experimental commands to be enabled.
 */
public record ManagementCommandFormat(
    Map<String, ArgumentType> args,
    List<String> positional,
    List<Set<String>> required,
    List<Set<String>> onlyOneOf,
    Map<String, Boolean> flagDefaults,
    Map<String, String> valueDefaults,
    boolean experimental
) {
    /** Argument types supported by the CLI parser that can be widened. */
    private static final Map<String, String> WIDER_TYPES = Map.of("int", "long", "float", "double");

    /**
     * @param reg Node's command registry.
     * @return JSON describing all executable commands, including executable parents.
     */
    public static String snapshot(CommandsRegistry<?, ?> reg) {
        Map<String, ManagementCommandFormat> cmds = new LinkedHashMap<>();

        describe(reg, new ArrayList<>(), cmds);

        return new ObjectMapper().valueToTree(cmds).toString();
    }

    /** Format each path exactly as the control utility does when printing usage. */
    private static void describe(
        CommandsRegistry<?, ?> reg,
        List<Command<?, ?>> path,
        Map<String, ManagementCommandFormat> cmds
    ) {
        reg.commands().forEachRemaining(e -> {
            Command<?, ?> cmd = e.getValue();

            path.add(cmd);

            if (CommandUtils.executable(cmd)) {
                CommandHandler.CommandName printer = new CommandHandler.CommandName();

                path.forEach(printer);

                String key = printer.name.toString().trim();

                if (cmds.put(key, describeCommand(cmd)) != null)
                    throw new IllegalStateException("Duplicate command: " + key);
            }

            if (cmd instanceof CommandsRegistry<?, ?> children)
                describe(children, path, cmds);

            path.remove(path.size() - 1);
        });
    }

    /** Positional arguments are addressed by index. Keep their field names to detect changes in order. */
    private static ManagementCommandFormat describeCommand(Command<?, ?> cmd) {
        Map<String, ArgumentType> args = new LinkedHashMap<>();
        List<String> positional = new ArrayList<>();
        List<Set<String>> required = new ArrayList<>();
        List<Set<String>> onlyOneOf = new ArrayList<>();
        Map<String, Boolean> flagDefaults = new LinkedHashMap<>();
        Map<String, String> valueDefaults = new LinkedHashMap<>();

        Function<Field, String> addArg = fld -> {
            String name;

            if (fld.isAnnotationPresent(Positional.class)) {
                name = String.valueOf(positional.size());

                positional.add(fld.getName());
            }
            else
                name = CommandUtils.toFormattedFieldName(fld).toLowerCase(Locale.ROOT);

            args.put(name, ArgumentType.of(fld.getType()));

            return name;
        };

        Consumer<Field> single = fld -> {
            String name = addArg.apply(fld);

            // The parser rejects a missing mandatory argument even when its Java field has an initializer.
            if (!fld.getAnnotation(Argument.class).optional())
                required.add(Set.of(name));
        };

        CommandUtils.visitCommandParams(cmd.argClass(), single, single, (grp, flds) -> {
            Set<String> names = new HashSet<>();

            for (Field fld : flds) {
                String name = addArg.apply(fld);

                names.add(name);

                // Parsed arrays are new instances and never equal the initial array in CommandUtils.argument.
                if (fld.getType().isArray())
                    continue;

                Object dflt = groupDefault(cmd.argClass(), fld);

                if (CommandUtils.isBoolean(fld.getType()) && !fld.isAnnotationPresent(Positional.class))
                    flagDefaults.put(name, (Boolean)dflt);
                else if (dflt != null)
                    valueDefaults.put(name, dflt instanceof Enum<?> val ? val.name() : dflt.toString());
            }

            // A null default differs from both true and false, so this group is always satisfied.
            if (!grp.optional() && names.stream().noneMatch(name -> flagDefaults.getOrDefault(name, false) == null))
                required.add(names);

            if (grp.onlyOneOf())
                onlyOneOf.add(names);
        });

        return new ManagementCommandFormat(args, positional, required, onlyOneOf, flagDefaults, valueDefaults,
            CommandUtils.experimental(cmd));
    }

    /** Read the same initial value as CommandUtils.argument when deciding whether a group member counts. */
    private static Object groupDefault(Class<?> argCls, Field fld) {
        try {
            return argCls.getMethod(fld.getName()).invoke(argCls.getDeclaredConstructor().newInstance());
        }
        catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot read default for " + fld, e);
        }
    }

    /** @return Commands indexed by their CLI invocation. */
    static Map<String, ManagementCommandFormat> read(String json) throws IOException {
        return new ObjectMapper().readValue(json, new TypeReference<>() {});
    }

    /**
     * @param oldJson Baseline registry snapshot.
     * @param curJson Snapshot to check.
     * @param removed Command paths deliberately removed with their descendants since this baseline.
     * @return Incompatible changes for scripts using the old registry.
     */
    public static List<String> compare(String oldJson, String curJson, Set<String> removed) throws IOException {
        Map<String, ManagementCommandFormat> oldCmds = read(oldJson);
        Map<String, ManagementCommandFormat> curCmds = read(curJson);
        List<String> errs = new ArrayList<>();

        oldCmds.forEach((name, oldCmd) -> {
            ManagementCommandFormat curCmd = curCmds.get(name);

            if (curCmd != null) {
                oldCmd.compareCommand(name, curCmd, errs);

                // The parser resolves subcommands before reading the executable parent's options.
                for (String arg : oldCmd.args.keySet()) {
                    String path = name + ' ' + arg;

                    if (hasCommand(curCmds.keySet(), path) && !hasCommand(oldCmds.keySet(), path))
                        errs.add("Subcommand shadows argument [cmd=" + name + ", arg=" + arg + ']');
                }
            }
            else if (removed.stream().noneMatch(path -> name.equals(path) || name.startsWith(path + ' ')))
                errs.add("Command removed [cmd=" + name + ']');
        });

        return errs;
    }

    /** Intermediate registries need not be executable and may appear only as prefixes. */
    private static boolean hasCommand(Set<String> cmds, String path) {
        return cmds.contains(path) || cmds.stream().anyMatch(cmd -> cmd.startsWith(path + ' '));
    }

    /** Check whether the current command still accepts the old arguments and their combinations. */
    private void compareCommand(String cmd, ManagementCommandFormat cur, List<String> errs) {
        if (!experimental && cur.experimental)
            errs.add("Command became experimental [cmd=" + cmd + ']');

        args.forEach((name, type) -> {
            ArgumentType curType = cur.args.get(name);

            if (curType == null)
                errs.add("Argument removed [cmd=" + cmd + ", arg=" + name + ']');
            else if (!curType.accepts(type))
                errs.add("Argument type changed [cmd=" + cmd + ", arg=" + name + ", old=" + type + ", cur=" + curType + ']');
        });

        for (int i = 0; i < positional.size(); i++) {
            String name = positional.get(i);
            int idx = cur.positional.indexOf(name);

            if (idx >= 0 && idx != i)
                errs.add("Positional argument moved [cmd=" + cmd + ", arg=" + name + ", old=" + i + ", cur=" + idx + ']');
        }

        // A new default can make an old value stop satisfying a required group.
        for (Set<String> grp : cur.required) {
            Set<String> unchanged = new HashSet<>(grp);

            unchanged.removeIf(arg -> flagChanged(arg, cur) || cur.valueDefaultChanged(arg, this));

            if (required.stream().noneMatch(unchanged::containsAll)) {
                String reason = required.stream().anyMatch(grp::containsAll)
                    ? "Default changed in required group"
                    : "Mandatory argument added";

                errs.add(reason + " [cmd=" + cmd + ", args=" + new TreeSet<>(grp) + ']');
            }
        }

        for (Set<String> grp : cur.onlyOneOf) {
            Set<String> oldArgs = new TreeSet<>(grp);

            oldArgs.retainAll(args.keySet());

            // An old default that now counts can conflict with another member of the group.
            for (String arg : grp) {
                if ((flagChanged(arg, cur) || valueDefaultChanged(arg, cur)) && oldArgs.stream().anyMatch(other -> !other.equals(arg)))
                    errs.add("Argument default excludes other arguments [cmd=" + cmd + ", arg=" + arg + ']');
            }

            if (oldArgs.size() > 1 && onlyOneOf.stream().noneMatch(oldGrp -> oldGrp.containsAll(oldArgs)))
                errs.add("Arguments became mutually exclusive [cmd=" + cmd + ", args=" + oldArgs + ']');
        }
    }

    /** The CLI supplies false for an omitted flag. An old null default already counted both supplied and omitted flags. */
    private boolean flagChanged(String name, ManagementCommandFormat cur) {
        Boolean prev = flagDefaults.getOrDefault(name, false);

        return prev != null && !prev.equals(cur.flagDefaults.getOrDefault(name, false));
    }

    /** @return Whether a scalar value ignored by this version counts as supplied in the other version. */
    private boolean valueDefaultChanged(String name, ManagementCommandFormat other) {
        String val = valueDefaults.get(name);

        return val != null && !val.equals(other.valueDefaults.get(name));
    }

    /** The parser accepts comma-separated lists of scalar values and matches enum constants by name. */
    record ArgumentType(String name, boolean array, Set<String> values) {
        /** @return The CLI type, treating boxed and primitive values alike. */
        static ArgumentType of(Class<?> cls) {
            Class<?> type = cls.isArray() ? cls.getComponentType() : cls;

            if (type.isEnum()) {
                Set<String> vals = Arrays.stream(type.getEnumConstants()).map(c -> ((Enum<?>)c).name()).collect(Collectors.toSet());

                return new ArgumentType("enum", cls.isArray(), vals);
            }

            return new ArgumentType(Primitives.unwrap(type).getName(), cls.isArray(), Set.of());
        }

        /** @return Whether all values of the old type are still accepted. */
        boolean accepts(ArgumentType old) {
            return array == old.array && (name.equals(old.name) || name.equals(WIDER_TYPES.get(old.name)))
                && values.containsAll(old.values);
        }
    }
}
