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
import java.util.stream.Collectors;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Sets;
import com.google.common.primitives.Primitives;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;

/**
 * CLI format of one executable command.
 * In an argument group, the parser counts a non-null value as present when it differs from the initial
 * getter value. An omitted named flag supplies {@code false}.
 *
 * @param args Types by option name or positional index.
 * @param positional Field names in the order the parser consumes positional arguments.
 * @param required Groups in which at least one argument must count as present.
 * @param onlyOneOf Groups in which at most one argument may count as present.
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
    /** JSON Mapper. */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** CLI widenings preserve all input formats, including hexadecimal integers. */
    private static final Map<String, String> WIDER_TYPES = Map.of(
        "int", "long",
        "float", "double",
        "enum", String.class.getName(),
        "char[]", String.class.getName()
    );

    /** Collect arguments in the same order as the CLI parser. */
    ManagementCommandFormat(Command<?, ?> cmd) {
        this(cmd.argClass(), CommandUtils.experimental(cmd));
    }

    /** Use one argument instance for the initial values of all groups, as in CommandUtils.argument. */
    ManagementCommandFormat(Class<? extends IgniteDataTransferObject> argCls, boolean experimental) {
        this(new LinkedHashMap<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>(),
            new LinkedHashMap<>(), new LinkedHashMap<>(), experimental);

        try {
            IgniteDataTransferObject dflts = argCls.getDeclaredConstructor().newInstance();

            CommandUtils.visitCommandParams(
                argCls,
                this::addStandaloneArgument,
                this::addStandaloneArgument,
                (grp, flds) -> addArgumentGroup(grp, flds, dflts)
            );
        }
        catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot create command arguments for " + argCls.getName(), e);
        }
    }

    /**
     * @param reg Node's command registry.
     * @return JSON describing all executable commands, including executable parents.
     */
    public static String snapshot(CommandsRegistry<?, ?> reg) {
        Map<String, ManagementCommandFormat> cmds = new LinkedHashMap<>();

        collectCommands(reg, "", cmds);

        return snapshot(cmds);
    }

    /** Serialize registry entries and individual test cases using the same format. */
    static String snapshot(Map<String, ManagementCommandFormat> cmds) {
        return MAPPER.valueToTree(cmds).toString();
    }

    /** @return Commands indexed by their CLI invocation. */
    static Map<String, ManagementCommandFormat> readSnapshot(String json) throws IOException {
        return MAPPER.readValue(json, new TypeReference<>() {});
    }

    /** Format registry keys using the prefix and delimiter expected by the CLI parser. */
    private static void collectCommands(CommandsRegistry<?, ?> reg, String parent, Map<String, ManagementCommandFormat> cmds) {
        boolean prefixed = parent.isEmpty() || reg.getClass().isAnnotationPresent(CliSubcommandsWithPrefix.class);
        char delim = prefixed ? CommandUtils.CMD_WORDS_DELIM : CommandUtils.PARAM_WORDS_DELIM;

        reg.commands().forEachRemaining(e -> {
            Command<?, ?> cmd = e.getValue();
            String name = CommandUtils.toFormattedName(e.getKey(), delim);
            String cmdName = prefixed ? CommandUtils.NAME_PREFIX + name : name;
            String path = parent.isEmpty() ? cmdName : parent + ' ' + cmdName;

            if (!e.getKey().equals(CommandUtils.fromFormattedCommandName(name, delim)))
                throw new IllegalStateException("Cannot resolve command path " + path + " to registry key " + e.getKey());

            if (CommandUtils.executable(cmd)) {
                if (cmds.containsKey(path))
                    throw new IllegalStateException("Duplicate command: " + path);

                cmds.put(path, new ManagementCommandFormat(cmd));
            }

            if (cmd instanceof CommandsRegistry<?, ?> children)
                collectCommands(children, path, cmds);
        });
    }

    /** A mandatory standalone argument is required even if its Java field has an initializer. */
    private void addStandaloneArgument(Field fld) {
        String name = addArgument(fld);

        if (!fld.getAnnotation(Argument.class).optional())
            required.add(Set.of(name));
    }

    /** Group membership depends on whether the parsed value differs from the initial getter value. */
    private void addArgumentGroup(ArgumentGroup grp, List<Field> flds, IgniteDataTransferObject dflts) {
        Set<String> names = new HashSet<>();

        for (Field fld : flds) {
            String name = addArgument(fld);

            names.add(name);

            // Parsed arrays never equal the initial array in CommandUtils.argument.
            if (fld.getType().isArray())
                continue;

            Object dflt = groupDefault(dflts, fld);

            if (CommandUtils.isBoolean(fld.getType()) && !fld.isAnnotationPresent(Positional.class))
                flagDefaults.put(name, (Boolean)dflt);
            else if (dflt != null)
                valueDefaults.put(name, dflt instanceof Enum<?> val ? val.name() : dflt.toString());
        }

        // Both supplied and omitted flags count when their getter returns null.
        if (!grp.optional() && names.stream().noneMatch(name -> flagDefaults.getOrDefault(name, false) == null))
            required.add(names);

        if (grp.onlyOneOf())
            onlyOneOf.add(names);
    }

    /** Address positional arguments by index and keep their field names to detect reordering. */
    private String addArgument(Field fld) {
        String name;

        if (fld.isAnnotationPresent(Positional.class)) {
            name = String.valueOf(positional.size());

            positional.add(fld.getName());
        }
        else
            name = CommandUtils.toFormattedFieldName(fld).toLowerCase(Locale.ROOT);

        args.put(name, ArgumentType.of(fld.getType()));

        return name;
    }

    /** Read the same initial value as CommandUtils.argument when deciding whether a group member counts. */
    private static Object groupDefault(IgniteDataTransferObject dflts, Field fld) {
        try {
            return dflts.getClass().getMethod(fld.getName()).invoke(dflts);
        }
        catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot read default for " + fld, e);
        }
    }

    /**
     * @param oldJson Baseline registry snapshot.
     * @param curJson Snapshot to check.
     * @param allowedRemovals Command paths deliberately removed with their descendants since this baseline.
     * @return Incompatible changes for scripts using the old registry.
     */
    public static List<String> compare(String oldJson, String curJson, Set<String> allowedRemovals) throws IOException {
        Map<String, ManagementCommandFormat> oldCmds = readSnapshot(oldJson);
        Map<String, ManagementCommandFormat> curCmds = readSnapshot(curJson);
        List<String> errs = new ArrayList<>();

        oldCmds.forEach((name, oldCmd) -> {
            ManagementCommandFormat curCmd = curCmds.get(name);

            if (curCmd == null) {
                if (allowedRemovals.stream().noneMatch(path -> name.equals(path) || isSubcommand(name, path)))
                    errs.add("Command removed [cmd=" + name + ']');

                return;
            }

            oldCmd.compareCommand(name, curCmd, errs);
            oldCmd.compareSubcommands(name, oldCmds.keySet(), curCmds.keySet(), errs);
        });

        return errs;
    }

    /** Only the first token after the parent can select a subcommand. */
    private void compareSubcommands(String cmd, Set<String> oldCmds, Set<String> curCmds, List<String> errs) {
        ArgumentType firstPositional = args.get("0");
        Set<String> addedSubcommands = Sets.difference(subcommands(curCmds, cmd), subcommands(oldCmds, cmd));

        for (String child : addedSubcommands) {
            if (args.containsKey(child) || (firstPositional != null && firstPositional.acceptsToken(child)))
                errs.add("Subcommand shadows argument [cmd=" + cmd + ", arg=" + child + ']');
        }
    }

    /** Match a path component, excluding siblings with a common prefix. */
    private static boolean isSubcommand(String path, String parent) {
        return path.startsWith(parent + ' ');
    }

    /** Collect immediate children, including non-executable registries present only as path prefixes. */
    private static Set<String> subcommands(Set<String> cmds, String parent) {
        return cmds.stream().filter(path -> isSubcommand(path, parent))
            .map(path -> path.substring(parent.length() + 1).split(" ", 2)[0])
            .collect(Collectors.toCollection(TreeSet::new));
    }

    /** Check whether the current command still accepts the old arguments and their combinations. */
    private void compareCommand(String cmd, ManagementCommandFormat cur, List<String> errs) {
        if (!experimental && cur.experimental)
            errs.add("Command became experimental [cmd=" + cmd + ']');

        compareArguments(cmd, cur, errs);
        comparePositionalArguments(cmd, cur, errs);
        compareRequiredGroups(cmd, this, cur, errs);
        compareExclusiveGroups(cmd, this, cur, errs);
    }

    /** Every old option and positional slot must still accept its old values. */
    private void compareArguments(String cmd, ManagementCommandFormat cur, List<String> errs) {
        args.forEach((name, type) -> {
            ArgumentType curType = cur.args.get(name);

            if (curType == null)
                errs.add("Argument removed [cmd=" + cmd + ", arg=" + name + ']');
            else if (!curType.accepts(type))
                errs.add("Argument type changed [cmd=" + cmd + ", arg=" + name + ", old=" + type + ", cur=" + curType + ']');
        });
    }

    /** Check positional order and whether a new option can consume an old positional value. */
    private void comparePositionalArguments(String cmd, ManagementCommandFormat cur, List<String> errs) {
        Set<String> addedArgs = Sets.difference(cur.args.keySet(), args.keySet());

        for (int i = 0; i < positional.size(); i++) {
            String name = positional.get(i);
            int idx = cur.positional.indexOf(name);

            if (idx >= 0 && idx != i)
                errs.add("Positional argument moved [cmd=" + cmd + ", arg=" + name + ", old=" + i + ", cur=" + idx + ']');

            ArgumentType type = args.get(String.valueOf(i));

            for (String option : addedArgs) {
                if (type.acceptsToken(option))
                    errs.add("Option shadows positional argument [cmd=" + cmd + ", arg=" + name + ", option=" + option + ']');
            }
        }
    }

    /** A new default can make an old value stop satisfying a required group. */
    private static void compareRequiredGroups(String cmd, ManagementCommandFormat old, ManagementCommandFormat cur, List<String> errs) {
        for (Set<String> grp : cur.required) {
            if (grp.stream().anyMatch(arg -> old.newFlagCounts(arg, cur)))
                continue;

            // The current version may ignore values that counted in the old version.
            Set<String> changedFlags = grp.stream().filter(arg -> cur.flagDefaultChanged(arg, old)).collect(Collectors.toSet());

            // Missing this group would count two flags that could not both count in an old script.
            if (old.onlyOneOf.stream().anyMatch(oldGrp -> Sets.intersection(oldGrp, changedFlags).size() > 1))
                continue;

            Set<String> unchanged = new HashSet<>(grp);

            unchanged.removeIf(arg -> changedFlags.contains(arg) || cur.valueDefaultChanged(arg, old));

            if (old.required.stream().noneMatch(unchanged::containsAll)) {
                String reason = old.required.stream().anyMatch(grp::containsAll)
                    ? "Default changed in required group"
                    : "Mandatory argument added";

                errs.add(reason + " [cmd=" + cmd + ", args=" + new TreeSet<>(grp) + ']');
            }
        }
    }

    /** Check whether old arguments and omitted new flags can now conflict. */
    private static void compareExclusiveGroups(String cmd, ManagementCommandFormat old, ManagementCommandFormat cur, List<String> errs) {
        for (Set<String> grp : cur.onlyOneOf) {
            long newFlagsCnt = grp.stream().filter(arg -> old.newFlagCounts(arg, cur)).count();

            if (newFlagsCnt > 1) {
                errs.add("Conflicting flag defaults [cmd=" + cmd + ", args=" + new TreeSet<>(grp) + ']');

                continue;
            }

            Set<String> oldArgs = new TreeSet<>(Sets.intersection(grp, old.args.keySet()));

            if (newFlagsCnt == 0 && old.invertedFlagDefaults(oldArgs, cur))
                continue;

            // An old default that now counts can conflict with another member of the group.
            for (String arg : grp) {
                if ((old.flagDefaultChanged(arg, cur) || old.valueDefaultChanged(arg, cur))
                    && oldArgs.stream().anyMatch(other -> !other.equals(arg)))
                    errs.add("Argument default excludes other arguments [cmd=" + cmd + ", arg=" + arg + ']');
            }

            if (oldArgs.size() > 1 && old.onlyOneOf.stream().noneMatch(oldGrp -> oldGrp.containsAll(oldArgs)))
                errs.add("Arguments became mutually exclusive [cmd=" + cmd + ", args=" + oldArgs + ']');
        }
    }

    /** If both flags of a required pair invert their defaults, counting both now means neither counted before. */
    private boolean invertedFlagDefaults(Set<String> oldArgs, ManagementCommandFormat cur) {
        return oldArgs.size() == 2 && required.contains(oldArgs)
            && oldArgs.stream().allMatch(arg -> cur.flagDefaults.get(arg) != null && flagDefaultChanged(arg, cur));
    }

    /** Old scripts omit new flags. The parser supplies false, which counts if the getter returns true or null. */
    private boolean newFlagCounts(String name, ManagementCommandFormat cur) {
        return !args.containsKey(name) && !Boolean.FALSE.equals(cur.flagDefaults.getOrDefault(name, false));
    }

    /** @return Whether a flag value ignored here counts in the other version. A null default counts both values. */
    private boolean flagDefaultChanged(String name, ManagementCommandFormat other) {
        Boolean dflt = flagDefaults.getOrDefault(name, false);

        return dflt != null && !dflt.equals(other.flagDefaults.getOrDefault(name, false));
    }

    /** @return Whether a scalar value ignored by this version counts as supplied in the other version. */
    private boolean valueDefaultChanged(String name, ManagementCommandFormat other) {
        String val = valueDefaults.get(name);

        // Enum parsing ignores case, so a string with the same default can still count a previously ignored spelling.
        return val != null && (!val.equals(other.valueDefaults.get(name))
            || "enum".equals(args.get(name).name) && other.args.get(name).name.equals(String.class.getName()));
    }

    /** The parser accepts comma-separated lists of scalar values and matches enum constants by name. */
    record ArgumentType(String name, boolean array, Set<String> values) {
        /** @return The CLI type, treating boxed and primitive values alike. */
        static ArgumentType of(Class<?> cls) {
            // CommandUtils.parseVal preserves commas in a single char[] value.
            if (cls == char[].class)
                return new ArgumentType("char[]", false, Set.of());

            Class<?> type = cls.isArray() ? cls.getComponentType() : cls;

            if (type.isEnum()) {
                Set<String> vals = Arrays.stream(type.getEnumConstants()).map(c -> ((Enum<?>)c).name()).collect(Collectors.toSet());

                return new ArgumentType("enum", cls.isArray(), vals);
            }

            return new ArgumentType(Primitives.unwrap(type).getName(), cls.isArray(), Set.of());
        }

        /** @return Whether all values of the old type are still accepted. */
        boolean accepts(ArgumentType old) {
            return array == old.array && (name.equals(WIDER_TYPES.get(old.name))
                || name.equals(old.name) && values.containsAll(old.values));
        }

        /** Positional booleans accept any token because Boolean.parseBoolean maps unrecognized values to false. */
        boolean acceptsToken(String token) {
            // Numeric keys identify positions.
            if (Character.isDigit(token.charAt(0)))
                return false;

            return name.equals(String.class.getName()) || "char[]".equals(name) || "boolean".equals(name)
                || values.contains(token.toUpperCase(Locale.ROOT));
        }
    }
}
