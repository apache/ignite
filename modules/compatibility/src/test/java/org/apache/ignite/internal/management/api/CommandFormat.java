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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.SetMultimap;
import com.google.common.collect.Sets;
import com.google.common.collect.TreeMultimap;
import com.google.common.primitives.Primitives;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;

/** CLI arguments keyed by option name or positional index. */
public record CommandFormat(
    Map<String, ArgumentType> args,
    List<String> positional,
    List<Set<String>> required,
    List<Set<String>> onlyOneOf,
    Map<String, String> defaults,
    boolean experimental
) {
    /** Omit default properties but keep null entries that identify argument group members. */
    private static final ObjectMapper MAPPER = new ObjectMapper()
        .setDefaultPropertyInclusion(JsonInclude.Value.construct(JsonInclude.Include.NON_DEFAULT, JsonInclude.Include.ALWAYS))
        .setDefaultSetterInfo(JsonSetter.Value.forValueNulls(Nulls.AS_EMPTY));

    /** */
    CommandFormat(Class<? extends IgniteDataTransferObject> argCls, boolean experimental) {
        this(new LinkedHashMap<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new LinkedHashMap<>(), experimental);

        try {
            IgniteDataTransferObject dflts = argCls.getDeclaredConstructor().newInstance();

            CommandUtils.visitCommandParams(argCls, this::addStandaloneArgument, this::addStandaloneArgument,
                (grp, flds) -> addArgumentGroup(grp, flds, dflts));
        }
        catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot create command arguments for " + argCls.getName(), e);
        }
    }

    /** @return JSON snapshot of executable commands. */
    public static String snapshot(CommandsRegistry<?, ?> reg) {
        Map<String, CommandFormat> cmds = new LinkedHashMap<>();

        collectCommands(reg, "", cmds);

        try {
            return MAPPER.writeValueAsString(cmds);
        }
        catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }

    /** @return Command formats by CLI path. */
    public static Map<String, CommandFormat> readSnapshot(String json) throws IOException {
        return MAPPER.readValue(json, new TypeReference<>() {});
    }

    /** */
    private static void collectCommands(CommandsRegistry<?, ?> reg, String parent, Map<String, CommandFormat> cmds) {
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
                CommandFormat fmt = new CommandFormat(cmd.argClass(), CommandUtils.experimental(cmd));

                if (cmds.put(path, fmt) != null)
                    throw new IllegalStateException("Duplicate command: " + path);
            }

            if (cmd instanceof CommandsRegistry<?, ?> children)
                collectCommands(children, path, cmds);
        });
    }

    /** Field initializers do not make standalone arguments optional. */
    private void addStandaloneArgument(Field fld) {
        String name = addArgument(fld);

        if (!fld.getAnnotation(Argument.class).optional())
            required.add(Set.of(name));
    }

    /** Only non-default values satisfy a group. */
    private void addArgumentGroup(ArgumentGroup grp, List<Field> flds, IgniteDataTransferObject dflts) {
        Set<String> names = new LinkedHashSet<>();

        for (Field fld : flds) {
            String name = addArgument(fld);

            names.add(name);
            defaults.put(name, groupDefault(dflts, fld));
        }

        if (!grp.optional())
            required.add(names);

        if (grp.onlyOneOf() && names.size() > 1)
            onlyOneOf.add(names);
    }

    /** Keeps positional field names to detect reordering. */
    private String addArgument(Field fld) {
        String name;

        if (fld.isAnnotationPresent(Positional.class)) {
            name = String.valueOf(positional.size());
            positional.add(fld.getName());
        }
        else
            name = CommandUtils.toFormattedFieldName(fld).toLowerCase(Locale.ROOT);

        if (args.putIfAbsent(name, ArgumentType.of(fld.getType())) != null)
            throw new IllegalStateException("Duplicate argument [class=" + fld.getDeclaringClass().getName() + ", arg=" + name + ']');

        return name;
    }

    /** The parser compares arrays by identity, so a new array never matches the default. */
    private static String groupDefault(IgniteDataTransferObject dflts, Field fld) {
        if (fld.getType().isArray())
            return null;

        try {
            Object val = dflts.getClass().getMethod(fld.getName()).invoke(dflts);

            return val instanceof Enum<?> e ? e.name() : Objects.toString(val, null);
        }
        catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot read default for " + fld, e);
        }
    }

    /** @return Incompatible changes except allowed removals. */
    public static List<String> compare(String oldJson, String curJson, Set<String> allowedRemovals) throws IOException {
        Map<String, CommandFormat> oldCmds = readSnapshot(oldJson);
        Map<String, CommandFormat> curCmds = readSnapshot(curJson);

        List<String> errs = new ArrayList<>();

        oldCmds.forEach((cmd, old) -> {
            CommandFormat cur = curCmds.get(cmd);

            if (cur == null) {
                if (allowedRemovals.stream().noneMatch(path -> cmd.equals(path) || cmd.startsWith(path + ' ')))
                    errs.add("Command removed [cmd=" + cmd + ']');

                return;
            }

            if (!old.experimental && cur.experimental)
                errs.add("Command became experimental [cmd=" + cmd + ']');

            old.checkArguments(cmd, cur, errs);
            old.checkRequiredArguments(cmd, cur, errs);
            old.checkExclusiveGroups(cmd, cur, errs);
        });

        checkNameCollisions(oldCmds, curCmds, errs);

        return errs;
    }

    /** */
    private void checkArguments(String cmd, CommandFormat cur, List<String> errs) {
        for (int i = 0; i < positional.size(); i++) {
            String name = positional.get(i);
            int idx = cur.positional.indexOf(name);

            if (idx >= 0 && idx != i)
                errs.add("Positional argument moved [cmd=" + cmd + ", arg=" + name + ", old=" + i + ", cur=" + idx + ']');
        }

        args.forEach((name, type) -> {
            ArgumentType curType = cur.args.get(name);
            String arg = argumentName(name);

            if (curType == null)
                errs.add("Argument removed [cmd=" + cmd + ", arg=" + arg + ']');
            else if (!curType.accepts(type))
                errs.add("Argument type changed [cmd=" + cmd + ", arg=" + arg + ", old=" + type + ", cur=" + curType + ']');
        });
    }

    /** Each required group must include all alternatives from a previous requirement. */
    private void checkRequiredArguments(String cmd, CommandFormat cur, List<String> errs) {
        Set<String> changedDefaults = new LinkedHashSet<>(cur.defaults.keySet());

        changedDefaults.removeIf(name -> !groupDefaultChanged(name, cur));

        // Each mandatory standalone argument forms a singleton group.
        for (Set<String> grp : cur.required) {
            List<Set<String>> oldGrps = required.stream().filter(grp::containsAll).toList();

            if (oldGrps.isEmpty()) {
                String reason = Collections.disjoint(grp, cur.defaults.keySet())
                    ? "Mandatory argument added"
                    : "Required group tightened";

                errs.add(reason + " [cmd=" + cmd + ", args=" + new TreeSet<>(grp) + ']');
            }
            // One unchanged requirement still satisfies the group.
            else if (oldGrps.stream().anyMatch(prev -> Collections.disjoint(prev, changedDefaults)))
                changedDefaults.removeAll(grp);
        }

        for (String name : changedDefaults)
            errs.add("Review changed group default [cmd=" + cmd + ", arg=" + argumentName(name) + ']');
    }

    /** */
    private boolean groupDefaultChanged(String name, CommandFormat cur) {
        String dflt = cur.defaults.get(name);

        if (defaults.containsKey(name))
            return !Objects.equals(defaults.get(name), dflt);

        // A named boolean flag can only supply true.
        if (dflt == null || "false".equals(dflt) && isFlag(name))
            return false;

        return required.contains(Set.of(name)) && cur.required.stream().anyMatch(grp -> grp.contains(name));
    }

    /** */
    private void checkExclusiveGroups(String cmd, CommandFormat cur, List<String> errs) {
        for (Set<String> grp : cur.onlyOneOf) {
            Set<String> existing = Sets.intersection(grp, args.keySet());

            if (existing.size() > 1 && onlyOneOf.stream().noneMatch(prev -> prev.containsAll(existing)))
                errs.add("Arguments became mutually exclusive [cmd=" + cmd + ", args=" + new TreeSet<>(existing) + ']');

            // Omitted flags become false and count as set if their default differs.
            Set<String> implicitFlags = new TreeSet<>(Sets.difference(grp, args.keySet()));

            implicitFlags.removeIf(name -> !cur.isFlag(name) || "false".equals(cur.defaults.get(name)));

            if (!implicitFlags.isEmpty() && existing.size() + implicitFlags.size() > 1)
                errs.add("Omitted flags count as set in exclusive group [cmd=" + cmd + ", flags=" + implicitFlags + ']');
        }
    }

    /** Checks for new names that shadow existing arguments. */
    private static void checkNameCollisions(Map<String, CommandFormat> oldCmds, Map<String, CommandFormat> curCmds, List<String> errs) {
        SetMultimap<String, String> added = childNamesByParent(curCmds.keySet());

        added.entries().removeAll(childNamesByParent(oldCmds.keySet()).entries());

        Set<String> positionalCollisions = new TreeSet<>();

        for (String cmd : Sets.intersection(oldCmds.keySet(), curCmds.keySet())) {
            CommandFormat old = oldCmds.get(cmd);
            Set<String> oldOptions = old.options();
            Set<String> positions = Sets.filter(old.args.keySet(), CommandFormat::isPositional);

            for (String option : Sets.difference(curCmds.get(cmd).options(), oldOptions)) {
                String arg = old.matchingArgument(option, positions);

                if (arg != null)
                    errs.add("Review possible option collision [cmd=" + cmd + ", arg=" + arg + ", option=" + option + ']');
            }

            // Command lookup precedes argument parsing.
            for (String root : added.get("")) {
                if (oldOptions.contains(root))
                    errs.add("Command shadows argument [cmd=" + cmd + ", arg=" + root + ']');
                else if (old.matchingArgument(root, positions) != null)
                    positionalCollisions.add(root);
            }

            for (String child : added.get(cmd)) {
                if (oldOptions.contains(child)) {
                    errs.add("Subcommand shadows argument [cmd=" + cmd + ", arg=" + child + ']');

                    continue;
                }

                // Only unprefixed subcommands can consume a preceding option's value.
                Set<String> candidates = child.startsWith(CommandUtils.NAME_PREFIX) ? positions : old.args.keySet();
                String arg = old.matchingArgument(child, candidates);

                if (arg != null)
                    errs.add("Review possible subcommand collision [cmd=" + cmd + ", arg=" + arg + ", subcommand=" + child + ']');
            }
        }

        if (!positionalCollisions.isEmpty())
            errs.add("Commands may shadow positional arguments [cmds=" + positionalCollisions + ']');
    }

    /** @return Child names by parent path, with an empty path for the root. */
    private static SetMultimap<String, String> childNamesByParent(Set<String> paths) {
        SetMultimap<String, String> res = TreeMultimap.create();

        for (String path : paths) {
            String parent = "";

            for (String name : path.split(" ")) {
                res.put(parent, name);

                parent = parent.isEmpty() ? name : parent + ' ' + name;
            }
        }

        return res;
    }

    /** */
    private Set<String> options() {
        return Sets.filter(args.keySet(), key -> !isPositional(key));
    }

    /** */
    private static boolean isPositional(String key) {
        return Character.isDigit(key.charAt(0));
    }

    /** @return Option name or positional field name. */
    private String argumentName(String key) {
        return isPositional(key) ? positional.get(Integer.parseInt(key)) : key;
    }

    /** Only named booleans are flags. */
    private boolean isFlag(String key) {
        return !isPositional(key) && ArgumentType.of(boolean.class).equals(args.get(key));
    }

    /** @return First string or enum argument that accepts this token. */
    private String matchingArgument(String token, Set<String> keys) {
        for (String key : keys) {
            ArgumentType type = args.get(key);

            if (type.name().equals(String.class.getName()) || type.values().contains(token.toUpperCase(Locale.ROOT)))
                return argumentName(key);
        }

        return null;
    }

    /** CLI type and accepted enum constants. */
    public record ArgumentType(String name, boolean array, Set<String> values) {
        /** Widening must preserve input formats, including hexadecimal integers. */
        private static final Map<String, String> WIDER_TYPES = Map.of(
            "int", "long",
            "float", "double",
            "enum", String.class.getName(),
            "char[]", String.class.getName()
        );

        /** Boxed and primitive types share a CLI format. */
        public static ArgumentType of(Class<?> cls) {
            // Commas in char[] are literal.
            if (cls == char[].class)
                return new ArgumentType("char[]", false, Set.of());

            Class<?> type = cls.isArray() ? cls.getComponentType() : cls;

            if (!type.isEnum())
                return new ArgumentType(Primitives.unwrap(type).getName(), cls.isArray(), Set.of());

            Set<String> vals = new LinkedHashSet<>();

            for (Object val : type.getEnumConstants())
                vals.add(((Enum<?>)val).name());

            return new ArgumentType("enum", cls.isArray(), vals);
        }

        /** @return Whether all values of the old type are still accepted. */
        boolean accepts(ArgumentType old) {
            return array == old.array && (name.equals(WIDER_TYPES.get(old.name))
                || name.equals(old.name) && values.containsAll(old.values));
        }

        /** {@inheritDoc} */
        @Override public String toString() {
            return name + (array ? "[]" : "") + (values.isEmpty() ? "" : " " + new TreeSet<>(values));
        }
    }
}
