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
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Maps;
import com.google.common.primitives.Primitives;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.lang.IgniteUuid;

/**
 * CLI format of one executable command.
 *
 * @param args Types by option name or positional index.
 * @param positional Field names in the order the parser consumes positional arguments.
 * @param required Mandatory standalone arguments and required groups as declared on the argument class.
 * @param onlyOneOf Groups in which at most one argument may count as present.
 * @param defaults Initial scalar values by group member. Arrays have no matching literal default.
 * @param invocations Inputs accepted by the baseline CLI to replay on the new version.
 * @param experimental Whether the invocation requires experimental commands to be enabled.
 */
public record ManagementCommandFormat(
    Map<String, ArgumentType> args,
    List<String> positional,
    List<Set<String>> required,
    List<Set<String>> onlyOneOf,
    Map<String, String> defaults,
    List<List<String>> invocations,
    boolean experimental
) {
    /** JSON mapper shared by both registry snapshots. */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Use one argument instance for the initial values of all groups, as in CommandUtils.argument. */
    ManagementCommandFormat(Class<? extends IgniteDataTransferObject> argCls, boolean experimental) {
        this(new LinkedHashMap<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>(),
            new LinkedHashMap<>(), new ArrayList<>(), experimental);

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
    public static String snapshot(CommandsRegistry<?, ?> reg) throws IOException {
        return snapshot(commands(reg));
    }

    /** @return Mutable command formats to populate with accepted invocations before serialization. */
    static Map<String, ManagementCommandFormat> commands(CommandsRegistry<?, ?> reg) {
        Map<String, ManagementCommandFormat> cmds = new LinkedHashMap<>();

        collectCommands(reg, "", cmds);

        return cmds;
    }

    /** Serialize registry entries and individual test cases using the same format. */
    static String snapshot(Map<String, ManagementCommandFormat> cmds) throws IOException {
        return MAPPER.writeValueAsString(cmds);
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

                cmds.put(path, new ManagementCommandFormat(cmd.argClass(), CommandUtils.experimental(cmd)));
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

    /** Collect candidate values. The parser in each version decides which members count. */
    private void addArgumentGroup(ArgumentGroup grp, List<Field> flds, IgniteDataTransferObject dflts) {
        Set<String> names = new HashSet<>();

        for (Field fld : flds) {
            String name = addArgument(fld);

            names.add(name);

            Object dflt = fld.getType().isArray() ? null : groupDefault(dflts, fld);

            defaults.put(name, dflt instanceof Enum<?> val ? val.name() : Objects.toString(dflt, null));
        }

        if (!grp.optional())
            required.add(names);

        if (grp.onlyOneOf())
            onlyOneOf.add(names);
    }

    /** Standalone mandatory arguments must be explicitly supplied, even when they are flags. */
    public boolean mandatory(String name) {
        return !defaults.containsKey(name) && required.contains(Set.of(name));
    }

    /** Only named Boolean arguments are flags. Positional arguments are indexed by number. */
    public boolean isFlag(String name) {
        return !Character.isDigit(name.charAt(0)) && ArgumentType.of(boolean.class).equals(args.get(name));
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

        if (args.putIfAbsent(name, ArgumentType.of(fld.getType())) != null)
            throw new IllegalStateException("Duplicate argument [class=" + fld.getDeclaringClass().getName() + ", arg=" + name + ']');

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

    /** The parser accepts comma-separated lists of scalar values and matches enum constants by name. */
    public record ArgumentType(String name, boolean array, Set<String> values) {
        /** Scalar CLI types indexed by the names stored in the snapshot. */
        private static final Map<String, Class<?>> TYPES = Maps.uniqueIndex(List.of(
            boolean.class, char[].class, String.class, UUID.class, IgniteUuid.class, int.class, long.class, float.class, double.class
        ), Class::getTypeName);

        /** CLI widenings preserve all input formats, including hexadecimal integers. */
        private static final Map<String, String> WIDER_TYPES = Map.of(
            "int", "long",
            "float", "double",
            "enum", String.class.getName(),
            "char[]", String.class.getName()
        );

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

        /** @return Whether a command or option name could have been parsed as a positional value. */
        boolean acceptsToken(String token) {
            if ("enum".equals(name))
                return values.contains(token.toUpperCase(Locale.ROOT));

            Class<?> type = TYPES.get(name);

            if (type == null)
                return false;

            // Command and option lookup ignores case, but the floating-point parser requires these spellings.
            if ("nan".equals(token))
                token = "NaN";
            else if ("infinity".equals(token))
                token = "Infinity";

            try {
                CommandUtils.parseVal(token, type);

                return true;
            }
            catch (IllegalArgumentException ignored) {
                return false;
            }
        }
    }
}
