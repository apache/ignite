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

import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.util.lang.GridInClosure3;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.internal.SB;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.internal.visor.VisorMultiNodeTask;
import org.apache.ignite.internal.visor.VisorTaskArgument;
import org.apache.ignite.internal.visor.VisorTaskResult;
import org.apache.ignite.lang.IgniteExperimental;
import org.apache.ignite.lang.IgniteUuid;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.management.api.Command.CMD_NAME_POSTFIX;
import static org.apache.ignite.internal.util.lang.ClusterNodeFunc.nodeIds;

/**
 * Utility class for management commands.
 */
public class CommandUtils {
    /** CLI named parameter prefix. */
    public static final String NAME_PREFIX = "--";

    /** Delimeter for words in parameter and command names. */
    public static final char CMD_WORDS_DELIM = '-';

    /** Delimeter for words in positional parameters and parameter examples. */
    public static final char PARAM_WORDS_DELIM = '_';

    /** Indent for help output. */
    public static final String INDENT = "  ";

    /** Double indent for help output. */
    public static final String DOUBLE_INDENT = INDENT + INDENT;

    /**
     * Example: {@code "SystemView" -> "system-view"}.
     *
     * @param cmd Command class.
     * @return Formatted command name.
     */
    public static String cmdText(Command<?, ?> cmd) {
        return NAME_PREFIX + toFormattedCommandName(cmd.getClass(), CMD_WORDS_DELIM);
    }

    /**
     * @param cmdCls Command class.
     * @param parent Parent registry.
     * @return Command key without parent prefix.
     */
    public static String cmdKey(Class<?> cmdCls, Class<? extends CommandsRegistry<?, ?>> parent) {
        String name = cmdCls.getSimpleName();

        if (parent != null) {
            String parentName = parent.getSimpleName();

            parentName = parentName.substring(0, parentName.length() - CMD_NAME_POSTFIX.length());

            if (!name.startsWith(parentName)) {
                throw new IllegalArgumentException(
                    "Command class name must starts with parent name [parent=" + parentName + ']');
            }

            name = name.substring(parentName.length());
        }

        if (!name.endsWith(CMD_NAME_POSTFIX))
            throw new IllegalArgumentException("Command class name must ends with 'Command'");

        return name.substring(0, name.length() - CMD_NAME_POSTFIX.length());
    }

    /**
     * Example: {@code "SystemView" -> "system-view"}.
     *
     * @param cls Command name class.
     * @return Formatted command name.
     */
    public static String toFormattedCommandName(Class<?> cls) {
        return toFormattedCommandName(cls, CMD_WORDS_DELIM);
    }

    /**
     * Example: {@code "SystemView" -> "system-view"}.
     *
     * @param cls Command name class.
     * @return Formatted command name.
     */
    public static String toFormattedCommandName(Class<?> cls, char delim) {
        String name = cls.getSimpleName();

        return toFormattedName(name.substring(0, name.length() - CMD_NAME_POSTFIX.length()), delim);
    }

    /** Formats a named option with its enclosing prefixes after the optional {@code --}. */
    public static String toFormattedFieldName(Field fld, String prefix) {
        return (fld.getAnnotation(Argument.class).withoutPrefix() ? "" : NAME_PREFIX)
            + prefix + toFormattedFieldName(fld, CMD_WORDS_DELIM);
    }

    /**
     * @param name Field, command name.
     * @param delim Words delimeter.
     * @return Formatted name.
     */
    static String toFormattedName(String name, char delim) {
        StringBuilder formatted = new StringBuilder();

        formatted.append(Character.toLowerCase(name.charAt(0)));

        int i = 1;

        while (i < name.length()) {
            if (Character.isLowerCase(name.charAt(i)))
                formatted.append(name.charAt(i));
            else {
                formatted.append(delim);
                formatted.append(Character.toLowerCase(name.charAt(i)));
            }

            i++;
        }

        return formatted.toString();
    }

    /**
     * Example: {@code "system-view" -> "SystemView"}.
     *
     * @param formatted Formatted command name.
     * @param delim Words delimeter.
     * @return Source command name.
     */
    public static String fromFormattedCommandName(String formatted, char delim) {
        StringBuilder name = new StringBuilder();

        name.append(Character.toUpperCase(formatted.charAt(0)));

        int i = 1;

        while (i < formatted.length()) {
            if (formatted.charAt(i) != delim)
                name.append(Character.toLowerCase(formatted.charAt(i)));
            else {
                i++;
                name.append(Character.toUpperCase(formatted.charAt(i)));
            }

            i++;
        }

        return name.toString();
    }

    /** Formats the command name and its positional, named and grouped arguments. */
    public static String commandExample(String name, Class<?> argCls) {
        StringBuilder bldr = new StringBuilder(name);

        BiConsumer<String, Field> positional = (prefix, fld) -> bldr.append(' ').append(valueExample(fld));
        BiConsumer<String, Field> named = (prefix, fld) -> bldr.append(' ').append(parameterExample(fld, true, prefix));

        visitParameters(argCls, "", new HashSet<>(), CommandUtils::nestedPrefix, positional, named, (prefix, grp, flds) -> {
            if (grp.onlyOneOf()) {
                String alternatives = flds.stream().map(fld -> parameterExample(fld, true, prefix)).collect(Collectors.joining("|"));

                bldr.append(' ').append(asOptional(alternatives, grp.optional()));
            }
            else {
                flds.stream().filter(fld -> fld.isAnnotationPresent(Positional.class)).forEach(fld -> positional.accept(prefix, fld));
                flds.stream().filter(fld -> !fld.isAnnotationPresent(Positional.class)).forEach(fld -> named.accept(prefix, fld));
            }
        });

        return bldr.toString();
    }

    /** Formats a usage example, prefixing only named arguments. */
    public static String parameterExample(Field fld, boolean appendOptional, String prefix) {
        if (fld.isAnnotationPresent(Positional.class)) {
            Argument arg = fld.getAnnotation(Argument.class);

            return asOptional(
                arg.example().isEmpty()
                    ? toFormattedFieldName(fld, PARAM_WORDS_DELIM)
                    : arg.example(),
                appendOptional && arg.optional()
            );
        }

        Argument param = fld.getAnnotation(Argument.class);

        String example = valueExample(fld);

        return asOptional(
            toFormattedFieldName(fld, prefix) + (example.isEmpty() ? "" : (" " + example)),
            appendOptional && param.optional()
        );
    }

    /**
     * @param fld Field
     * @return Example of value for the field.
     */
    private static String valueExample(Field fld) {
        if (isBoolean(fld.getType()))
            return "";

        Argument param = fld.getAnnotation(Argument.class);

        boolean optional = fld.isAnnotationPresent(Positional.class) && param.optional();

        if (!param.example().isEmpty())
            return asOptional(param.example(), optional);

        if (Enum.class.isAssignableFrom(fld.getType())) {
            Object[] vals = fld.getType().getEnumConstants();

            StringBuilder bldr = new StringBuilder();

            for (int i = 0; i < vals.length; i++) {
                if (i != 0)
                    bldr.append('|');

                bldr.append(((Enum<?>)vals[i]).name());
            }

            return asOptional(bldr.toString(), optional);
        }

        String name = toFormattedFieldName(fld, PARAM_WORDS_DELIM);

        if (fld.getType().isArray() || Collection.class.isAssignableFrom(fld.getType())) {
            if (name.endsWith("s"))
                name = name.substring(0, name.length() - 1);

            char last = name.charAt(name.length() - 1);

            if (Character.isUpperCase(last)) {
                name = name.substring(0, name.length() - 1) + Character.toLowerCase(last);
            }

            String example = name + "1[," + name + "2,....," + name + "N]";

            return asOptional(example, optional);
        }

        return asOptional(name, optional);
    }

    /** */
    public static boolean isBoolean(Class<?> cls) {
        return cls == Boolean.class || cls == boolean.class;
    }

    /**
     * @param fld Field.
     * @param delim Words delimeter.
     * @return Name of the field.
     */
    private static String toFormattedFieldName(Field fld, char delim) {
        if (fld.isAnnotationPresent(Positional.class))
            return toFormattedName(fld.getName(), delim);

        return fld.getAnnotation(Argument.class).javaStyleName()
            ? fld.getName()
            : toFormattedName(fld.getName(), delim);
    }

    /** */
    public static String asOptional(String str, boolean optional) {
        return (optional ? "[" : "") + str + (optional ? "]" : "");
    }

    /**
     * @param val String value.
     * @param type Class of the value.
     * @return Value.
     * @param <T> Value type.
     */
    public static <T> T parseVal(String val, Class<T> type) {
        if (type.isArray() && type != char[].class) {
            String[] vals = val.split(",");

            Class<?> compType = type.getComponentType();

            if (compType == String.class)
                return (T)vals;

            Object res = Array.newInstance(compType, vals.length);

            for (int i = 0; i < vals.length; i++)
                Array.set(res, i, parseSingleVal(vals[i], compType));

            return (T)res;
        }

        return parseSingleVal(val, type);
    }

    /**
     * Visits each argument field with its option prefix and group.
     *
     * @param argCls Root argument class.
     * @param visitor Receives the prefix (empty for root fields), the group or {@code null}, and the field.
     * @param <A> Argument type.
     */
    public static <A> void visitCommandParams(Class<A> argCls, GridInClosure3<String, ArgumentGroup, Field> visitor) {
        BiConsumer<String, Field> ungrouped = (prefix, fld) -> visitor.apply(prefix, null, fld);

        visitParameters(argCls, "", new HashSet<>(), CommandUtils::nestedPrefix, ungrouped, ungrouped,
            (prefix, grp, flds) -> flds.forEach(fld -> visitor.apply(prefix, grp, fld)));
    }

    /** Appends a nested field name to its enclosing option prefix. */
    private static String nestedPrefix(String prefix, Field fld) {
        return prefix + toFormattedName(fld.getName(), CMD_WORDS_DELIM) + CMD_WORDS_DELIM;
    }

    /** Visits each object's positional arguments, named arguments and local groups before descending into its children. */
    private static <T> void visitParameters(
        Class<?> cls,
        T ctx,
        Set<Class<?>> path,
        BiFunction<T, Field, T> nested,
        BiConsumer<T, Field> positional,
        BiConsumer<T, Field> named,
        GridInClosure3<T, ArgumentGroup, List<Field>> argGrpVisitor
    ) {
        if (!path.add(cls))
            throw new IllegalArgumentException("Circular nested arguments: " + cls.getName());

        List<Class<?>> classes = new ArrayList<>();

        for (Class<?> c = cls; c != null && c != Object.class; c = c.getSuperclass())
            classes.add(c);

        List<Field> fields = new ArrayList<>();
        List<Field> children = new ArrayList<>();

        for (int i = classes.size() - 1; i >= 0; i--) {
            for (Field fld : classes.get(i).getDeclaredFields()) {
                if (fld.isAnnotationPresent(NestedArguments.class))
                    children.add(fld);
                else if (fld.isAnnotationPresent(Argument.class))
                    fields.add(fld);
            }
        }

        Map<ArgumentGroup, List<Field>> grps = new LinkedHashMap<>();

        for (ArgumentGroup grp : cls.getAnnotationsByType(ArgumentGroup.class)) {
            Set<String> names = Set.of(grp.value());
            List<Field> members = fields.stream().filter(fld -> names.contains(fld.getName())).toList();

            if (members.isEmpty() || members.size() != names.size())
                throw new IllegalArgumentException("Invalid argument group in " + cls.getName() + ": " + grp);

            fields.removeAll(members);
            grps.put(grp, members);
        }

        fields.stream().filter(fld -> fld.isAnnotationPresent(Positional.class)).forEach(fld -> positional.accept(ctx, fld));

        fields.stream().filter(fld -> !fld.isAnnotationPresent(Positional.class)).forEach(fld -> named.accept(ctx, fld));

        // Each group is local to one argument class, so all its members share the current object's prefix.
        grps.forEach((grp, members) -> argGrpVisitor.apply(ctx, grp, members));

        for (Field fld : children)
            visitParameters(fld.getType(), nested.apply(ctx, fld), path, nested, positional, named, argGrpVisitor);

        path.remove(cls);
    }

    /** @return {@code True} if argument has description. */
    public static boolean hasDescription(Field fld) {
        return !fld.getAnnotation(Argument.class).description().isEmpty() ||
            fld.isAnnotationPresent(EnumDescription.class);
    }

    /**
     * @param nodes Nodes.
     * @return Coordinator ID or null is {@code nodes} are empty.
     */
    public static @Nullable Collection<ClusterNode> coordinatorOrNull(Collection<ClusterNode> nodes) {
        return nodes.stream()
            .filter(n -> !n.isClient())
            .min(Comparator.comparingLong(ClusterNode::order))
            .map(Collections::singleton)
            .orElse(null);
    }

    /** */
    public static @Nullable Collection<ClusterNode> nodeOrNull(@Nullable UUID nodeId, Collection<ClusterNode> nodes) {
        return nodeId == null ? null : node(nodeId, nodes);
    }

    /** */
    public static Collection<ClusterNode> nodeOrAll(@Nullable UUID nodeId, Collection<ClusterNode> nodes) {
        return nodeId == null ? nodes : node(nodeId, nodes);
    }

    /** */
    public static Collection<ClusterNode> nodes(UUID[] nodeIds, Collection<ClusterNode> nodes) {
        List<ClusterNode> res = new ArrayList<>();

        for (UUID nodeId : nodeIds)
            res.addAll(node(nodeId, nodes));

        return res;
    }

    /** */
    public static List<ClusterNode> node(UUID nodeId, Collection<ClusterNode> nodes) {
        for (ClusterNode node : nodes) {
            if (node.id().equals(nodeId))
                return Collections.singletonList(node);
        }

        throw new IllegalArgumentException("Node with id=" + nodeId + " not found.");
    }

    /**
     * @param nodes Nodes.
     * @return Server nodes.
     */
    public static Collection<ClusterNode> servers(Collection<ClusterNode> nodes) {
        return nodes.stream()
            .filter(e -> !e.isClient())
            .collect(Collectors.toList());
    }

    /**
     * @param cmd Command.
     * @return {@code True} if command can be executed, {@code false} otherwise.
     */
    public static boolean executable(Command<?, ?> cmd) {
        return cmd instanceof NativeCommand
            || cmd instanceof ComputeCommand
            || cmd instanceof HelpCommand
            || cmd instanceof BeforeNodeStartCommand
            || cmd instanceof OfflineCommand;
    }

    /**
     * @param ignite Ignite node.
     * @return Collection of cluster nodes.
     */
    public static Collection<ClusterNode> nodes(
        @Nullable IgniteClient client,
        @Nullable Ignite ignite
    ) {
        if (client != null)
            return client.cluster().nodes();

        return ignite.cluster().nodes();
    }

    /**
     * Join input parameters with specified {@code delimeter} between them.
     *
     * @param delimeter Specified delimeter.
     * @param params Other input parameter.
     * @return Joined paramaters with specified {@code delimeter}.
     */
    public static String join(String delimeter, Object... params) {
        return join(new SB(), "", delimeter, params).toString();
    }

    /**
     * Join input parameters with specified {@code delimeter} between them and append to the end {@code delimeter}.
     *
     * @param sb Specified string builder.
     * @param sbDelimeter Delimeter between {@code sb} and appended {@code param}.
     * @param delimeter Specified delimeter.
     * @param params Other input parameter.
     * @return SB with appended to the end joined paramaters with specified {@code delimeter}.
     */
    public static SB join(SB sb, String sbDelimeter, String delimeter, Object... params) {
        if (!F.isEmpty(params)) {
            sb.a(sbDelimeter);

            for (Object par : params)
                sb.a(par).a(delimeter);

            sb.setLength(sb.length() - delimeter.length());
        }

        return sb;
    }

    /**
     * Prints exception messages to log
     *
     * @param exceptions map containing node ids and exceptions.
     * @param infoMsg single message to log.
     * @param printer Printer to use.
     * @return true if errors were printed.
     */
    public static boolean printErrors(Map<UUID, Exception> exceptions, String infoMsg, Consumer<String> printer) {
        if (F.isEmpty(exceptions))
            return false;

        printer.accept(infoMsg);

        exceptions.forEach((nodeId, err) -> printNodeError(printer, nodeId, null, err));

        return true;
    }

    /**
     * Prints single node exception message to the log.
     *
     * @param printer Printer to use.
     * @param nodeId Node id.
     * @param consistentId Node consistent id.
     * @param err Exception.
     */
    public static void printNodeError(
        Consumer<String> printer,
        UUID nodeId,
        @Nullable Object consistentId,
        Exception err
    ) {
        printer.accept(INDENT + "Node ID: " + nodeId + (consistentId == null ? "" : " [consistentId='" + consistentId + "']"));
        printer.accept(INDENT + "Exception message:");
        printer.accept(DOUBLE_INDENT + err.getMessage());
        printer.accept("");
    }

    /** */
    public static boolean experimental(Command<?, ?> cmd) {
        return cmd.getClass().isAnnotationPresent(IgniteExperimental.class);
    }

    /**
     * Parse and return single value (without support of array type).
     *
     * @param val String value.
     * @param type Class of the value.
     * @return Value.
     * @param <T> Value type
     */
    private static <T> T parseSingleVal(String val, Class<T> type) {
        if (isBoolean(type))
            return (T)(Boolean)Boolean.parseBoolean(val);
        if (type == String.class)
            return (T)val;
        else if (type == Integer.class || type == int.class) {
            int radix = radix(val);
            return (T)wrapNumberFormatException(
                () -> Integer.parseInt(radix == 10 ? val : val.substring(2), radix),
                val,
                Integer.class
            );
        }
        else if (type == Long.class || type == long.class) {
            int radix = radix(val);

            return (T)wrapNumberFormatException(
                () -> Long.parseLong(radix == 10 ? val : val.substring(2), radix),
                val,
                Long.class
            );
        }
        else if (type == Float.class || type == float.class)
            return (T)wrapNumberFormatException(() -> Float.parseFloat(val), val, Float.class);
        else if (type == Double.class || type == double.class)
            return (T)wrapNumberFormatException(() -> Double.parseDouble(val), val, Double.class);
        else if (type == UUID.class) {
            try {
                return (T)UUID.fromString(val);
            }
            catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("String representation of \"java.util.UUID\" is exepected. " +
                    "For example: 123e4567-e89b-42d3-a456-556642440000");
            }
        }
        else if (type == IgniteUuid.class) {
            return (T)IgniteUuid.fromString(val);
        }
        else if (type.isEnum()) {
            try {
                return (T)Enum.valueOf((Class<Enum>)type, val.toUpperCase());
            }
            catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Can't parse value '" + val + "', expected type: " + type.getName());
            }
        }
        else if (type == char[].class)
            return (T)val.toCharArray();

        throw new IgniteException("Unsupported argument type: " + type.getName());
    }

    /** */
    private static int radix(String val) {
        return val.startsWith("0x") ? 16 : 10;
    }

    /**
     * Wrap {@link NumberFormatException} to get more user friendly message.
     *
     * @param closure Closure that parses number.
     * @param val String value.
     * @param expectedType Expected type.
     * @return Parsed result, if parse had success.
     */
    private static Object wrapNumberFormatException(Supplier<Object> closure, String val, Class<? extends Number> expectedType) {
        try {
            return closure.get();
        }
        catch (NumberFormatException e) {
            throw new NumberFormatException("Can't parse number '" + val + "', expected type: " + expectedType.getName());
        }
    }

    /**
     * Creates, fills and validates a command argument.
     *
     * @param argCls Argument class.
     * @param positionalParamProvider Provider of positional parameters.
     * @param paramProvider Provider of named parameters.
     * @return Argument filled with parameters.
     * @param <A> Argument type.
     */
    public static <A extends IgniteDataTransferObject> A argument(
        Class<A> argCls,
        BiFunction<Field, Integer, Object> positionalParamProvider,
        Function<Field, Object> paramProvider
    ) {
        return argument(argCls, positionalParamProvider, (fld, name) -> paramProvider.apply(fld));
    }

    /** Creates a command argument and passes the full option name to the named parameter provider. */
    public static <A extends IgniteDataTransferObject> A argument(
        Class<A> argCls,
        BiFunction<Field, Integer, Object> positionalParamProvider,
        BiFunction<Field, String, Object> paramProvider
    ) {
        try {
            // JMX clients may supply DTO defaults for unselected alternatives, e.g. typeId=0 alongside typeName.
            return fillArgument(argCls.newInstance(), positionalParamProvider, paramProvider, true);
        }
        catch (InstantiationException | IllegalAccessException e) {
            throw new IgniteException(e);
        }
    }

    /**
     * Applies supplied arguments to an existing object, preserving omitted settings and nested instances.
     *
     * @param target Object to update.
     * @param positionalParamProvider Provider of positional parameters.
     * @param paramProvider Receives the field and full option name. Returns {@code null} for an omitted option.
     * @return Updated object.
     */
    public static <A> A fillArgument(
        A target,
        BiFunction<Field, Integer, Object> positionalParamProvider,
        BiFunction<Field, String, Object> paramProvider
    ) {
        return fillArgument(target, positionalParamProvider, paramProvider, false);
    }

    /** Fills the target and its nested objects with the supplied values and validates each object's argument groups. */
    private static <A> A fillArgument(
        A target,
        BiFunction<Field, Integer, Object> positionalParamProvider,
        BiFunction<Field, String, Object> paramProvider,
        boolean newCmdArg
    ) {
        AtomicInteger idx = new AtomicInteger();

        BiFunction<ArgumentState, Field, Object> read = (arg, fld) -> fld.isAnnotationPresent(Positional.class)
            ? positionalParamProvider.apply(fld, idx.getAndIncrement()) : paramProvider.apply(fld, toFormattedFieldName(fld, arg.prefix));

        BiConsumer<ArgumentState, Field> apply = (arg, fld) -> {
            Object val = read.apply(arg, fld);

            if (val == null && !fld.getAnnotation(Argument.class).optional()) {
                String name = fld.isAnnotationPresent(Positional.class)
                    ? parameterExample(fld, false, arg.prefix) : toFormattedFieldName(fld, arg.prefix);

                throw new IllegalArgumentException("Argument " + name + " required.");
            }

            if (arg.supplied(fld, val))
                arg.set(fld, val);
        };

        ArgumentState root = new ArgumentState(target, newCmdArg, "");

        visitParameters(target.getClass(), root, new HashSet<>(), ArgumentState::nested, apply, apply, (arg, grp, flds) -> {
            boolean found = false;

            for (Field fld : flds) {
                Object val = read.apply(arg, fld);

                if (!arg.supplied(fld, val))
                    continue;

                if (found && grp.onlyOneOf())
                    throw new IllegalArgumentException("Only one of " + toFormattedNames(flds, arg.prefix) + " allowed");

                arg.set(fld, val);
                found = true;
            }

            if (!found && !grp.optional())
                throw new IllegalArgumentException("One of " + toFormattedNames(flds, arg.prefix) + " required");
        });

        return target;
    }

    /** Formats the names of the options in a group. */
    private static Set<String> toFormattedNames(List<Field> flds, String prefix) {
        return flds.stream().map(fld -> toFormattedFieldName(fld, prefix)).collect(Collectors.toSet());
    }

    /** */
    public static <A, R> R execute(
        @Nullable IgniteClient client,
        @Nullable Ignite ignite,
        Class<? extends VisorMultiNodeTask<A, R, ?>> taskCls,
        A arg,
        Collection<ClusterNode> nodes
    ) throws Exception {
        Collection<UUID> nodesIds = nodeIds(nodes);

        if (client != null) {
            try {
                return client.compute(client.cluster().forNodes(client.cluster().nodes()))
                    .<VisorTaskArgument<A>, VisorTaskResult<R>>execute(
                        taskCls.getName(),
                        new VisorTaskArgument<>(nodesIds, arg, false)
                    ).result();
            }
            catch (InterruptedException e) {
                throw new IgniteException(e);
            }
        }

        return ignite
            .compute(ignite.cluster())
            .execute(taskCls, new VisorTaskArgument<>(nodesIds, arg, false))
            .result();
    }

    /** An argument owner, its accessor convention and the option prefix at this level. */
    private record ArgumentState(Object res, boolean newCmdArg, String prefix) {
        /** Reads the existing nested object and extends its option prefix. */
        private ArgumentState nested(Field fld) {
            try {
                fld.setAccessible(true);
                Object child = fld.get(res);

                if (child == null)
                    throw new IllegalArgumentException("Nested arguments must be initialized: " + fld);

                return new ArgumentState(child, false, nestedPrefix(prefix, fld));
            }
            catch (IllegalAccessException e) {
                throw new IgniteException(e);
            }
        }

        /** Checks whether the supplied value should be assigned. */
        private boolean supplied(Field fld, Object val) {
            return val != null && (!newCmdArg || !Objects.equals(val, get(fld)));
        }

        /** Reads a command argument's current value through its public accessor. */
        private Object get(Field fld) {
            try {
                return res.getClass().getMethod(fld.getName()).invoke(res);
            }
            catch (NoSuchMethodException | IllegalAccessException e) {
                throw new IgniteException(e);
            }
            catch (InvocationTargetException e) {
                if (e.getTargetException() != null && e.getTargetException() instanceof RuntimeException)
                    throw (RuntimeException)e.getTargetException();

                throw new IgniteException(e);
            }
        }

        /** Assigns the value through a setter or directly to the field if the configuration has no setter. */
        private void set(Field fld, Object val) {
            try {
                String name = fld.getName();

                Method setter = newCmdArg
                    ? res.getClass().getMethod(name, fld.getType())
                    : U.findNonPublicMethod(res.getClass(), name, fld.getType());

                if (setter == null) {
                    String beanSetter = "set" + Character.toUpperCase(name.charAt(0)) + name.substring(1);

                    setter = U.findNonPublicMethod(res.getClass(), beanSetter, fld.getType());
                }

                if (setter != null)
                    setter.invoke(res, val);
                else {
                    fld.setAccessible(true);
                    fld.set(res, val);
                }
            }
            catch (NoSuchMethodException | IllegalAccessException e) {
                throw new IgniteException(e);
            }
            catch (InvocationTargetException e) {
                if (e.getTargetException() != null && e.getTargetException() instanceof RuntimeException)
                    throw (RuntimeException)e.getTargetException();

                throw new IgniteException(e);
            }
        }
    }
}
