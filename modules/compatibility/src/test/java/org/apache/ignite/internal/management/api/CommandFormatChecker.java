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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import com.google.common.collect.Sets;
import org.apache.ignite.internal.management.api.CommandFormat.ArgumentType;

import static org.apache.ignite.internal.management.api.CommandFormat.readSnapshot;

/** Checks backward compatibility of CLI command formats. */
public final class CommandFormatChecker {
    /** */
    private CommandFormatChecker() {
        // No-op.
    }

    /**
     * @param oldJson Baseline registry snapshot.
     * @param curJson Current registry snapshot.
     * @param allowedRemovals Command subtrees exempt from removal checks.
     * @return Incompatible changes since the baseline.
     */
    public static List<String> compare(String oldJson, String curJson, Set<String> allowedRemovals) throws IOException {
        Map<String, CommandFormat> oldCmds = readSnapshot(oldJson);
        Map<String, CommandFormat> curCmds = readSnapshot(curJson);

        List<String> errs = new ArrayList<>();

        oldCmds.forEach((cmd, oldFmt) -> {
            CommandFormat curFmt = curCmds.get(cmd);

            if (curFmt == null) {
                if (allowedRemovals.stream().noneMatch(path -> cmd.equals(path) || cmd.startsWith(path + ' ')))
                    errs.add("Command removed [cmd=" + cmd + ']');

                return;
            }

            if (!oldFmt.experimental() && curFmt.experimental())
                errs.add("Command became experimental [cmd=" + cmd + ']');

            checkArguments(cmd, oldFmt, curFmt, errs);
            checkArgumentGroups(cmd, oldFmt, curFmt, errs);
        });

        checkNameCollisions(oldCmds, curCmds, errs);

        return errs;
    }

    /** Checks argument names, positions and types. */
    private static void checkArguments(
        String cmd,
        CommandFormat oldFmt,
        CommandFormat curFmt,
        List<String> errs
    ) {
        for (int i = 0; i < oldFmt.positional().size(); i++) {
            String name = oldFmt.positional().get(i);
            int idx = curFmt.positional().indexOf(name);

            if (idx >= 0 && idx != i)
                errs.add("Positional argument moved [cmd=" + cmd + ", arg=" + name + ", old=" + i + ", cur=" + idx + ']');
        }

        oldFmt.args().forEach((name, type) -> {
            ArgumentType curType = curFmt.args().get(name);
            String arg = oldFmt.argumentName(name);

            if (curType == null)
                errs.add("Argument removed [cmd=" + cmd + ", arg=" + arg + ']');
            else if (!curType.accepts(type))
                errs.add("Argument type changed [cmd=" + cmd + ", arg=" + arg + ", old=" + type + ", cur=" + curType + ']');
        });
    }

    /** Default values do not satisfy a required group. */
    private static boolean groupDefaultChanged(String name, CommandFormat oldFmt, CommandFormat curFmt) {
        String dflt = curFmt.defaults().get(name);

        if (oldFmt.defaults().containsKey(name))
            return !Objects.equals(oldFmt.defaults().get(name), dflt);

        if (dflt == null || !oldFmt.required().contains(Set.of(name)))
            return false;

        // A named boolean flag can only supply true.
        if ("false".equals(dflt) && !Character.isDigit(name.charAt(0))
            && ArgumentType.of(boolean.class).equals(oldFmt.args().get(name)))
            return false;

        return curFmt.required().stream().anyMatch(grp -> grp.contains(name));
    }

    /** Checks required and mutually exclusive groups. */
    private static void checkArgumentGroups(
        String cmd,
        CommandFormat oldFmt,
        CommandFormat curFmt,
        List<String> errs
    ) {
        Set<String> changedDefaults = new LinkedHashSet<>();

        for (String name : curFmt.defaults().keySet()) {
            if (groupDefaultChanged(name, oldFmt, curFmt))
                changedDefaults.add(name);
        }

        // A mandatory standalone argument is a singleton group. Adding alternatives preserves the requirement.
        for (Set<String> grp : curFmt.required()) {
            List<Set<String>> oldGrps = oldFmt.required().stream().filter(grp::containsAll).toList();

            if (oldGrps.isEmpty()) {
                String reason = Collections.disjoint(grp, curFmt.defaults().keySet())
                    ? "Mandatory argument added"
                    : "Required group tightened";

                errs.add(reason + " [cmd=" + cmd + ", args=" + new TreeSet<>(grp) + ']');
            }
            // One unchanged old requirement is enough to satisfy a group of alternatives.
            else if (oldGrps.stream().anyMatch(prev -> Collections.disjoint(prev, changedDefaults)))
                changedDefaults.removeAll(grp);
        }

        for (String name : changedDefaults)
            errs.add("Review changed group default [cmd=" + cmd + ", arg=" + oldFmt.argumentName(name) + ']');

        // Groups are disjoint, so all previously available members must already have been exclusive together.
        for (Set<String> grp : curFmt.onlyOneOf()) {
            Set<String> existing = Sets.intersection(grp, oldFmt.args().keySet());

            if (existing.size() > 1 && oldFmt.onlyOneOf().stream().noneMatch(prev -> prev.containsAll(existing)))
                errs.add("Arguments became mutually exclusive [cmd=" + cmd + ", args=" + new TreeSet<>(existing) + ']');
        }
    }

    /** Checks whether new commands or options shadow old arguments. */
    private static void checkNameCollisions(
        Map<String, CommandFormat> oldCmds,
        Map<String, CommandFormat> curCmds,
        List<String> errs
    ) {
        Map<String, Set<String>> oldNames = childNamesByParent(oldCmds.keySet());
        Map<String, Set<String>> addedNames = childNamesByParent(curCmds.keySet());

        addedNames.forEach((parent, names) -> names.removeAll(oldNames.getOrDefault(parent, Set.of())));

        Set<String> addedRoots = addedNames.getOrDefault("", Set.of());

        for (String cmd : Sets.intersection(oldCmds.keySet(), curCmds.keySet())) {
            CommandFormat oldFmt = oldCmds.get(cmd);
            CommandFormat curFmt = curCmds.get(cmd);

            for (String option : Sets.difference(curFmt.args().keySet(), oldFmt.args().keySet())) {
                if (Character.isDigit(option.charAt(0)))
                    continue;

                String arg = oldFmt.positionalArgument(option);

                if (arg != null)
                    errs.add("Review possible option collision [cmd=" + cmd + ", arg=" + arg + ", option=" + option + ']');
            }

            // Named options can precede the command.
            for (String root : Sets.intersection(addedRoots, oldFmt.args().keySet()))
                errs.add("Command shadows argument [cmd=" + cmd + ", arg=" + root + ']');

            for (String child : addedNames.getOrDefault(cmd, Set.of())) {
                boolean option = !Character.isDigit(child.charAt(0)) && oldFmt.args().containsKey(child);

                if (option)
                    errs.add("Subcommand shadows argument [cmd=" + cmd + ", arg=" + child + ']');
                else {
                    String arg = oldFmt.positionalArgument(child);

                    if (arg != null)
                        errs.add("Review possible subcommand collision [cmd=" + cmd + ", arg=" + arg + ", subcommand=" + child + ']');
                }
            }
        }
    }

    /** @return Immediate child names by parent path, including the root. */
    private static Map<String, Set<String>> childNamesByParent(Set<String> paths) {
        Map<String, Set<String>> res = new HashMap<>();

        for (String path : paths) {
            String parent = "";

            for (String name : path.split(" ")) {
                res.computeIfAbsent(parent, k -> new TreeSet<>()).add(name);

                parent = parent.isEmpty() ? name : parent + ' ' + name;
            }
        }

        return res;
    }
}
