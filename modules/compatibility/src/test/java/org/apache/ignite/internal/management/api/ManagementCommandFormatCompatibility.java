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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import com.google.common.collect.Sets;
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.readSnapshot;

/** Checks whether the current command declarations accept the old format. */
public final class ManagementCommandFormatCompatibility {
    /** */
    private ManagementCommandFormatCompatibility() {
        // No-op.
    }

    /**
     * @param oldJson Baseline registry snapshot.
     * @param curJson Current registry snapshot.
     * @param allowedRemovals Command paths deliberately removed with their descendants since this baseline.
     * @param knownCollisions New roots already known to shadow positional values.
     * @return Incompatible changes for scripts using the old registry.
     */
    public static List<String> compare(
        String oldJson,
        String curJson,
        Set<String> allowedRemovals,
        Set<String> knownCollisions
    ) throws IOException {
        Map<String, ManagementCommandFormat> oldCmds = readSnapshot(oldJson);
        Map<String, ManagementCommandFormat> curCmds = readSnapshot(curJson);
        Map<String, Set<String>> oldNames = commandNames(oldCmds.keySet());
        Map<String, Set<String>> added = commandNames(curCmds.keySet());

        added.forEach((parent, names) -> names.removeAll(oldNames.getOrDefault(parent, Set.of())));

        List<String> errs = new ArrayList<>();
        Map<String, String> rootCollisions = new LinkedHashMap<>();

        oldCmds.forEach((name, old) -> {
            ManagementCommandFormat cur = curCmds.get(name);

            if (cur == null) {
                if (allowedRemovals.stream().noneMatch(path -> name.equals(path) || name.startsWith(path + ' ')))
                    errs.add("Command removed [cmd=" + name + ']');

                return;
            }

            compareArguments(name, old, cur, errs);

            // Command lookup scans even before the intended command. Prefer a named option as the example for each root.
            for (String root : added.getOrDefault("", Set.of())) {
                if (old.args().containsKey(root))
                    rootCollisions.put(root, "Command shadows argument [cmd=" + name + ", arg=" + root + ']');
                else if (!knownCollisions.contains(root) && !rootCollisions.containsKey(root)) {
                    String arg = old.positionalArgument(root);

                    if (arg != null)
                        rootCollisions.put(root, "Command shadows positional argument [cmd=" + name + ", arg=" + arg +
                            ", command=" + root + ']');
                }
            }

            for (String child : added.getOrDefault(name, Set.of())) {
                boolean option = !Character.isDigit(child.charAt(0)) && old.args().containsKey(child);

                if (option || old.acceptsPositional(0, child))
                    errs.add("Subcommand shadows argument [cmd=" + name + ", arg=" + child + ']');
            }
        });

        errs.addAll(rootCollisions.values());

        return errs;
    }

    /** Index immediate children by parent path, including non-executable registries and the root. */
    private static Map<String, Set<String>> commandNames(Set<String> paths) {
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

    /** Compare one executable path, including the constraints on combinations of its arguments. */
    private static void compareArguments(String cmd, ManagementCommandFormat old, ManagementCommandFormat cur, List<String> errs) {
        if (!old.experimental() && cur.experimental())
            errs.add("Command became experimental [cmd=" + cmd + ']');

        for (String option : Sets.difference(cur.args().keySet(), old.args().keySet())) {
            if (Character.isDigit(option.charAt(0)))
                continue;

            String arg = old.positionalArgument(option);

            if (arg != null)
                errs.add("Option shadows positional argument [cmd=" + cmd + ", arg=" + arg + ", option=" + option + ']');
        }

        for (int i = 0; i < old.positional().size(); i++) {
            String name = old.positional().get(i);
            int idx = cur.positional().indexOf(name);

            if (idx >= 0 && idx != i)
                errs.add("Positional argument moved [cmd=" + cmd + ", arg=" + name + ", old=" + i + ", cur=" + idx + ']');
        }

        old.args().forEach((name, type) -> {
            ArgumentType curType = cur.args().get(name);
            String arg = Character.isDigit(name.charAt(0)) ? old.positional().get(Integer.parseInt(name)) : name;

            if (curType == null)
                errs.add("Argument removed [cmd=" + cmd + ", arg=" + arg + ']');
            else if (!curType.accepts(type))
                errs.add("Argument type changed [cmd=" + cmd + ", arg=" + arg + ", old=" + type + ", cur=" + curType + ']');
            else if (old.defaults().containsKey(name) && cur.defaults().containsKey(name)
                && !Objects.equals(old.defaults().get(name), cur.defaults().get(name)))
                errs.add("Review changed group default [cmd=" + cmd + ", arg=" + arg + ']');
        });

        // A mandatory standalone argument is a singleton group. Adding alternatives preserves old invocations.
        for (Set<String> grp : cur.required()) {
            if (old.required().stream().noneMatch(grp::containsAll)) {
                String reason = Collections.disjoint(grp, cur.defaults().keySet())
                    ? "Mandatory argument added"
                    : "Required group tightened";

                errs.add(reason + " [cmd=" + cmd + ", args=" + new TreeSet<>(grp) + ']');
            }
        }

        // Groups are disjoint, so all previously available members must already have been exclusive together.
        for (Set<String> grp : cur.onlyOneOf()) {
            Set<String> existing = Sets.intersection(grp, old.args().keySet());

            if (existing.size() > 1 && old.onlyOneOf().stream().noneMatch(prev -> prev.containsAll(existing)))
                errs.add("Arguments became mutually exclusive [cmd=" + cmd + ", args=" + new TreeSet<>(existing) + ']');
        }
    }
}
