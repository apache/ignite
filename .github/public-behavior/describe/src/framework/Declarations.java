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

package framework;

import java.io.PrintStream;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;

/**
 * Public declarations of a tree, printed in the format that README.md describes: one declaration per line with its area, key,
 * value, flags, location and deprecation, separated by tabs. Texts are written without losses: two declarations that differ in
 * any character stay different. A collector that knows that some whitespace does not matter normalizes it itself.
 */
public class Declarations {
    /** Printed lines of the declarations by area and key. */
    private final Map<String, String> decls = new TreeMap<>();

    /**
     * Adds a declaration. A key names one declaration of its area: when users see one of several declarations with the same
     * key, the collector adds that one.
     *
     * @param flags Flags separated by commas, or an empty string.
     * @param location Where the declaration is.
     * @param deprecation Where the annotation that deprecates the declaration is: its own, or that of the type that contains it.
     *      An empty string if the declaration is not deprecated. The hint of a removed deprecated declaration uses it.
     * @throws IllegalStateException If the area already has a declaration with the key.
     */
    public void add(String area, String key, String val, String flags, String location, String deprecation) {
        String k = escape(key);
        String line = String.join("\t", area, k, escape(val), flags, escape(location), escape(deprecation));

        if (decls.putIfAbsent(area + '\t' + k, line) != null)
            throw new IllegalStateException("Two declarations of " + area + " have the key " + k);
    }

    /** @return Flags of a declaration. */
    public static String flags(boolean deprecated, boolean experimental) {
        StringJoiner res = new StringJoiner(",");

        if (deprecated)
            res.add("deprecated");

        if (experimental)
            res.add("experimental");

        return res.toString();
    }

    /** Prints the declarations. */
    public void print(PrintStream out) {
        decls.values().forEach(out::println);
    }

    /**
     * @return Text on one line from which the original can be restored. A backslash, a control character and a space at either
     *      end are escaped, so the report shows them.
     */
    private static String escape(String s) {
        StringBuilder res = new StringBuilder();

        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);

            if (c == '\\')
                res.append("\\\\");
            else if (c == '\t')
                res.append("\\t");
            else if (c == '\n')
                res.append("\\n");
            else if (c == '\r')
                res.append("\\r");
            else if (c < ' ')
                res.append(String.format("\\u%04x", (int)c));
            else if (c == ' ' && (i == 0 || i == s.length() - 1))
                res.append("\\s");
            else
                res.append(c);
        }

        return res.toString();
    }
}
