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

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.CodeSource;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Ignite source tree built by describe.sh, whose classes are on the class path of the check. */
public class BuiltTree {
    /** Maven directory of the compiled classes of a module. */
    private static final Path CLASSES = Path.of("target", "classes");

    /** Maven directory of the sources of a module. */
    private static final Path SOURCES = Path.of("src", "main", "java");

    /** Tree root. */
    private final Path root;

    /** @param root Tree root. */
    public BuiltTree(Path root) throws IOException {
        this.root = root.toRealPath();
    }

    /**
     * @return Source file and line of a constant: the first assignment to its name in the source file of its class. The file
     *      alone if the file has no such assignment, or an empty string if the class was not compiled from the sources of the
     *      tree.
     */
    public String where(Field constant) throws IOException, URISyntaxException {
        Path src = source(constant.getDeclaringClass());

        if (src == null)
            return "";

        String file = root.relativize(src).toString();
        String text = Files.readString(src);
        Matcher m = Pattern.compile("\\b" + Pattern.quote(constant.getName()) + "\\s*=(?!=)").matcher(text);

        return m.find() ? file + ':' + text.substring(0, m.start()).split("\n", -1).length : file;
    }

    /**
     * @return Source file of the top-level class that contains {@code cls}, in the module whose compiled classes the class was
     *      loaded from, or {@code null}.
     */
    private Path source(Class<?> cls) throws IOException, URISyntaxException {
        Class<?> top = cls;

        while (top.getDeclaringClass() != null)
            top = top.getDeclaringClass();

        CodeSource code = top.getProtectionDomain().getCodeSource();

        if (code == null)
            return null;

        Path classes = Path.of(code.getLocation().toURI()).toRealPath();

        if (!classes.startsWith(root) || !classes.endsWith(CLASSES))
            return null;

        Path src = classes.getParent().resolveSibling(SOURCES).resolve(top.getName().replace('.', '/') + ".java");

        return Files.isRegularFile(src) ? src : null;
    }
}
