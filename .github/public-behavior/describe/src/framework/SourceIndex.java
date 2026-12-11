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

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.lang.model.element.Element;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.Types;
import javax.tools.JavaCompiler;
import javax.tools.StandardJavaFileManager;
import com.sun.source.tree.AnnotatedTypeTree;
import com.sun.source.tree.AnnotationTree;
import com.sun.source.tree.ArrayTypeTree;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.tree.ImportTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.ModifiersTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.TypeParameterTree;
import com.sun.source.tree.VariableTree;
import com.sun.source.util.JavacTask;
import com.sun.source.util.SourcePositions;
import com.sun.source.util.TreePath;
import com.sun.source.util.Trees;

/**
 * Finds where classes of the tree and their members are declared in the source directory of their Maven module. Declaration
 * identifier lines are located lexically outside comments and literals, while overload parameter types and {@code @Deprecated}
 * bindings are attributed by {@code javac} itself ({@link JavacTask#analyze()} and {@link Trees}).
 */
class SourceIndex {
    /** Tree root. */
    private final Path root;

    /** System javac compiler. */
    private final JavaCompiler compiler;

    /** Shared file manager owned and closed by {@link BuiltTree}. */
    private final StandardJavaFileManager fileManager;

    /** Compiled tree and dependency class path for {@link JavacTask#analyze()}. */
    private final String classpath;

    /** Source file of each {@code sourceDir + ":" + topBinaryName} resolved so far ({@code null} if generated or absent). */
    private final Map<String, Path> topSources = new HashMap<>();

    /** Package directories whose {@code .java} files have already been scanned for auxiliary top-level classes. */
    private final Set<Path> scannedPackages = new HashSet<>();

    /** Declarations of source files parsed or analyzed so far. */
    private final Map<Path, ParsedFile> parsed = new HashMap<>();

    /**
     * @param root Real path of the tree root.
     * @param compiler System javac compiler.
     * @param fileManager Shared file manager closed by {@link BuiltTree}.
     * @param classpath Compiled reactor and dependency class path.
     */
    SourceIndex(Path root, JavaCompiler compiler, StandardJavaFileManager fileManager, String classpath) {
        this.root = root;
        this.compiler = compiler;
        this.fileManager = fileManager;
        this.classpath = classpath;
    }

    /**
     * @param sourceDir Resolved Java source root of the module that compiled the class, or {@code null} if external.
     * @param topBinaryName Binary name of the top-level class enclosing the declaration.
     * @param clsPath Simple name path of the declaring class within its source file, such as {@code Outer.Inner}.
     * @param member Member name, {@code ""} for the class itself, or the simple class name for a constructor.
     * @param erasedParamCanonicalNames Canonical erased parameter types of an executable, or {@code null} for a type or field.
     * @param deprecation Whether to point at the {@code @Deprecated} annotation of the declaration.
     * @return Relative file and line of the declaration or its {@code @Deprecated} annotation, the file alone if ambiguous,
     *      or an empty string if the class has no source under {@code sourceDir}.
     */
    String where(
        Path sourceDir,
        String topBinaryName,
        String clsPath,
        String member,
        List<String> erasedParamCanonicalNames,
        boolean deprecation
    ) throws IOException {
        Path src = source(sourceDir, topBinaryName);

        if (src == null)
            return "";

        String file = root.relativize(src).toString();
        ParsedFile pf = parsed.computeIfAbsent(src, s -> parseOrAnalyze(s, false));
        Map<String, List<Decl>> members = pf.classes.get(clsPath);

        if (members == null)
            return file;

        int wantArity = erasedParamCanonicalNames == null ? -1 : erasedParamCanonicalNames.size();
        long sameArity = members.getOrDefault(member, List.of()).stream().filter(d -> d.arity == wantArity).count();

        if (!pf.analyzed && (sameArity > 1
            || (sameArity == 1 && "valueOf".equals(member) && wantArity == 1)
            || (deprecation && pf.mayShadowDeprecated))) {
            pf = parseOrAnalyze(src, true);
            parsed.put(src, pf);
            members = pf.classes.get(clsPath);
        }

        List<Decl> matches = new ArrayList<>();

        for (Decl d : members.getOrDefault(member, List.of())) {
            if (d.arity != wantArity)
                continue;

            if (deprecation && d.deprecationLine <= 0)
                continue;

            if (pf.analyzed && erasedParamCanonicalNames != null && !Objects.equals(d.erasedParams, erasedParamCanonicalNames))
                continue;

            matches.add(d);
        }

        if (matches.size() == 1)
            return file + ':' + (deprecation ? matches.get(0).deprecationLine : matches.get(0).line);

        return deprecation ? file : file + ':' + members.get("").get(0).line;
    }

    /** @return Source file declaring {@code topBinaryName} under {@code sourceDir}, or {@code null} if external or generated. */
    private Path source(Path sourceDir, String topBinaryName) throws IOException {
        if (sourceDir == null || !Files.isDirectory(sourceDir))
            return null;

        String cacheKey = sourceDir + ":" + topBinaryName;

        if (topSources.containsKey(cacheKey))
            return topSources.get(cacheKey);

        int dot = topBinaryName.lastIndexOf('.');
        String pkgPrefix = dot < 0 ? "" : topBinaryName.substring(0, dot + 1);
        String topSimple = dot < 0 ? topBinaryName : topBinaryName.substring(dot + 1);
        Path direct = sourceDir.resolve(topBinaryName.replace('.', File.separatorChar) + ".java");

        if (Files.isRegularFile(direct) && parsed.computeIfAbsent(direct, s -> parseOrAnalyze(s, false)).classes.containsKey(topSimple)) {
            topSources.put(cacheKey, direct);

            return direct;
        }

        Path pkgDir = dot < 0 ? sourceDir : sourceDir.resolve(topBinaryName.substring(0, dot).replace('.', File.separatorChar));

        if (Files.isDirectory(pkgDir) && scannedPackages.add(pkgDir)) {
            try (Stream<Path> files = Files.list(pkgDir)) {
                for (Path f : (Iterable<Path>)files.filter(p -> p.toString().endsWith(".java")).sorted()::iterator) {
                    for (String cls : parsed.computeIfAbsent(f, s -> parseOrAnalyze(s, false)).classes.keySet()) {
                        if (!cls.contains("."))
                            topSources.putIfAbsent(sourceDir + ":" + pkgPrefix + cls, f);
                    }
                }
            }
        }

        topSources.putIfAbsent(cacheKey, null);

        return topSources.get(cacheKey);
    }

    /** Parses {@code src} and, when {@code analyze} is {@code true}, runs {@link JavacTask#analyze()} to attribute types. */
    private ParsedFile parseOrAnalyze(Path src, boolean analyze) {
        try {
            List<String> opts = analyze ? List.of("-proc:none", "-nowarn", "-cp", classpath) : List.of("-proc:none");
            JavacTask task = (JavacTask)compiler.getTask(null, fileManager, d -> {}, opts, null, fileManager.getJavaFileObjects(src));
            CompilationUnitTree cu = task.parse().iterator().next();

            if (analyze)
                task.analyze();

            Trees trees = Trees.instance(task);
            Types types = analyze ? task.getTypes() : null;
            String text = cu.getSourceFile().getCharContent(true).toString();
            SourcePositions pos = trees.getSourcePositions();
            TreePath cuPath = new TreePath(cu);
            Map<String, Map<String, List<Decl>>> classes = new HashMap<>();

            for (Tree t : cu.getTypeDecls()) {
                if (t instanceof ClassTree)
                    indexClass(cu, text, pos, analyze ? trees : null, types, new TreePath(cuPath, t), (ClassTree)t, "", classes);
            }

            boolean mayShadow = !analyze && mayShadowDeprecated(src, cu, classes.keySet());

            return new ParsedFile(classes, mayShadow, analyze);
        }
        catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** @return {@code True} if {@code @Deprecated} in {@code cu} could resolve to anything other than {@code java.lang.Deprecated}. */
    private static boolean mayShadowDeprecated(Path src, CompilationUnitTree cu, Set<String> inFilePaths) {
        if (Files.isRegularFile(src.resolveSibling("Deprecated.java")))
            return true;

        for (ImportTree imp : cu.getImports()) {
            String qn = imp.getQualifiedIdentifier().toString();

            if (qn.endsWith(".Deprecated") && !"java.lang.Deprecated".equals(qn))
                return true;
        }

        for (String p : inFilePaths) {
            if ("Deprecated".equals(p) || p.endsWith(".Deprecated"))
                return true;
        }

        return false;
    }

    /** Indexes a class and its nested classes, attaching compiler-erased parameter types when {@code trees} is non-null. */
    private static void indexClass(
        CompilationUnitTree cu,
        String text,
        SourcePositions pos,
        Trees trees,
        Types types,
        TreePath clsPathNode,
        ClassTree cls,
        String outer,
        Map<String, Map<String, List<Decl>>> res
    ) {
        String name = cls.getSimpleName().toString();
        String path = outer.isEmpty() ? name : outer + '.' + name;
        Map<String, List<Decl>> members = res.computeIfAbsent(path, k -> new HashMap<>());

        members.computeIfAbsent("", k -> new ArrayList<>())
            .add(decl(cu, text, pos, trees, clsPathNode, cls.getModifiers(), null, List.of(), name, -1, null));

        Set<String> explicitZeroArgMethods = new HashSet<>();

        if (cls.getKind() == Tree.Kind.RECORD) {
            for (Tree t : cls.getMembers()) {
                if (t instanceof MethodTree && pos.getEndPosition(cu, t) >= 0) {
                    MethodTree m = (MethodTree)t;

                    if (m.getParameters().isEmpty() && !m.getName().contentEquals("<init>"))
                        explicitZeroArgMethods.add(m.getName().toString());
                }
            }
        }

        for (Tree t : cls.getMembers()) {
            if (pos.getStartPosition(cu, t) < 0 || pos.getEndPosition(cu, t) < 0)
                continue;

            TreePath memberPath = new TreePath(clsPathNode, t);

            if (t instanceof ClassTree)
                indexClass(cu, text, pos, trees, types, memberPath, (ClassTree)t, path, res);
            else if (t instanceof MethodTree) {
                MethodTree m = (MethodTree)t;
                String member = m.getName().contentEquals("<init>") ? name : m.getName().toString();
                List<String> erased = null;

                if (trees != null) {
                    Element el = trees.getElement(memberPath);

                    if (el instanceof ExecutableElement) {
                        erased = ((ExecutableElement)el).getParameters().stream()
                            .map(p -> BuiltTree.canonicalErasedName(types.erasure(p.asType())))
                            .collect(Collectors.toList());
                    }
                }

                members.computeIfAbsent(member, k -> new ArrayList<>())
                    .add(decl(cu, text, pos, trees, memberPath, m.getModifiers(), m.getReturnType(),
                        m.getTypeParameters(), member, m.getParameters().size(), erased));
            }
            else if (t instanceof VariableTree) {
                VariableTree f = (VariableTree)t;
                String member = f.getName().toString();
                Decl varDecl = decl(cu, text, pos, trees, memberPath, f.getModifiers(), f.getType(), List.of(), member, -1, null);

                members.computeIfAbsent(member, k -> new ArrayList<>()).add(varDecl);

                if (cls.getKind() == Tree.Kind.RECORD
                    && !f.getModifiers().getFlags().contains(Modifier.STATIC)
                    && !explicitZeroArgMethods.contains(member)) {
                    members.get(member).add(new Decl(0, varDecl.line, varDecl.deprecationLine, trees != null ? List.of() : null));
                }
            }
        }
    }

    /** @return Declaration whose line is that of its identifier token outside comments, literals and annotations. */
    private static Decl decl(
        CompilationUnitTree cu,
        String text,
        SourcePositions pos,
        Trees trees,
        TreePath declPath,
        ModifiersTree mods,
        Tree type,
        List<? extends TypeParameterTree> typeParams,
        String name,
        int arity,
        List<String> erasedParams
    ) {
        long start = pos.getStartPosition(cu, declPath.getLeaf());
        long end = pos.getEndPosition(cu, declPath.getLeaf());
        long from = Math.max(start, pos.getEndPosition(cu, mods));

        if (!typeParams.isEmpty())
            from = Math.max(from, pos.getEndPosition(cu, typeParams.get(typeParams.size() - 1)));

        if (type != null)
            from = Math.max(from, pos.getEndPosition(cu, nonArrayBaseType(type)));

        int found = findIdentifier(text, (int)from, (int)Math.min(end, text.length()), name);
        long line = cu.getLineMap().getLineNumber(found >= 0 ? found : start);
        long depLine = -1;
        TreePath modsPath = trees == null ? null : new TreePath(declPath, mods);

        for (AnnotationTree a : mods.getAnnotations()) {
            boolean match = trees != null
                ? isDeprecatedMirror(trees.getTypeMirror(new TreePath(modsPath, a)))
                : isDeprecatedSyntax(a.getAnnotationType().toString());

            if (match) {
                depLine = cu.getLineMap().getLineNumber(pos.getStartPosition(cu, a));

                break;
            }
        }

        return new Decl(arity, line, depLine, erasedParams);
    }

    /** @return {@code True} if {@code mirror} is {@code java.lang.Deprecated}. */
    private static boolean isDeprecatedMirror(TypeMirror mirror) {
        return mirror instanceof DeclaredType
            && ((TypeElement)((DeclaredType)mirror).asElement()).getQualifiedName().contentEquals("java.lang.Deprecated");
    }

    /** @return {@code True} if unattributed annotation type syntax names {@code Deprecated} or {@code java.lang.Deprecated}. */
    private static boolean isDeprecatedSyntax(String raw) {
        return "Deprecated".equals(raw) || "java.lang.Deprecated".equals(raw);
    }

    /** @return Underlying non-array element type so C-style declarations ({@code int foo() []}) do not skip past the name. */
    private static Tree nonArrayBaseType(Tree type) {
        Tree cur = type;

        while (cur instanceof ArrayTypeTree || cur instanceof AnnotatedTypeTree) {
            cur = cur instanceof ArrayTypeTree
                ? ((ArrayTypeTree)cur).getType()
                : ((AnnotatedTypeTree)cur).getUnderlyingType();
        }

        return cur;
    }

    /**
     * Lexically scans {@code text[from..end)} skipping comments, literals and annotations, and returns the offset of the
     * first Java identifier token equal to {@code target}, or {@code -1}.
     */
    private static int findIdentifier(String text, int from, int end, String target) {
        int i = Math.max(0, from);

        while (i < end) {
            int skipped = skipCommentOrLiteral(text, i, end);

            if (skipped > i) {
                i = skipped;

                continue;
            }

            char c = text.charAt(i);

            if (c == '@')
                i = skipAnnotation(text, i + 1, end);
            else if (Character.isJavaIdentifierStart(c)) {
                int tokStart = i++;

                while (i < end && Character.isJavaIdentifierPart(text.charAt(i)))
                    i++;

                if (i - tokStart == target.length() && text.regionMatches(tokStart, target, 0, target.length()))
                    return tokStart;
            }
            else
                i++;
        }

        return -1;
    }

    /** Advances past a comment, text block, string literal or char literal starting at {@code i}, or returns {@code i}. */
    private static int skipCommentOrLiteral(String text, int i, int end) {
        char c = text.charAt(i);

        if (c == '/' && i + 1 < end && text.charAt(i + 1) == '/') {
            int cur = i + 2;

            while (cur < end && text.charAt(cur) != '\n')
                cur++;

            return cur;
        }

        if (c == '/' && i + 1 < end && text.charAt(i + 1) == '*') {
            int cur = i + 2;

            while (cur + 1 < end && !(text.charAt(cur) == '*' && text.charAt(cur + 1) == '/'))
                cur++;

            return Math.min(end, cur + 2);
        }

        if (c == '"' && i + 2 < end && text.charAt(i + 1) == '"' && text.charAt(i + 2) == '"') {
            int cur = i + 3;

            while (cur < end) {
                if (text.charAt(cur) == '\\') {
                    cur += 2;

                    continue;
                }

                if (cur + 2 < end && text.charAt(cur) == '"' && text.charAt(cur + 1) == '"' && text.charAt(cur + 2) == '"')
                    return cur + 3;

                cur++;
            }

            return end;
        }

        if (c == '"' || c == '\'') {
            int cur = i + 1;

            while (cur < end && text.charAt(cur) != c) {
                if (text.charAt(cur) == '\\')
                    cur++;

                cur++;
            }

            return Math.min(end, cur + 1);
        }

        return i;
    }

    /** Skips whitespace and comments starting at {@code i}. */
    private static int skipWhitespaceAndComments(String text, int i, int end) {
        int cur = i;

        while (cur < end) {
            if (Character.isWhitespace(text.charAt(cur))) {
                cur++;

                continue;
            }

            if (text.charAt(cur) == '/' && cur + 1 < end && (text.charAt(cur + 1) == '/' || text.charAt(cur + 1) == '*')) {
                cur = skipCommentOrLiteral(text, cur, end);

                continue;
            }

            break;
        }

        return cur;
    }

    /** Skips an annotation's qualified name and optional parenthesized argument list starting after {@code @}. */
    private static int skipAnnotation(String text, int i, int end) {
        int cur = skipWhitespaceAndComments(text, i, end);

        if (cur >= end || !Character.isJavaIdentifierStart(text.charAt(cur)))
            return cur;

        while (cur < end && Character.isJavaIdentifierPart(text.charAt(cur)))
            cur++;

        while (true) {
            int dot = skipWhitespaceAndComments(text, cur, end);

            if (dot >= end || text.charAt(dot) != '.')
                break;

            int seg = skipWhitespaceAndComments(text, dot + 1, end);

            if (seg >= end || !Character.isJavaIdentifierStart(text.charAt(seg)))
                break;

            cur = seg + 1;

            while (cur < end && Character.isJavaIdentifierPart(text.charAt(cur)))
                cur++;
        }

        int open = skipWhitespaceAndComments(text, cur, end);

        if (open < end && text.charAt(open) == '(') {
            int depth = 1;
            cur = open + 1;

            while (cur < end && depth > 0) {
                int skipped = skipCommentOrLiteral(text, cur, end);

                if (skipped > cur) {
                    cur = skipped;

                    continue;
                }

                char c = text.charAt(cur++);

                if (c == '(')
                    depth++;
                else if (c == ')')
                    depth--;
            }
        }

        return cur;
    }

    /** Indexed declarations of one source file. */
    private record ParsedFile(Map<String, Map<String, List<Decl>>> classes, boolean mayShadowDeprecated, boolean analyzed) {}

    /** Single declaration in a source file. */
    private record Decl(int arity, long line, long deprecationLine, List<String> erasedParams) {}
}
