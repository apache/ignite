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
import java.lang.reflect.AnnotatedElement;
import java.lang.reflect.Constructor;
import java.lang.reflect.Executable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.NestingKind;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.ArrayType;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.Elements;
import javax.lang.model.util.Types;
import javax.tools.JavaCompiler;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;
import com.sun.source.util.JavacTask;

/**
 * Ignite source tree built by describe.sh: resolves the Maven reactor and BOM via {@link MavenTree}, provides the javac
 * bytecode model of compiled classes without loading or initializing them in the JVM, and maps declarations to their
 * source locations via {@link SourceIndex}.
 */
public class BuiltTree implements AutoCloseable {
    /** Maven reactor and POM metadata of the tree. */
    private final MavenTree maven;

    /** Class directories of the BOM modules compiled in this tree. */
    private final List<Path> bomClassDirs = new ArrayList<>();

    /** Resolved {@code sourceDirectory} of the module that compiled each binary class name in the tree. */
    private final Map<String, Path> classSourceDirs = new LinkedHashMap<>();

    /** Source file AST index. */
    private final SourceIndex sources;

    /** File manager backing {@link #javac}. */
    private final StandardJavaFileManager fileManager;

    /** Javac model task configured with the compiled classes and dependencies of the tree. */
    private final JavacTask javac;

    /** @param root Tree root. */
    public BuiltTree(Path root) throws IOException {
        Path realRoot = root.toRealPath();

        this.maven = new MavenTree(realRoot);

        List<Path> allClassDirs = new ArrayList<>();
        Set<Path> modulesWithClasses = new HashSet<>();

        for (MavenTree.Module module : maven.modules()) {
            if (Files.isDirectory(module.classesDir())) {
                allClassDirs.add(module.classesDir());

                ScannedClasses scanned = scanClasses(module.classesDir());

                if (scanned.hasClassFiles())
                    modulesWithClasses.add(module.dir());

                for (String name : scanned.binaryNames())
                    classSourceDirs.put(name, module.sourceDir());
            }
        }

        for (MavenTree.Module module : maven.bomModules()) {
            if (modulesWithClasses.contains(module.dir()))
                bomClassDirs.add(module.classesDir());
            else if (hasJavaSources(module.sourceDir())) {
                throw new IllegalStateException("BOM module " + module.artifactId()
                    + " (" + realRoot.relativize(module.dir()) + ") has Java sources in "
                    + realRoot.relativize(module.sourceDir()) + " but no compiled .class files in "
                    + realRoot.relativize(module.classesDir()));
            }
        }

        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();

        if (compiler == null)
            throw new IllegalStateException("System JavaCompiler not available; run with a full JDK");

        String cp = joinClasspath(allClassDirs);

        this.fileManager = compiler.getStandardFileManager(null, null, StandardCharsets.UTF_8);

        try {
            this.sources = new SourceIndex(realRoot, compiler, fileManager, cp);
            this.javac = createJavacTask(compiler, fileManager, cp);
        }
        catch (RuntimeException | Error e) {
            fileManager.close();

            throw e;
        }
    }

    /** @return {@code True} if {@code srcDir} contains at least one {@code .java} source file. */
    private static boolean hasJavaSources(Path srcDir) throws IOException {
        if (!Files.isDirectory(srcDir))
            return false;

        try (Stream<Path> files = Files.walk(srcDir)) {
            return files.anyMatch(p -> p.toString().endsWith(".java"));
        }
    }

    /** Result of scanning a module's compiled output directory. */
    private record ScannedClasses(boolean hasClassFiles, List<String> binaryNames) {}

    /** @return Whether {@code classesDir} has any {@code .class} file, plus sorted binary type names. */
    private static ScannedClasses scanClasses(Path classesDir) throws IOException {
        List<String> res = new ArrayList<>();
        boolean sawClassFile = false;

        try (Stream<Path> files = Files.walk(classesDir)) {
            for (Path f : (Iterable<Path>)files.filter(p -> p.toString().endsWith(".class")).sorted()::iterator) {
                sawClassFile = true;

                String rel = classesDir.relativize(f).toString();
                String name = rel.substring(0, rel.length() - ".class".length()).replace(File.separatorChar, '.');

                if (!name.endsWith("module-info") && !name.endsWith("package-info"))
                    res.add(name);
            }
        }

        return new ScannedClasses(sawClassFile, res);
    }

    /** @return Sorted binary class names in {@code classesDir}, excluding {@code module-info} and {@code package-info}. */
    private static List<String> listBinaryNames(Path classesDir) throws IOException {
        return scanClasses(classesDir).binaryNames();
    }

    /** Joins compiled module class directories with the current JVM class path. */
    private static String joinClasspath(List<Path> classDirs) {
        String treeCp = classDirs.stream().map(Path::toString).collect(Collectors.joining(File.pathSeparator));
        String jvmCp = System.getProperty("java.class.path", "");

        return treeCp.isEmpty() ? jvmCp : jvmCp.isEmpty() ? treeCp : treeCp + File.pathSeparator + jvmCp;
    }

    /** Creates a javac task backed by {@code cp}. */
    private static JavacTask createJavacTask(JavaCompiler compiler, StandardJavaFileManager fm, String cp) {
        JavacTask task = (JavacTask)compiler.getTask(
            null, fm, null, List.of("-proc:only", "-cp", cp), List.of("java.lang.Object"), null
        );

        task.getElements().getTypeElement("java.lang.Object");

        return task;
    }

    /** {@inheritDoc} */
    @Override public void close() throws IOException {
        fileManager.close();
    }

    /** @return Javac {@link Elements} model reading compiled classes without loading or initializing them. */
    public Elements elements() {
        return javac.getElements();
    }

    /** @return Javac {@link Types} utility for the compiled classes of the tree. */
    public Types types() {
        return javac.getTypes();
    }

    /** @return {@code True} if {@code type} was compiled from a module of this Ignite source tree. */
    public boolean treeType(TypeElement type) {
        return classSourceDirs.containsKey(elements().getBinaryName(type).toString());
    }

    /** @return {@code True} if the javadoc build publishes {@code pkg}. */
    public boolean publicPackage(String pkg) {
        return maven.publicPackage(pkg);
    }

    /**
     * @return Top-level and member types of the BOM modules, discovered strictly by JLS {@link NestingKind} metadata
     *      without loading or initializing classes in the JVM.
     * @throws IllegalStateException If a top-level class cannot be read by javac, naming the class.
     */
    public List<TypeElement> bomTypes() throws IOException {
        Elements elements = elements();
        Set<String> visited = new HashSet<>();
        List<TypeElement> res = new ArrayList<>();

        for (Path dir : bomClassDirs) {
            for (String bin : listBinaryNames(dir)) {
                if (visited.contains(bin))
                    continue;

                TypeElement te = elements.getTypeElement(bin);

                if (te == null) {
                    if (!bin.contains("$"))
                        throw new IllegalStateException("Failed to read class " + bin);

                    continue;
                }

                if (te.getNestingKind() == NestingKind.TOP_LEVEL)
                    collectEnclosedTypes(te, elements, visited, res);
            }
        }

        return res;
    }

    /** Adds {@code type} and its member types to {@code out}, tracking visited binary names. */
    private static void collectEnclosedTypes(
        TypeElement type,
        Elements elements,
        Set<String> visited,
        List<TypeElement> out
    ) {
        if (!visited.add(elements.getBinaryName(type).toString()))
            return;

        out.add(type);

        for (Element enc : type.getEnclosedElements()) {
            if (enc instanceof TypeElement)
                collectEnclosedTypes((TypeElement)enc, elements, visited, out);
        }
    }

    /**
     * @param decl Javac model type, field, enum constant, method or constructor.
     * @return Source file and line of the declaration, or an empty string if the class has no source in the tree.
     */
    public String where(Element decl) throws IOException {
        return locate(decl, false);
    }

    /**
     * @param decl Javac model type, field, enum constant, method or constructor.
     * @return Source file and line of the {@code @Deprecated} annotation of a declaration, the file alone if ambiguous,
     *      or an empty string if the class has no source in the tree.
     */
    public String deprecationWhere(Element decl) throws IOException {
        return locate(decl, true);
    }

    /**
     * @param decl Reflective class, field, method or constructor.
     * @return Source file and line of the declaration, or an empty string if the class has no source in the tree.
     */
    public String where(AnnotatedElement decl) throws IOException {
        return locate(decl, false);
    }

    /**
     * @param decl Reflective class, field, method or constructor.
     * @return Source file and line of the {@code @Deprecated} annotation of a declaration, the file alone if ambiguous,
     *      or an empty string if the class has no source in the tree.
     */
    public String deprecationWhere(AnnotatedElement decl) throws IOException {
        return locate(decl, true);
    }

    /** Resolves a javac {@link Element} in {@link #sources}. */
    private String locate(Element decl, boolean deprecation) throws IOException {
        Elements elements = elements();
        Types types = types();
        TypeElement cls = decl instanceof TypeElement ? (TypeElement)decl : (TypeElement)decl.getEnclosingElement();
        TypeElement top = cls;

        while (top.getEnclosingElement() instanceof TypeElement)
            top = (TypeElement)top.getEnclosingElement();

        String member = decl instanceof TypeElement ? ""
            : decl.getKind() == ElementKind.CONSTRUCTOR ? cls.getSimpleName().toString()
            : decl.getSimpleName().toString();
        List<String> params = !(decl instanceof ExecutableElement) ? null
            : ((ExecutableElement)decl).getParameters().stream()
                .map(p -> canonicalErasedName(types.erasure(p.asType())))
                .collect(Collectors.toList());

        return sources.where(
            classSourceDirs.get(elements.getBinaryName(cls).toString()),
            elements.getBinaryName(top).toString(),
            classPath(cls),
            member,
            params,
            deprecation
        );
    }

    /** Resolves a reflective {@link AnnotatedElement} in {@link #sources}. */
    private String locate(AnnotatedElement decl, boolean deprecation) throws IOException {
        Class<?> cls = decl instanceof Class ? (Class<?>)decl : ((java.lang.reflect.Member)decl).getDeclaringClass();
        Class<?> top = cls;

        while (top.getDeclaringClass() != null)
            top = top.getDeclaringClass();

        String member = decl instanceof Class ? ""
            : decl instanceof Constructor ? cls.getSimpleName()
            : ((java.lang.reflect.Member)decl).getName();
        List<String> params = null;

        if (decl instanceof Executable) {
            Class<?>[] raw = ((Executable)decl).getParameterTypes();
            int start = decl instanceof Constructor && cls.getDeclaringClass() != null
                && !java.lang.reflect.Modifier.isStatic(cls.getModifiers()) ? 1 : 0;

            params = new ArrayList<>(raw.length - start);

            for (int i = start; i < raw.length; i++)
                params.add(raw[i].getCanonicalName());
        }

        return sources.where(classSourceDirs.get(cls.getName()), top.getName(), classPath(cls), member, params, deprecation);
    }

    /** @return Canonical qualified name with array brackets of an erased {@link TypeMirror}. */
    static String canonicalErasedName(TypeMirror erased) {
        if (erased.getKind().isPrimitive())
            return erased.getKind().name().toLowerCase(Locale.ROOT);

        if (erased instanceof ArrayType)
            return canonicalErasedName(((ArrayType)erased).getComponentType()) + "[]";

        if (erased instanceof DeclaredType)
            return ((TypeElement)((DeclaredType)erased).asElement()).getQualifiedName().toString();

        return erased.toString();
    }

    /** @return Name of a type element within its source file, such as {@code Outer.Inner}. */
    private static String classPath(TypeElement cls) {
        Element enc = cls.getEnclosingElement();

        return enc instanceof TypeElement ? classPath((TypeElement)enc) + '.' + cls.getSimpleName()
            : cls.getSimpleName().toString();
    }

    /** @return Name of a class within its source file, such as {@code Outer.Inner}. */
    private static String classPath(Class<?> cls) {
        return cls.getDeclaringClass() == null ? cls.getSimpleName()
            : classPath(cls.getDeclaringClass()) + '.' + cls.getSimpleName();
    }
}
