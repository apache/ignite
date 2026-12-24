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

package org.apache.ignite.internal;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.io.Reader;
import java.io.Writer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import javax.annotation.processing.FilerException;
import javax.annotation.processing.ProcessingEnvironment;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.ElementFilter;
import javax.lang.model.util.Elements;
import javax.tools.Diagnostic;
import javax.tools.FileObject;
import javax.tools.JavaFileObject;
import javax.tools.StandardLocation;
import org.apache.ignite.internal.systemview.SystemViewRowAttributeWalkerProcessor;

/**
 * Base class for generators of Java companion classes of a message ({@link MessageSerializerGenerator},
 * {@link MessageMarshallerGenerator}, {@link MessageDeploymentGenerator}).
 */
public abstract class MessageCompanionGenerator implements MessageGenerator {
    /** Blank separator line in generated code. */
    public static final String EMPTY = "";

    /** Platform line separator used in generated code. */
    public static final String NL = System.lineSeparator();

    /** Single indentation unit. */
    public static final String TAB = "    ";

    /** Javadoc stub emitted on every generated {@code @Override} method. */
    public static final String METHOD_JAVADOC = "/** */";

    /** Javadoc block emitted on every generated class. */
    public static final String CLS_JAVADOC = "/**" + NL +
        " * This class is generated automatically." + NL +
        " *" + NL +
        " * @see " + MessageProcessor.class.getName() + NL +
        " */";

    /** */
    private static final String CACHE_ID_AWARE_CLS = "org.apache.ignite.plugin.extensions.communication.CacheIdAware";

    /** */
    protected final ProcessingEnvironment env;

    /** */
    protected final Set<String> imports = new TreeSet<>();

    /** */
    protected TypeElement type;

    /** Current indentation level. Set to the class-member level once in {@link #generate}; adjusted only by balanced shifts. */
    protected int indent;

    /** Dispatches cache-object-context resolution in both the marshaller and the deployment generators. */
    protected final TypeMirror cacheIdAwareType;

    /** */
    MessageCompanionGenerator(ProcessingEnvironment env) {
        this.env = env;

        cacheIdAwareType = type(CACHE_ID_AWARE_CLS);
    }

    /** */
    protected boolean isCacheIdAwareMessage(TypeElement te) {
        return assignableFrom(te.asType(), cacheIdAwareType);
    }

    /** Generates and writes the source file for {@code type}; skipped when {@link #shouldSkip} returns {@code true}. */
    @Override public final void generate(TypeElement type, List<VariableElement> fields) throws Exception {
        assert this.type == null : "Message" + typeSuffix() + " generator isn't stateless and is supposed to be single-use.";

        if (shouldSkip(type, fields))
            return;

        this.type = type;

        indent = 1;

        generateBody(fields);

        String clsName = type.getSimpleName() + typeSuffix();
        String fqnClsName = env.getElementUtils().getPackageOf(type) + "." + clsName;
        String code = buildClassCode(clsName);

        if (code == null)
            return;

        try {
            JavaFileObject file = env.getFiler().createSourceFile(fqnClsName);

            try (Writer writer = file.openWriter()) {
                writer.append(code);
                writer.flush();
            }
        }
        catch (FilerException e) {
            if (!identicalFileIsAlreadyGenerated(env, code, fqnClsName)) {
                env.getMessager().printMessage(Diagnostic.Kind.ERROR,
                    "Message" + typeSuffix() + " " + clsName + " is already generated. Try 'mvn clean install' to fix the issue.");

                throw e;
            }
        }
    }

    /** {@inheritDoc} */
    @Override public String name() {
        return typeSuffix().toLowerCase();
    }

    /** @return Class name suffix: {@code "Serializer"} or {@code "Marshaller"}. */
    protected abstract String typeSuffix();

    /** @return {@code true} if no file should be generated for this type; default is {@code false}. */
    protected boolean shouldSkip(TypeElement type, List<VariableElement> fields) {
        return false;
    }

    /** Populates internal state (method body lines etc.) from {@code fields}; called before {@link #buildClassCode}. */
    protected abstract void generateBody(List<VariableElement> fields) throws Exception;

    /** Generates and returns the complete source code for the generated class, or {@code null} to skip the class. */
    protected abstract String buildClassCode(String clsName) throws IOException;

    /** */
    public static void writeLicense(Writer writer) throws IOException {
        try (InputStream in = MessageCompanionGenerator.class.getClassLoader().getResourceAsStream("license.txt");
             BufferedReader reader = new BufferedReader(new InputStreamReader(in))) {

            PrintWriter out = new PrintWriter(writer);
            String line;

            while ((line = reader.readLine()) != null)
                out.println(line);
        }
    }

    /** Writes license, package, imports, javadoc, and class declaration; {@link #imports} must be populated before calling. */
    protected void writeClassHeader(Writer writer, String interfaceName, String clsName) throws IOException {
        writeLicense(writer);

        writer.write(NL);
        writer.write("package " + env.getElementUtils().getPackageOf(type) + ";" + NL + NL);

        for (String imp : imports)
            writer.write("import " + imp + ";" + NL);

        writer.write(NL);
        writer.write(CLS_JAVADOC);
        writer.write(NL);
        writer.write("public final class " + clsName + " implements " + interfaceName + "<" + simpleNameWithGeneric(type) + ">");
    }

    /** @return {@code format} formatted with {@code args}, prefixed with {@link #indent} tabs. */
    protected String indentedLine(String format, Object... args) {
        return TAB.repeat(indent) + String.format(format, args);
    }

    /** @return simple name of {@code te} with {@code <?, ?>} wildcard type arguments appended when parameterised. */
    protected String simpleNameWithGeneric(TypeElement te) {
        int paramsCnt = te.getTypeParameters().size();

        return paramsCnt == 0
            ? te.getSimpleName().toString()
            : te.getSimpleName() + "<" + String.join(", ", Collections.nCopies(paramsCnt, "?")) + ">";
    }

    /** */
    protected boolean assignableFrom(TypeMirror type, TypeMirror superType) {
        return superType != null && env.getTypeUtils().isAssignable(type, superType);
    }

    /** @return the {@link TypeMirror} for the fully-qualified {@code clazz}, or {@code null} if not on classpath. */
    protected TypeMirror type(String clazz) {
        Elements elementUtils = env.getElementUtils();
        TypeElement typeElement = elementUtils.getTypeElement(clazz);
        return typeElement != null ? typeElement.asType() : null;
    }

    /** */
    protected TypeMirror erasedType(TypeMirror type) {
        return env.getTypeUtils().erasure(type);
    }

    /** @return {@code "msg.<fieldName>"} accessor expression for {@code field}. */
    protected String fieldAccessor(VariableElement field) {
        return "msg." + field.getSimpleName().toString();
    }

    /** Returns fields of {@link #type} and all its superclasses, subclass-first; a subclass field shadows an inherited one. */
    protected Map<String, VariableElement> enclosedFields() {
        Map<String, VariableElement> result = new LinkedHashMap<>();

        SystemViewRowAttributeWalkerProcessor.superclasses(env, type).forEach(c -> {
            for (VariableElement f : ElementFilter.fieldsIn(c.getEnclosedElements()))
                result.putIfAbsent(f.getSimpleName().toString(), f);
        });

        return result;
    }

    /** Appends {@code block} to {@code body}, inserting a blank-line separator when {@code body} is non-empty. */
    protected static void appendBlock(List<String> body, List<String> block) {
        if (!body.isEmpty())
            body.add(EMPTY);

        body.addAll(block);
    }

    /**
     * Emits an {@code @Override public void <signature> throws IgniteCheckedException} method into {@code target}: a
     * leading blank separator, the {@link #METHOD_JAVADOC} stub, the signature line, and the indented body produced by
     * {@code bodyBuilder}.
     *
     * @return {@code true} if {@code bodyBuilder} produced any body lines, {@code false} for an empty method.
     */
    protected boolean emitMethod(List<String> target, String signature, Consumer<List<String>> bodyBuilder) {
        return emitMethod(target, "void", signature, bodyBuilder);
    }

    /**
     * Same as {@link #emitMethod(List, String, Consumer)}, but for a method that returns {@code retType}.
     *
     * @return {@code true} if {@code bodyBuilder} produced any body lines, {@code false} for an empty method.
     */
    protected boolean emitMethod(
        List<String> target,
        String retType,
        String signature,
        Consumer<List<String>> bodyBuilder
    ) {
        if (!target.isEmpty())
            target.add(EMPTY);

        target.add(indentedLine(METHOD_JAVADOC));
        target.add(indentedLine("@Override public " + retType + " " + signature + " throws IgniteCheckedException {"));

        indent++;

        List<String> body = new ArrayList<>();
        bodyBuilder.accept(body);
        target.addAll(body);

        indent--;

        target.add(indentedLine("}"));

        return !body.isEmpty();
    }

    /** @return {@code true} if a file with identical content is already generated (e.g. during incremental build). */
    public static boolean identicalFileIsAlreadyGenerated(ProcessingEnvironment env, String srcCode, String fqnClsName) {
        try {
            String fileName = fqnClsName.replace('.', '/') + ".java";
            FileObject prevFile = env.getFiler().getResource(StandardLocation.SOURCE_OUTPUT, "", fileName);

            String prevFileContent;
            try (Reader r = prevFile.openReader(true)) {
                prevFileContent = content(r);
            }

            if (prevFileContent.contentEquals(srcCode))
                return true;
        }
        catch (Exception ignoredAttemptToGetExistingFile) {
            // We have some other problem, not an existing file.
        }

        return false;
    }

    /** */
    static String content(Reader reader) {
        return new BufferedReader(reader).lines().collect(Collectors.joining(NL));
    }
}
