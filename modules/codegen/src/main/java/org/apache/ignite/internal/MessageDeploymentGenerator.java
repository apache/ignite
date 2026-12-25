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

import java.io.IOException;
import java.io.StringWriter;
import java.io.Writer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.processing.ProcessingEnvironment;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.type.WildcardType;
import javax.lang.model.util.ElementFilter;
import org.apache.ignite.internal.systemview.SystemViewRowAttributeWalkerProcessor;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.MessageProcessor.IGNITE_CHECKED_EXCEPTION_CLS;

/**
 * Generates a {@code *Deployer} class for messages whose {@code @Order} fields have a type that indicates deployment
 * need: {@code Iterable<IgniteTxEntry>}, or a nested {@code GridCacheMessage} (whose deployment is delegated).
 * The strategy of such a field is inferred entirely from the field type.
 *
 * <p>A deployer is also generated for a message with {@link Deployable} fields, which hold user objects to deploy.
 */
public class MessageDeploymentGenerator extends MessageCompanionGenerator {
    /** */
    private static final String GRID_CACHE_MESSAGE_CLS = "org.apache.ignite.internal.processors.cache.GridCacheMessage";

    /** */
    private static final String IGNITE_TX_ENTRY_CLS = "org.apache.ignite.internal.processors.cache.transactions.IgniteTxEntry";

    /** Interface the generated deployers implement. */
    private static final String GRID_CACHE_MESSAGE_DEPLOYER_CLS = "org.apache.ignite.internal.processors.cache.GridCacheMessageDeployer";

    /** */
    private static final String GRID_CACHE_SHARED_CONTEXT_CLS = "org.apache.ignite.internal.processors.cache.GridCacheSharedContext";

    /** */
    private final TypeMirror gridCacheMsgType;

    /** */
    private final TypeMirror txEntryType;

    /** */
    private final TypeMirror iterableType;

    /** */
    private final TypeMirror collectionType;

    /** Accumulated source lines for the generated {@code GridCacheMessageDeployer#deploy} implementation. */
    private final List<String> deploy = new ArrayList<>();

    /** */
    MessageDeploymentGenerator(ProcessingEnvironment env) {
        super(env);

        gridCacheMsgType = type(GRID_CACHE_MESSAGE_CLS);
        txEntryType = type(IGNITE_TX_ENTRY_CLS);
        iterableType = erasedType(type(Iterable.class.getName()));
        collectionType = erasedType(type(Collection.class.getName()));
    }

    /** {@inheritDoc} */
    @Override protected String typeSuffix() {
        return "Deployer";
    }

    /** {@inheritDoc} */
    @Override protected boolean shouldSkip(TypeElement type, List<VariableElement> fields) {
        boolean hasDeployable = !deployableFields(type).isEmpty();

        if (gridCacheMsgType == null || !assignableFrom(type.asType(), gridCacheMsgType)) {
            if (hasDeployable)
                throw new IllegalStateException("@Deployable is supported only for GridCacheMessage subclasses: " + type);

            return true;
        }

        // Generate when the message has fields marked as deployable...
        if (hasDeployable)
            return false;

        // ...or has any field whose deployment can be inferred from its type.
        for (VariableElement f : fields) {
            if (deployKind(f) != null)
                return false;
        }

        return true;
    }

    /** @return {@link Deployable} fields of {@code type} and its superclasses, subclass-first. */
    private List<VariableElement> deployableFields(TypeElement type) {
        List<VariableElement> res = new ArrayList<>();
        Set<String> names = new HashSet<>();

        SystemViewRowAttributeWalkerProcessor.superclasses(env, type).forEach(c -> {
            for (VariableElement f : ElementFilter.fieldsIn(c.getEnclosedElements())) {
                // A subclass field shadows an inherited one.
                if (names.add(f.getSimpleName().toString()) && f.getAnnotation(Deployable.class) != null)
                    res.add(f);
            }
        });

        return res;
    }

    /** @return Name of the wire companion field of a {@link Deployable} {@code field}. */
    private String companionName(VariableElement field) {
        String name = field.getAnnotation(Deployable.class).value();

        if (name.isEmpty()) {
            Marshalled marshalled = field.getAnnotation(Marshalled.class);

            if (marshalled != null)
                name = marshalled.value();
        }

        if (name.isEmpty()) {
            throw new IllegalStateException("@Deployable field '" + field.getSimpleName() + "' of " + type +
                " must name its companion wire field or be @Marshalled with a single companion");
        }

        if (!enclosedFields().containsKey(name))
            throw new IllegalStateException("@Deployable companion field '" + name + "' not found in " + type);

        return name;
    }

    /** @return Name of the {@code GridCacheMessage} method that deploys a {@link Deployable} {@code field}. */
    private String deployMethod(VariableElement field) {
        TypeMirror fieldType = field.asType();

        if (fieldType.getKind() == TypeKind.ARRAY)
            return "deployArray";

        return assignableFrom(erasedType(fieldType), collectionType) ? "deployCollection" : "deployObject";
    }

    /** Generates the deployment of a {@link Deployable} {@code field}, done only while the field is not marshalled. */
    private void appendDeployable(List<String> body, VariableElement field) {
        String acc = fieldAccessor(field);

        body.add(EMPTY);
        body.add(indentedLine("if (%s != null && msg.%s == null) {", acc, companionName(field)));

        indent++;

        body.add(indentedLine("msg.%s(%s, ctx);", deployMethod(field), acc));
        body.add(EMPTY);
        body.add(indentedLine("res = true;"));

        indent--;

        body.add(indentedLine("}"));
    }

    /** {@inheritDoc} */
    @Override protected void generateBody(List<VariableElement> fields) {
        String signature = "deploy(" + simpleNameWithGeneric(type) + " msg, GridCacheSharedContext<?, ?> ctx)";

        emitMethod(deploy, "boolean", signature, body -> {
            List<String> fieldStmts = new ArrayList<>();

            for (VariableElement field : fields) {
                DeployKind kind = deployKind(field);

                if (kind == null)
                    continue;

                fieldStmts.add(String.format(kind.stmt, fieldAccessor(field)));
            }

            List<VariableElement> deployable = deployableFields(type);

            if (deployable.isEmpty() && fieldStmts.size() == 1) {
                body.add(indentedLine("return %s;", fieldStmts.get(0)));

                return;
            }

            // Every part must be deployed whatever the others return, so the results are accumulated in a variable.
            body.add(indentedLine("boolean res = %s;", fieldStmts.isEmpty() ? "false" : fieldStmts.get(0)));

            if (fieldStmts.size() > 1) {
                body.add(EMPTY);

                for (String stmt : fieldStmts.subList(1, fieldStmts.size()))
                    body.add(indentedLine("res |= %s;", stmt));
            }

            for (VariableElement field : deployable)
                appendDeployable(body, field);

            body.add(EMPTY);
            body.add(indentedLine("return res;"));
        });
    }

    /** {@inheritDoc} */
    @Override protected String buildClassCode(String deployerClsName) throws IOException {
        try (Writer writer = new StringWriter()) {
            imports.add(type.toString());
            imports.add(IGNITE_CHECKED_EXCEPTION_CLS);
            imports.add(GRID_CACHE_MESSAGE_DEPLOYER_CLS);
            imports.add(GRID_CACHE_SHARED_CONTEXT_CLS);

            writeClassHeader(writer, "GridCacheMessageDeployer", deployerClsName);

            writer.write(" {" + NL);

            for (String line : deploy)
                writer.write(line + NL);

            writer.write("}");

            return writer.toString();
        }
    }

    /** Returns the deployment strategy for {@code field} based on its Java type, or {@code null} if not deployable. */
    private @Nullable DeployKind deployKind(VariableElement field) {
        TypeMirror fieldType = field.asType();

        if (fieldType.getKind() == TypeKind.ARRAY || fieldType.getKind().isPrimitive())
            return null;

        if (!(fieldType instanceof DeclaredType))
            return null;

        List<? extends TypeMirror> args = ((DeclaredType)fieldType).getTypeArguments();
        TypeMirror erased = erasedType(fieldType);

        if (!args.isEmpty()) {
            TypeMirror elemType = erasedType(elementBound(args.get(0)));

            if (txEntryType != null && iterableType != null
                && assignableFrom(erased, iterableType)
                && env.getTypeUtils().isSameType(elemType, txEntryType))
                return DeployKind.TX_ENTRIES;
        }

        // A nested message field delegates its own deployment (a no-op when that message has no deployer).
        if (gridCacheMsgType != null && assignableFrom(fieldType, gridCacheMsgType))
            return DeployKind.NESTED;

        return null;
    }

    /** Unwraps the upper bound of a wildcard type; returns the type as-is for non-wildcards. */
    private TypeMirror elementBound(TypeMirror arg) {
        if (arg instanceof WildcardType) {
            TypeMirror bound = ((WildcardType)arg).getExtendsBound();
            return bound != null ? bound : arg;
        }

        return arg;
    }

    /** Deployment strategy inferred from a field's type. */
    private enum DeployKind {
        /** {@code Iterable<IgniteTxEntry>}. */
        TX_ENTRIES("msg.deployTx(%s, ctx)"),

        /** Nested {@code GridCacheMessage} delegating its own deployment. */
        NESTED("GridCacheMessageDeployer.deploy(ctx.kernalContext().messageFactory(), %s, ctx)");

        /** Statement template with {@code %s} placeholder for the field accessor. */
        private final String stmt;

        /** */
        DeployKind(String stmt) {
            this.stmt = stmt;
        }
    }
}
