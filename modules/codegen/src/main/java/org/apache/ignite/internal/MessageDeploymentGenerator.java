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
import java.util.List;
import javax.annotation.processing.ProcessingEnvironment;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.TypeMirror;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.MessageProcessor.IGNITE_CHECKED_EXCEPTION_CLS;

/**
 * Generates a {@code *Deployer} class for messages whose {@code @Order} fields have a type that indicates deployment
 * need: a nested {@code GridCacheMessage} (whose deployment is delegated).
 * The strategy is inferred entirely from the field type.
 *
 * <p>A message with deployment logic that cannot be inferred from field types implements {@code DeployableMessage};
 * the generated deployer then also delegates to its {@code deploy}, mirroring {@code marshal}.
 */
public class MessageDeploymentGenerator extends MessageCompanionGenerator {
    /** */
    private static final String GRID_CACHE_MESSAGE_CLS = "org.apache.ignite.internal.processors.cache.GridCacheMessage";

    /** */
    private static final String DEPLOYABLE_MESSAGE_CLS = "org.apache.ignite.internal.processors.cache.DeployableMessage";

    /** Interface the generated deployers implement. */
    private static final String GRID_CACHE_MESSAGE_DEPLOYER_CLS = "org.apache.ignite.internal.processors.cache.GridCacheMessageDeployer";

    /** */
    private static final String GRID_CACHE_SHARED_CONTEXT_CLS = "org.apache.ignite.internal.processors.cache.GridCacheSharedContext";

    /** */
    private final TypeMirror gridCacheMsgType;

    /** */
    private final TypeMirror deployableMsgType;

    /** Accumulated source lines for the generated {@code GridCacheMessageDeployer#deploy} implementation. */
    private final List<String> deploy = new ArrayList<>();

    /** */
    MessageDeploymentGenerator(ProcessingEnvironment env) {
        super(env);

        gridCacheMsgType = type(GRID_CACHE_MESSAGE_CLS);
        deployableMsgType = type(DEPLOYABLE_MESSAGE_CLS);
    }

    /** {@inheritDoc} */
    @Override protected String typeSuffix() {
        return "Deployer";
    }

    /** {@inheritDoc} */
    @Override protected boolean shouldSkip(TypeElement type, List<VariableElement> fields) {
        if (gridCacheMsgType == null || !assignableFrom(type.asType(), gridCacheMsgType))
            return true;

        // Generate when the message carries custom deployment logic...
        if (hasCustomDeployment(type))
            return false;

        // ...or has any field whose deployment can be inferred from its type.
        for (VariableElement f : fields) {
            if (deployKind(f) != null)
                return false;
        }

        return true;
    }

    /** @return {@code true} if {@code type} implements {@code DeployableMessage} (has hand-written {@code deploy}). */
    private boolean hasCustomDeployment(TypeElement type) {
        return deployableMsgType != null && assignableFrom(type.asType(), deployableMsgType);
    }

    /** {@inheritDoc} */
    @Override protected void generateBody(List<VariableElement> fields) {
        emitMethod(deploy, "deploy(" + simpleNameWithGeneric(type) + " msg, GridCacheSharedContext<?, ?> ctx)", body -> {
            List<String> fieldStmts = new ArrayList<>();

            for (VariableElement field : fields) {
                DeployKind kind = deployKind(field);

                if (kind == null)
                    continue;

                appendBlock(fieldStmts, List.of(indentedLine(kind.stmt, fieldAccessor(field))));
            }

            body.addAll(fieldStmts);

            // Delegate the non-inferable part to the message's own deploy, mirroring msg.marshal().
            if (hasCustomDeployment(type)) {
                if (!fieldStmts.isEmpty())
                    body.add(EMPTY);

                body.add(indentedLine("msg.deploy(ctx);"));
            }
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
        // A nested message field delegates its own deployment (a no-op when that message has no deployer).
        if (gridCacheMsgType != null && assignableFrom(field.asType(), gridCacheMsgType))
            return DeployKind.NESTED;

        return null;
    }

    /** Deployment strategy inferred from a field's type. */
    private enum DeployKind {
        /** Nested {@code GridCacheMessage} delegating its own deployment. */
        NESTED("GridCacheMessageDeployer.deploy(ctx.kernalContext().messageFactory(), %s, ctx);");

        /** Statement template with {@code %s} placeholder for the field accessor. */
        private final String stmt;

        /** */
        DeployKind(String stmt) {
            this.stmt = stmt;
        }
    }
}
