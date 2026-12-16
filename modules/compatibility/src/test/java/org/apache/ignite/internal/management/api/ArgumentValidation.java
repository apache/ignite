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

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodType;
import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import com.google.common.hash.Hashing;
import javassist.bytecode.BadBytecode;
import javassist.bytecode.ClassFile;
import javassist.bytecode.CodeIterator;
import javassist.bytecode.ConstPool;
import javassist.bytecode.MethodInfo;
import javassist.bytecode.Opcode;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.sql.command.SqlKillQueryCommand;
import org.apache.ignite.internal.util.typedef.internal.A;
import org.apache.ignite.lang.IgniteUuid;

/**
 * Finds known parsers and conditions that guard explicit rejections. Changes require review because
 * the test cannot safely run arbitrary setters such as MetaRemoveCommandArg.out, which deletes files.
 * The scan covers direct checks and local helper methods. External validators may have additional rules.
 */
final class ArgumentValidation {
    /** SQL query identifier. */
    static final String QUERY_ID = "queryId";

    /** Ignite UUID. */
    static final String IGNITE_ID = "igniteUuid";

    /** UUID or the literal null. */
    static final String NODE_ID_OR_NULL = "uuidOrNull";

    /** Index the overrides first, as in CommandUtils when it looks up a setter on the concrete argument class. */
    private final Map<String, MethodInfo> methods = new HashMap<>();

    /** Read each class in this argument hierarchy once for all its arguments. */
    ArgumentValidation(Class<?> argCls) throws IOException {
        for (Class<?> cls = argCls; cls != IgniteDataTransferObject.class; cls = cls.getSuperclass()) {
            String path = "/" + cls.getName().replace('.', '/') + ".class";

            try (InputStream in = cls.getResourceAsStream(path)) {
                if (in == null)
                    throw new IOException("Cannot read argument class " + path);

                ClassFile file = new ClassFile(new DataInputStream(in));

                for (MethodInfo method : file.getMethods())
                    methods.putIfAbsent(method.getName() + method.getDescriptor(), method);
            }
        }
    }

    /** @return Additional validation performed by the setter for this field. */
    Set<String> checks(Field fld) {
        String desc = MethodType.methodType(void.class, fld.getType()).descriptorString();
        Set<String> checks = new LinkedHashSet<>();

        try {
            inspect(methods.get(fld.getName() + desc), new HashSet<>(), checks);
        }
        catch (BadBytecode e) {
            throw new IllegalStateException("Cannot inspect command argument " + fld, e);
        }

        return checks;
    }

    /** Follow local helpers only. Recognize calls to the existing value parsers by their owner and method. */
    private void inspect(MethodInfo method, Set<MethodInfo> seen, Set<String> checks) throws BadBytecode {
        if (method == null || !seen.add(method))
            return;

        ConstPool pool = method.getConstPool();
        CodeIterator code = method.getCodeAttribute().iterator();
        boolean uuid = false;
        boolean nullable = false;
        StringBuilder condition = new StringBuilder();
        String guard = "unconditional";

        while (code.hasNext()) {
            int idx = code.next();
            int op = code.byteAt(idx);

            // Record the predicate before a rejection, excluding jump offsets, constant pool indices and error messages.
            if ((op >= Opcode.IFEQ && op <= Opcode.IF_ACMPNE) || op == Opcode.IFNULL || op == Opcode.IFNONNULL)
                guard = "check:" + Hashing.sha256().hashUnencodedChars(condition.append(' ').append(op));
            else if (op == Opcode.ATHROW || (op == Opcode.INVOKESTATIC && isEnsure(pool, code.u16bitAt(idx + 1)))) {
                checks.add(guard);
                guard = "unconditional";
                condition.setLength(0);
            }
            else if (op >= Opcode.ICONST_M1 && op <= Opcode.DCONST_1)
                condition.append(" const:").append(op);
            else if (op == Opcode.BIPUSH || op == Opcode.SIPUSH)
                condition.append(" int:").append(op == Opcode.BIPUSH ? code.signedByteAt(idx + 1) : code.s16bitAt(idx + 1));
            else if (op == Opcode.LDC || op == Opcode.LDC_W || op == Opcode.LDC2_W) {
                int ref = op == Opcode.LDC ? code.byteAt(idx + 1) : code.u16bitAt(idx + 1);
                Object val = pool.getLdcValue(ref);

                uuid |= pool.getTag(ref) == ConstPool.CONST_Class && UUID.class.getName().equals(pool.getClassInfo(ref));
                nullable |= "null".equals(val);
                condition.append(" value:").append(val);
            }
            else if (op == Opcode.INVOKESTATIC || op == Opcode.INVOKEVIRTUAL
                || op == Opcode.INVOKESPECIAL || op == Opcode.INVOKEINTERFACE) {
                int ref = code.u16bitAt(idx + 1);
                String owner = pool.getMethodrefClassName(ref);
                String name = pool.getMethodrefName(ref);

                if (owner.equals(pool.getClassName()))
                    inspect(methods.get(name + pool.getMethodrefType(ref)), seen, checks);
                else if (owner.equals(SqlKillQueryCommand.class.getName()) && name.equals("parseGlobalQueryId"))
                    checks.add(QUERY_ID);
                else if (owner.equals(IgniteUuid.class.getName()) && name.equals("fromString"))
                    checks.add(IGNITE_ID);
                else if (owner.equals(CommandUtils.class.getName()) && name.equals("parseVal") && uuid && nullable)
                    checks.add(NODE_ID_OR_NULL);
                else
                    condition.append(' ').append(owner).append('.').append(name);
            }
        }
    }

    /** A.ensure rejects a failed precondition without a throw instruction in the setter itself. */
    private static boolean isEnsure(ConstPool pool, int ref) {
        return pool.getMethodrefClassName(ref).equals(A.class.getName()) && pool.getMethodrefName(ref).equals("ensure");
    }
}
