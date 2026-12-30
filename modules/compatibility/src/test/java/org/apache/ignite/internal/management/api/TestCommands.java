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

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import javax.tools.JavaFileObject;
import com.google.testing.compile.Compilation;
import com.google.testing.compile.Compiler;
import com.google.testing.compile.JavaFileObjects;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.tx.TxCommandArg;
import org.apache.ignite.lang.IgniteExperimental;

import static com.google.testing.compile.CompilationSubject.assertThat;
import static javax.tools.StandardLocation.CLASS_OUTPUT;

/** Shared API for the separately compiled old and new command definitions. */
public class TestCommands {
    /** Commands represented in TestCommand.json. */
    public final Registry snapshotCommands = new Registry();

    /** */
    public final Registry rootCollisions = new Registry();

    /** */
    public final Registry subcommandCollisions = new Registry();

    /** Commands compared individually to isolate argument changes. */
    public final Registry argumentChanges = new Registry();

    /** Compile each version in isolation so both can use the same class names. */
    static TestCommands compile(String ver) throws Exception {
        Compilation compilation = Compiler.javac()
            .withClasspath(List.of(location(TestCommands.class), location(Command.class), location(IgniteExperimental.class)))
            .compile(JavaFileObjects.forResource("command-format/" + ver + "/TestCommand.java"));

        assertThat(compilation).succeeded();

        ClassLoader ldr = new ClassLoader(TestCommands.class.getClassLoader()) {
            /** {@inheritDoc} */
            @Override protected Class<?> findClass(String name) throws ClassNotFoundException {
                JavaFileObject file = compilation.generatedFile(CLASS_OUTPUT, name.replace('.', '/') + ".class")
                    .orElseThrow(() -> new ClassNotFoundException(name));

                try (InputStream in = file.openInputStream()) {
                    byte[] bytes = in.readAllBytes();

                    return defineClass(name, bytes, 0, bytes.length);
                }
                catch (IOException e) {
                    throw new ClassNotFoundException(name, e);
                }
            }
        };

        Class<?> cls = ldr.loadClass(TestCommands.class.getPackageName() + ".TestCommand");

        return cls.asSubclass(TestCommands.class).getConstructor().newInstance();
    }

    /** @return JAR or classes directory containing the given class. */
    private static File location(Class<?> cls) throws URISyntaxException {
        return new File(cls.getProtectionDomain().getCodeSource().getLocation().toURI());
    }

    /** Lets a command keep its name when its argument class changes. */
    public static class Registry implements CommandsRegistry<IgniteDataTransferObject, Void> {
        /** */
        private final Map<String, Command<?, ?>> cmds = new LinkedHashMap<>();

        /** @return A registry containing just the requested command. */
        Registry only(String name) {
            Registry reg = new Registry();

            reg.register(name, Objects.requireNonNull(command(name), name));

            return reg;
        }

        /** @return The parent for registering subcommands. */
        public ExecutableCommand register(String name, Class<? extends IgniteDataTransferObject> argCls) {
            return register(name, new ExecutableCommand(argCls));
        }

        /** */
        public <C extends Command<?, ?>> C register(String name, C cmd) {
            cmds.put(name, cmd);

            return cmd;
        }

        /** {@inheritDoc} */
        @Override public Command<?, ?> command(String name) {
            return cmds.get(name);
        }

        /** {@inheritDoc} */
        @Override public Iterator<Map.Entry<String, Command<?, ?>>> commands() {
            return cmds.entrySet().iterator();
        }
    }

    /** */
    public static class ExecutableCommand extends Registry implements OfflineCommand<IgniteDataTransferObject, Void> {
        /** */
        private final Class<? extends IgniteDataTransferObject> argCls;

        /** */
        protected ExecutableCommand(Class<? extends IgniteDataTransferObject> argCls) {
            this.argCls = argCls;
        }

        /** {@inheritDoc} */
        @Override public Class<? extends IgniteDataTransferObject> argClass() {
            return argCls;
        }

        /** {@inheritDoc} */
        @Override public Void execute(IgniteDataTransferObject arg, Consumer<String> printer) {
            throw new UnsupportedOperationException();
        }
    }

    /** Transaction subcommands require the "--" prefix. */
    @CliSubcommandsWithPrefix
    public static class TxCommand extends ExecutableCommand {
        /** */
        public TxCommand() {
            super(TxCommandArg.class);
        }
    }
}
