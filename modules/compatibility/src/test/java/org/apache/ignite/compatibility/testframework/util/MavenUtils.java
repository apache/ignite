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

package org.apache.ignite.compatibility.testframework.util;

import java.io.File;
import java.io.InputStreamReader;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import com.google.common.base.Charsets;
import com.google.common.io.CharStreams;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.maven.model.Dependency;
import org.apache.maven.model.Model;
import org.apache.maven.model.io.xpp3.MavenXpp3Writer;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Provides some useful methods to work with Maven.
 */
public class MavenUtils {
    /** Path to Maven local repository. For caching. */
    private static String locRepPath = null;

    /** */
    private static final String MAVEN_DEPENDENCY_PLUGIN = "org.apache.maven.plugins:maven-dependency-plugin:3.2.0";

    /** Successfully resolved classpaths keyed by Ignite version and ordered module list. */
    private static final Map<T2<String, List<String>>, String> RUNTIME_CLASSPATHS = new HashMap<>();

    /**
     * Gets a path to a JAR artifact with the given Maven coordinates.
     * <br>
     * At first, artifact is looked for in the Maven local repository, if it isn't exists there, it will be downloaded
     * and stored via Maven.
     * <br>
     *
     * @param groupId group name, e.g. 'org.apache.ignite'.
     * @param artifactId Artifact id.
     * @param ver Version of ignite or 3rd party library artifact.
     * @param classifier Artifact classifier.
     * @return Path to the artifact.
     * @throws Exception In case of an error.
     */
    public static String getPathToArtifact(
        @NotNull String groupId,
        @NotNull String artifactId,
        @NotNull String ver,
        @Nullable String classifier
    ) throws Exception {
        Dependency dep = new Dependency();

        dep.setGroupId(groupId);
        dep.setArtifactId(artifactId);
        dep.setVersion(ver);
        dep.setClassifier(classifier);

        String fileName = String.format("%s-%s%s.%s",
            dep.getArtifactId(),
            dep.getVersion(),
            (dep.getClassifier() == null ? "" : "-" + dep.getClassifier()),
            dep.getType()
        );

        Path pathToArtifact = Paths.get(getMavenLocalRepositoryPath(),
            dep.getGroupId().replace('.', File.separatorChar), dep.getArtifactId(), dep.getVersion(), fileName);

        if (Files.notExists(pathToArtifact))
            downloadArtifact(dep);

        return pathToArtifact.toString();
    }

    /**
     * Gets a path to the Maven local repository.
     *
     * @return Path to the Maven local repository.
     * @throws Exception In case of an error.
     */
    public static String getMavenLocalRepositoryPath() throws Exception {
        if (locRepPath == null)
            locRepPath = defineMavenLocalRepositoryPath();

        return locRepPath;
    }

    /**
     * Defines a path to the Maven local repository.
     *
     * @return Path to the Maven local repository.
     * @throws Exception In case of an error.
     */
    private static String defineMavenLocalRepositoryPath() throws Exception {
        String output = exec(buildMvnCommand() + " help:effective-settings");

        int endTagPos = output.indexOf("</localRepository>");

        assert endTagPos >= 0 : "Couldn't define path to Maven local repository";

        return output.substring(output.lastIndexOf('>', endTagPos) + 1, endTagPos);
    }

    /**
     * Downloads and stores the given dependency in the local repository.
     *
     * @param dep Dependency to download.
     * @throws Exception In case of an error.
     */
    private static void downloadArtifact(Dependency dep) throws Exception {
        X.println("Downloading artifact... Identifier: " + dep.getManagementKey() + ':' + dep.getVersion());

        Model pom = dependencyPom(dep.getGroupId(), dep.getArtifactId() + "-dependencies", dep.getVersion());
        pom.addDependency(dep);

        resolve(pom, null);

        X.println("Download is finished");
    }

    /** Returns the third-party runtime classpath for the given Ignite version and ordered list of modules. */
    public static synchronized String runtimeClasspath(String ver, Collection<String> modules) throws Exception {
        T2<String, List<String>> deps = new T2<>(ver, List.copyOf(modules));
        String cp = RUNTIME_CLASSPATHS.get(deps);

        if (cp == null) {
            cp = resolveRuntimeClasspath(ver, deps.get2());
            RUNTIME_CLASSPATHS.put(deps, cp);
        }

        return cp;
    }

    /** Creates the Maven project used to resolve dependencies of a child JVM. */
    private static Model dependencyPom(String groupId, String artifactId, String ver) {
        Model pom = new Model();

        pom.setModelVersion("4.0.0");
        pom.setGroupId(groupId);
        pom.setArtifactId(artifactId);
        pom.setVersion(ver);

        return pom;
    }

    /** Resolves the third-party runtime dependencies, including transitive dependencies. */
    private static String resolveRuntimeClasspath(String ver, List<String> modules) throws Exception {
        Model pom = dependencyPom("org.apache.ignite", "ignite-node-dependencies", ver);

        for (String module : modules) {
            Dependency dep = new Dependency();

            dep.setGroupId(pom.getGroupId());
            dep.setArtifactId(module);
            dep.setVersion(ver);

            pom.addDependency(dep);
        }

        Path cp = Files.createTempFile("ignite-runtime-", ".classpath");

        try {
            resolve(pom, cp);

            return Files.readString(cp).trim();
        }
        finally {
            Files.deleteIfExists(cp);
        }
    }

    /** Resolves dependencies of a temporary POM and optionally writes its third-party classpath. */
    private static void resolve(Model pom, @Nullable Path cp) throws Exception {
        Path pomPath = Files.createTempFile("ignite-dependency-", ".pom");

        try {
            try (Writer writer = Files.newBufferedWriter(pomPath, Charsets.UTF_8)) {
                new MavenXpp3Writer().write(writer, pom);
            }

            String goal = cp == null ? ":resolve" : ":build-classpath -DincludeScope=runtime -DexcludeGroupIds=org.apache.ignite"
                + " -Dmdep.outputFile=\"" + cp + "\"";

            exec(buildMvnCommand() + " -f \"" + pomPath + "\" " + MAVEN_DEPENDENCY_PLUGIN + goal);
        }
        finally {
            Files.deleteIfExists(pomPath);
        }
    }

    /**
     * Executes given command in operating system.
     *
     * @param cmd Command to execute.
     * @return Output of result of executed command.
     * @throws Exception In case of an error.
     */
    private static String exec(String cmd) throws Exception {
        ProcessBuilder pb = new ProcessBuilder();
        pb.redirectErrorStream(true);

        pb.command(U.isWindows() ?
            new String[] {"cmd", "/c", cmd} :
            new String[] {"/bin/bash", "-c", cmd});

        final Process p = pb.start();

        StringBuffer output = new StringBuffer();

        try {
            GridTestUtils.runAsync(() -> {
                CharStreams.copy(new InputStreamReader(p.getInputStream(), Charsets.UTF_8), output);

                p.waitFor();

                return null;
            }).get(5, TimeUnit.MINUTES);

            int exitVal = p.exitValue();

            if (exitVal != 0)
                throw new Exception(String.format("Abnormal exit value of %s for pid %s", exitVal, U.jvmPid()));

            return output.toString();
        }
        catch (Exception e) {
            p.destroy();

            X.printerrln("Command='" + cmd + "' couldn't be executed: " + output, Charsets.UTF_8, e);

            throw e;
        }
    }

    /**
     * Adds escape characters to path elements that contain spaces.
     *
     * @param path Original path with unescaped elements.
     * @return Path with escaped elements.
     */
    public static String escapeSpaceCharsInPath(String path) {
        int startBSlashIdx = path.indexOf('\\');
        int endBSlashIdx = path.indexOf('\\', startBSlashIdx + 1);

        if (endBSlashIdx < 0)
            return path;

        StringBuilder res = new StringBuilder(path.substring(0, startBSlashIdx));

        while (endBSlashIdx > 0) {
            String substring = path.substring(startBSlashIdx + 1, endBSlashIdx);

            if (substring.contains(" "))
                res.append("\\\"").append(substring).append("\"");
            else
                res.append("\\").append(substring);

            startBSlashIdx = endBSlashIdx;
            endBSlashIdx = path.indexOf('\\', startBSlashIdx + 1);
        }

        res.append("\\")
            .append(path.substring(startBSlashIdx + 1));

        return res.toString();
    }

    /**
     * @return Maven executable command.
     */
    private static String buildMvnCommand() {
        String mvnCmd = resolveMavenApplicationPath();

        if (U.isWindows())
            mvnCmd = escapeSpaceCharsInPath(mvnCmd);

        String settingsPath = System.getProperty("compatibility.maven.settings");

        if (!F.isEmpty(settingsPath) && Files.exists(Paths.get(settingsPath)))
            mvnCmd += " -s \"" + settingsPath + "\"";

        return mvnCmd;
    }

    /** */
    private static String resolveMavenApplicationPath() {
        String m2Home = System.getenv("M2_HOME");

        if (m2Home == null)
            m2Home = System.getProperty("M2_HOME");

        if (m2Home != null)
            return m2Home + "/bin/mvn";

        File curDir = new File(System.getProperty("user.dir"));

        while (curDir != null) {
            Path mvnwPath = Paths.get(curDir.getAbsolutePath(), "mvnw");

            if (Files.exists(mvnwPath) && Files.isExecutable(mvnwPath))
                return mvnwPath.toString();

            curDir = curDir.getParentFile();
        }

        return "mvn";
    }
}
