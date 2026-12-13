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

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import javax.tools.JavaCompiler;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;
import collectors.JavaApi;
import framework.BuiltTree;
import framework.Collector;
import framework.Declarations;
import framework.MavenTree;

/**
 * Unit tests for {@link MavenTree}, {@link BuiltTree}, {@link JavaApi} and source location indexing.
 */
public class DescribeTest {
    /** */
    private static final JavaCompiler JAVAC = ToolProvider.getSystemJavaCompiler();

    /** Standard {@code @IgniteExperimental} source included in synthetic test builds. */
    private static final String EXPERIMENTAL_SRC =
        "package org.apache.ignite.lang;\n" +
        "import java.lang.annotation.*;\n" +
        "@Target({ElementType.TYPE, ElementType.METHOD, ElementType.FIELD, ElementType.CONSTRUCTOR, ElementType.PACKAGE})\n" +
        "@Retention(RetentionPolicy.RUNTIME)\n" +
        "public @interface IgniteExperimental {}\n";

    /** Runs all test cases. */
    public static void main(String[] args) throws Exception {
        compileTimeConstantsAreComparedWithoutInitializingClasses();
        internalSuperclassMethodWinsOverInternalInterfaceMethod();
        narrowerReturnTypeAndIntersectedThrowsWinAcrossSiblingInterfaces();
        genericThrowsClauseIntersectsAcrossPositionalMethodTypeVariables();
        hiddenStaticMethodInInternalSuperclassIsIgnored();
        overridingGenericMethodOfInternalSuperclassProducesSingleDeclaration();
        privateFieldHidesProtectedFieldOfInternalSuperclass();
        ambiguousInheritedFieldsAreOmittedWhileDiamondFieldRemainsVisible();
        inheritedNestedTypesFromInternalSuperclassAreDescribedUnlessHidden();
        inheritedInnerClassSubstitutesOuterTypeArgumentsFromPublicSubtype();
        finalClassOmitsProtectedMembers();
        staticMethodsOfInternalInterfacesAreNotInherited();
        parameterizedEnclosingTypesKeepOuterTypeArguments();
        enumsPreserveConstantOrderAndIgnoreConstantClassBodies();
        sealedTypesRecordModifiersAndSortedPermittedSubtypes();
        recordsDescribeOrderedComponentTypesAndNames();
        annotationsDescribeTargetsRetentionRepeatabilityAndDefaults();
        deprecatedAndExperimentalMarksSetFlagsAndLocations();
        experimentalEnclosingTypeKeepsMembersExperimentalUntilTypeStabilizes();
        generatedTypesWithoutSourceUnderModuleSourceDirAreSkipped();
        sourceIndexFindsPackagePrivateSuperclassInSameSourceFile();
        sourceIndexTellsApartGenericAndTypeAnnotatedOverloads();
        sourceIndexDistinguishesSyntheticAndExplicitRecordMembersOfSameArity();
        sourceIndexFindsGenericConstructorLineAfterMultilineTypeBound();
        sourceIndexFindsCStyleArrayDeclarationsAndSkipsAnnotationLiterals();
        sourceIndexIgnoresCommentsBeforeNamesAndNonJavaLangDeprecated();
        sourceIndexDisambiguatesOverloadsWithSameSimpleNameFromDifferentPackages();
        sourceIndexDisambiguatesWildcardAndSamePackageOverloads();
        publicClassWithDollarAndDigitsInNameIsNotTreatedAsAnonymous();
        missingIgniteExperimentalAnnotationFailsFast();
        bomModulesNestedDeeperThanThreeDirectoriesAreDiscovered();
        mavenTreeResolvesCustomDirectoriesAndRelocatedBom();
        mavenTreeFailsWhenIgniteBomDisappearsEvenIfAnotherBomExists();
        mavenTreeSelectsMinimalRequiredProfilesAndExcludesInactiveWatchPaths();
        mavenTreeResolvesTransitiveParentPomsOutsideModulesList();
        mavenTreeHonorsAggregateJavadocExcludesAndIgnoresBomModuleProfiles();
        uncompiledBomModuleWithJavaSourcesFailsCheck();
        resourceOnlyClassesDirectoryInJavaBomModuleFailsCheckNamingModule();
        reflectiveWhereStillWorksForReflectiveCollectors();
        systemPropertiesPropagateExperimentalFlagAlongsideNormalProperties(
            args.length > 0 ? Path.of(args[0]) : Path.of(".github/public-behavior/describe")
        );
    }

    /** Static and instance compile-time constants come from bytecode without running <clinit>, while runtime fields omit values. */
    private static void compileTimeConstantsAreComparedWithoutInitializingClasses() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/Consts.java",
            "package org.apache.ignite.api;\n" +
            "public class Consts {\n" +
            "    static { if (true) throw new AssertionError(\"clinit must not execute\"); }\n" +
            "    public static final int INLINED = 40 + 2;\n" +
            "    public final int INSTANCE_CONST = 7;\n" +
            "    public static final String TEXT = \"a\\tb\";\n" +
            "    public static final char QUOTE = '\\'';\n" +
            "    public static final int RUNTIME = Integer.getInteger(\"x\", 7);\n" +
            "}\n"
        ));

        assertEquals("public static final int INLINED = 42", rows.get("org.apache.ignite.api.Consts#INLINED").value);
        assertEquals("public final int INSTANCE_CONST = 7", rows.get("org.apache.ignite.api.Consts#INSTANCE_CONST").value);
        assertEquals("public static final java.lang.String TEXT = \"a\\\\tb\"", rows.get("org.apache.ignite.api.Consts#TEXT").value);
        assertEquals("public static final char QUOTE = '\\\\''", rows.get("org.apache.ignite.api.Consts#QUOTE").value);
        assertEquals("public static final int RUNTIME", rows.get("org.apache.ignite.api.Consts#RUNTIME").value);
    }

    /** A concrete method of an internal superclass wins over an abstract declaration in an internal interface. */
    private static void internalSuperclassMethodWinsOverInternalInterfaceMethod() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/WorkIface.java",
            "package org.apache.ignite.internal;\n" +
            "public interface WorkIface { void work(); }\n",

            "org/apache/ignite/internal/WorkBase.java",
            "package org.apache.ignite.internal;\n" +
            "public class WorkBase { public final void work() {} }\n",

            "org/apache/ignite/internal/WorkMid.java",
            "package org.apache.ignite.internal;\n" +
            "public class WorkMid extends WorkBase implements WorkIface {}\n",

            "org/apache/ignite/api/PubService.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.WorkMid;\n" +
            "public class PubService extends WorkMid {}\n"
        ));

        assertEquals("public final void work()", rows.get("org.apache.ignite.api.PubService#work()").value);
    }

    /** Sibling internal interfaces with override-equivalent signatures pick the narrower return type in any extends order. */
    private static void narrowerReturnTypeAndIntersectedThrowsWinAcrossSiblingInterfaces() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/Left.java",
            "package org.apache.ignite.internal;\n" +
            "import java.io.IOException;\n" +
            "public interface Left { Integer get() throws Exception; }\n",

            "org/apache/ignite/internal/Right.java",
            "package org.apache.ignite.internal;\n" +
            "import java.io.IOException;\n" +
            "public interface Right { Number get() throws IOException; }\n",

            "org/apache/ignite/api/ApiLR.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.*;\n" +
            "public interface ApiLR extends Left, Right {}\n",

            "org/apache/ignite/api/ApiRL.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.*;\n" +
            "public interface ApiRL extends Right, Left {}\n"
        ));

        assertEquals("public abstract java.lang.Integer get() throws java.io.IOException",
            rows.get("org.apache.ignite.api.ApiLR#get()").value);
        assertEquals("public abstract java.lang.Integer get() throws java.io.IOException",
            rows.get("org.apache.ignite.api.ApiRL#get()").value);
    }

    /** Generic methods inherited from sibling interfaces align positional type parameters before intersecting throws. */
    private static void genericThrowsClauseIntersectsAcrossPositionalMethodTypeVariables() throws Exception {
        Map<String, Row> bothThrow = describeSingleModule(Map.of(
            "org/apache/ignite/internal/Left.java",
            "package org.apache.ignite.internal;\n" +
            "import java.io.IOException;\n" +
            "public interface Left { <T extends IOException> void read() throws T; }\n",

            "org/apache/ignite/internal/Right.java",
            "package org.apache.ignite.internal;\n" +
            "import java.io.IOException;\n" +
            "public interface Right { <X extends IOException> void read() throws X; }\n",

            "org/apache/ignite/api/ApiLR.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.*;\n" +
            "public interface ApiLR extends Left, Right {}\n",

            "org/apache/ignite/api/ApiRL.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.*;\n" +
            "public interface ApiRL extends Right, Left {}\n"
        ));

        Map<String, Row> renamed = describeSingleModule(Map.of(
            "org/apache/ignite/internal/Left.java",
            "package org.apache.ignite.internal;\n" +
            "import java.io.IOException;\n" +
            "public interface Left { <T extends IOException> void read() throws T; }\n",

            "org/apache/ignite/internal/Right.java",
            "package org.apache.ignite.internal;\n" +
            "import java.io.IOException;\n" +
            "public interface Right { <Y extends IOException> void read() throws Y; }\n",

            "org/apache/ignite/api/ApiLR.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.*;\n" +
            "public interface ApiLR extends Left, Right {}\n"
        ));

        Map<String, Row> oneThrows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/Left.java",
            "package org.apache.ignite.internal;\n" +
            "import java.io.IOException;\n" +
            "public interface Left { <T extends IOException> void read() throws T; }\n",

            "org/apache/ignite/internal/Right.java",
            "package org.apache.ignite.internal;\n" +
            "import java.io.IOException;\n" +
            "public interface Right { <X extends IOException> void read(); }\n",

            "org/apache/ignite/api/ApiLR.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.*;\n" +
            "public interface ApiLR extends Left, Right {}\n"
        ));

        String withThrows = "public abstract <#m1 extends java.io.IOException> void read() throws #m1";
        assertEquals(withThrows, bothThrow.get("org.apache.ignite.api.ApiLR#read()").value);
        assertEquals(withThrows, bothThrow.get("org.apache.ignite.api.ApiRL#read()").value);
        assertEquals(withThrows, renamed.get("org.apache.ignite.api.ApiLR#read()").value);
        assertEquals("public abstract <#m1 extends java.io.IOException> void read()",
            oneThrows.get("org.apache.ignite.api.ApiLR#read()").value);
    }

    /** Static methods hidden by an intermediate internal subclass are skipped so only the visible static method is described. */
    private static void hiddenStaticMethodInInternalSuperclassIsIgnored() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/Base.java",
            "package org.apache.ignite.internal;\n" +
            "public class Base {\n" +
            "    @Deprecated\n" +
            "    public static String baseMarked() { return null; }\n" +
            "    public static String subMarked() { return null; }\n" +
            "}\n",

            "org/apache/ignite/internal/Hidden.java",
            "package org.apache.ignite.internal;\n" +
            "public class Hidden extends Base {\n" +
            "    public static String baseMarked() { return null; }\n" +
            "    @Deprecated\n" +
            "    public static String subMarked() { return null; }\n" +
            "}\n",

            "org/apache/ignite/api/Api.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.Hidden;\n" +
            "public class Api extends Hidden {}\n"
        ));

        Row baseMarked = rows.get("org.apache.ignite.api.Api#baseMarked()");
        assertEquals("public static java.lang.String baseMarked()", baseMarked.value);
        assertEquals("", baseMarked.flags);
        assertEquals("", baseMarked.deprecation);

        Row subMarked = rows.get("org.apache.ignite.api.Api#subMarked()");
        assertEquals("@Deprecated public static java.lang.String subMarked()", subMarked.value);
        assertEquals("deprecated", subMarked.flags);
        assertEquals("modules/core/src/main/java/org/apache/ignite/internal/Hidden.java:4", subMarked.deprecation);
    }

    /** Overriding a generic method of an internal superclass does not emit a duplicate erased overload. */
    private static void overridingGenericMethodOfInternalSuperclassProducesSingleDeclaration() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/HiddenBox.java",
            "package org.apache.ignite.internal;\n" +
            "public class HiddenBox<T> {\n" +
            "    public void put(T item) {}\n" +
            "    public T get() { return null; }\n" +
            "}\n",

            "org/apache/ignite/api/PubBox.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.HiddenBox;\n" +
            "public class PubBox extends HiddenBox<String> {\n" +
            "    @Override public void put(String item) {}\n" +
            "}\n"
        ));

        assertTrue(!rows.containsKey("org.apache.ignite.api.PubBox#put(java.lang.Object)"), "unexpected erased duplicate");
        assertEquals("public void put(java.lang.String)", rows.get("org.apache.ignite.api.PubBox#put(java.lang.String)").value);
        assertEquals("public java.lang.String get()", rows.get("org.apache.ignite.api.PubBox#get()").value);
    }

    /** A private field in a subclass hides a protected field of an internal superclass. */
    private static void privateFieldHidesProtectedFieldOfInternalSuperclass() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/FieldBase.java",
            "package org.apache.ignite.internal;\n" +
            "public class FieldBase {\n" +
            "    protected int hidden;\n" +
            "    protected int visible;\n" +
            "}\n",

            "org/apache/ignite/api/OpenSub.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.FieldBase;\n" +
            "public class OpenSub extends FieldBase {\n" +
            "    private int hidden;\n" +
            "}\n"
        ));

        assertTrue(!rows.containsKey("org.apache.ignite.api.OpenSub#hidden"), "hidden field leaked");
        assertEquals("protected int visible", rows.get("org.apache.ignite.api.OpenSub#visible").value);
    }

    /** Ambiguous fields from sibling interfaces are omitted in any parent order, while a diamond-inherited field is kept. */
    private static void ambiguousInheritedFieldsAreOmittedWhileDiamondFieldRemainsVisible() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/Top.java",
            "package org.apache.ignite.internal;\n" +
            "public interface Top { int SHARED = 9; }\n",

            "org/apache/ignite/internal/Left.java",
            "package org.apache.ignite.internal;\n" +
            "public interface Left extends Top { int X = 2; }\n",

            "org/apache/ignite/internal/Right.java",
            "package org.apache.ignite.internal;\n" +
            "public interface Right extends Top { int X = 1; }\n",

            "org/apache/ignite/api/ApiLR.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.*;\n" +
            "public interface ApiLR extends Left, Right {}\n",

            "org/apache/ignite/api/ApiRL.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.*;\n" +
            "public interface ApiRL extends Right, Left {}\n"
        ));

        assertTrue(!rows.containsKey("org.apache.ignite.api.ApiLR#X"), "ambiguous field leaked on Left, Right");
        assertTrue(!rows.containsKey("org.apache.ignite.api.ApiRL#X"), "ambiguous field leaked on Right, Left");
        assertEquals("public static final int SHARED = 9", rows.get("org.apache.ignite.api.ApiLR#SHARED").value);
        assertEquals("public static final int SHARED = 9", rows.get("org.apache.ignite.api.ApiRL#SHARED").value);
    }

    /** Accessible member types of internal supertypes are described on the public subtype unless hidden by a subtype member. */
    private static void inheritedNestedTypesFromInternalSuperclassAreDescribedUnlessHidden() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/Hidden.java",
            "package org.apache.ignite.internal;\n" +
            "@Deprecated\n" +
            "public class Hidden {\n" +
            "    public static class Builder {\n" +
            "        public void build() {}\n" +
            "    }\n" +
            "    public static class Shadowed {\n" +
            "        public void oldOp() {}\n" +
            "    }\n" +
            "}\n",

            "org/apache/ignite/api/ApiWithNested.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.Hidden;\n" +
            "public class ApiWithNested extends Hidden {\n" +
            "    private static class Shadowed {}\n" +
            "}\n"
        ));

        Row builder = rows.get("org.apache.ignite.api.ApiWithNested.Builder");
        assertEquals("public static class Builder", builder.value);
        assertEquals("", builder.flags);
        assertEquals("", builder.deprecation);
        assertEquals("public Builder()", rows.get("org.apache.ignite.api.ApiWithNested.Builder#<init>()").value);
        assertEquals("public void build()", rows.get("org.apache.ignite.api.ApiWithNested.Builder#build()").value);
        assertTrue(!rows.containsKey("org.apache.ignite.api.ApiWithNested.Shadowed"), "hidden nested type leaked");
        assertTrue(!rows.containsKey("org.apache.ignite.api.ApiWithNested.Shadowed#oldOp()"), "hidden nested type method leaked");
    }

    /** Non-static inner classes inherited from a generic internal superclass substitute the public subtype's type arguments. */
    private static void inheritedInnerClassSubstitutesOuterTypeArgumentsFromPublicSubtype() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/Hidden.java",
            "package org.apache.ignite.internal;\n" +
            "import java.util.function.Supplier;\n" +
            "public class Hidden<T> {\n" +
            "    public class Options implements Supplier<T> {\n" +
            "        public T field;\n" +
            "        public Options(T init) {}\n" +
            "        @Override public T get() { return null; }\n" +
            "    }\n" +
            "}\n",

            "org/apache/ignite/api/StringApi.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.Hidden;\n" +
            "public class StringApi extends Hidden<String> {}\n",

            "org/apache/ignite/api/IntApi.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.Hidden;\n" +
            "public class IntApi extends Hidden<Integer> {}\n",

            "org/apache/ignite/api/GenApi.java",
            "package org.apache.ignite.api;\n" +
            "import java.util.List;\n" +
            "import org.apache.ignite.internal.Hidden;\n" +
            "public class GenApi<V> extends Hidden<List<V>> {}\n"
        ));

        assertEquals("public class Options : java.util.function.Supplier<java.lang.String>",
            rows.get("org.apache.ignite.api.StringApi.Options").value);
        assertEquals("public java.lang.String field",
            rows.get("org.apache.ignite.api.StringApi.Options#field").value);
        assertEquals("public Options(java.lang.String)",
            rows.get("org.apache.ignite.api.StringApi.Options#<init>(java.lang.String)").value);
        assertEquals("public java.lang.String get()",
            rows.get("org.apache.ignite.api.StringApi.Options#get()").value);
        assertEquals("public java.lang.Integer get()",
            rows.get("org.apache.ignite.api.IntApi.Options#get()").value);
        assertEquals("public java.util.List<#1.1> get()",
            rows.get("org.apache.ignite.api.GenApi.Options#get()").value);
    }

    /** Protected members cannot be reached by users on a final class. */
    private static void finalClassOmitsProtectedMembers() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/FieldBase.java",
            "package org.apache.ignite.internal;\n" +
            "public class FieldBase {\n" +
            "    protected int visible;\n" +
            "}\n",

            "org/apache/ignite/api/FinalSub.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.FieldBase;\n" +
            "public final class FinalSub extends FieldBase {}\n"
        ));

        assertTrue(!rows.containsKey("org.apache.ignite.api.FinalSub#visible"), "protected field exposed on final class");
    }

    /** Static methods of internal interfaces are not inherited, while default methods are. */
    private static void staticMethodsOfInternalInterfacesAreNotInherited() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/InternalOps.java",
            "package org.apache.ignite.internal;\n" +
            "public interface InternalOps {\n" +
            "    static void helper() {}\n" +
            "    default int version() { return 1; }\n" +
            "}\n",

            "org/apache/ignite/api/PubOps.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.InternalOps;\n" +
            "public class PubOps implements InternalOps {}\n"
        ));

        assertTrue(!rows.containsKey("org.apache.ignite.api.PubOps#helper()"), "static interface method inherited");
        assertEquals("public default int version()", rows.get("org.apache.ignite.api.PubOps#version()").value);
    }

    /** Non-static inner classes of generic outer types retain outer type arguments, and type variable names are positional. */
    private static void parameterizedEnclosingTypesKeepOuterTypeArguments() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/Outer.java",
            "package org.apache.ignite.api;\n" +
            "public class Outer<K> {\n" +
            "    public class Inner {\n" +
            "        public K key() { return null; }\n" +
            "    }\n" +
            "    public class InnerGen<V> {}\n" +
            "    public Outer<String>.Inner strInner() { return null; }\n" +
            "    public Outer<Integer>.Inner intInner() { return null; }\n" +
            "    public Outer<String>.InnerGen<Long> strInnerGen() { return null; }\n" +
            "}\n"
        ));

        assertEquals("public org.apache.ignite.api.Outer<java.lang.String>.Inner strInner()",
            rows.get("org.apache.ignite.api.Outer#strInner()").value);
        assertEquals("public org.apache.ignite.api.Outer<java.lang.Integer>.Inner intInner()",
            rows.get("org.apache.ignite.api.Outer#intInner()").value);
        assertEquals("public org.apache.ignite.api.Outer<java.lang.String>.InnerGen<java.lang.Long> strInnerGen()",
            rows.get("org.apache.ignite.api.Outer#strInnerGen()").value);
        assertEquals("public #1.1 key()", rows.get("org.apache.ignite.api.Outer.Inner#key()").value);
    }

    /** Enum ordinals come from declaration order without <clinit>, and constant class bodies do not add sealed/permits noise. */
    private static void enumsPreserveConstantOrderAndIgnoreConstantClassBodies() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/Mode.java",
            "package org.apache.ignite.api;\n" +
            "public enum Mode {\n" +
            "    SECOND {}, FIRST;\n" +
            "    static { if (true) throw new AssertionError(\"enum clinit must not execute\"); }\n" +
            "}\n"
        ));

        assertEquals("public enum Mode", rows.get("org.apache.ignite.api.Mode").value);
        assertEquals("public static final org.apache.ignite.api.Mode SECOND #0", rows.get("org.apache.ignite.api.Mode#SECOND").value);
        assertEquals("public static final org.apache.ignite.api.Mode FIRST #1", rows.get("org.apache.ignite.api.Mode#FIRST").value);
    }

    /** Sealed types record the sealed modifier and sorted permitted subtypes, distinct from final and non-sealed subtypes. */
    private static void sealedTypesRecordModifiersAndSortedPermittedSubtypes() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/Event.java",
            "package org.apache.ignite.api;\n" +
            "public sealed interface Event permits StopEvent, StartEvent {}\n",

            "org/apache/ignite/api/StartEvent.java",
            "package org.apache.ignite.api;\n" +
            "public non-sealed class StartEvent implements Event {}\n",

            "org/apache/ignite/api/StopEvent.java",
            "package org.apache.ignite.api;\n" +
            "public final class StopEvent implements Event {}\n"
        ));

        assertEquals(
            "public sealed interface Event permits org.apache.ignite.api.StartEvent, org.apache.ignite.api.StopEvent",
            rows.get("org.apache.ignite.api.Event").value
        );
        assertEquals("public class StartEvent : org.apache.ignite.api.Event", rows.get("org.apache.ignite.api.StartEvent").value);
        assertEquals("public final class StopEvent : org.apache.ignite.api.Event", rows.get("org.apache.ignite.api.StopEvent").value);
    }

    /** Record declarations include ordered component types and names, and component accessors resolve to component lines. */
    private static void recordsDescribeOrderedComponentTypesAndNames() throws Exception {
        Map<String, Row> xy = describeSingleModule(Map.of(
            "org/apache/ignite/api/Point.java",
            "package org.apache.ignite.api;\n" +
            "public record Point<T>(\n" +
            "    @Deprecated(forRemoval = true)\n" +
            "    int x,\n" +
            "    int y,\n" +
            "    T... tags\n" +
            ") {\n" +
            "    @SafeVarargs\n" +
            "    public Point {}\n" +
            "}\n"
        ));
        Map<String, Row> yx = describeSingleModule(Map.of(
            "org/apache/ignite/api/Point.java",
            "package org.apache.ignite.api;\n" +
            "public record Point<U>(int y, int x, U... tags) {\n" +
            "    @SafeVarargs\n" +
            "    public Point {}\n" +
            "}\n"
        ));

        assertEquals("public final record Point<#1>(int x, int y, #1... tags)", xy.get("org.apache.ignite.api.Point").value);
        assertEquals("public final record Point<#1>(int y, int x, #1... tags)", yx.get("org.apache.ignite.api.Point").value);

        Row xAcc = xy.get("org.apache.ignite.api.Point#x()");
        assertEquals("@Deprecated(forRemoval = true) public int x()", xAcc.value);
        assertEquals("deprecated", xAcc.flags);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Point.java:4", xAcc.location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Point.java:3", xAcc.deprecation);
    }

    /** Annotations describe sorted @Target values, @Retention, @Inherited, @Repeatable container and element defaults. */
    private static void annotationsDescribeTargetsRetentionRepeatabilityAndDefaults() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/Mode.java",
            "package org.apache.ignite.api;\n" +
            "public enum Mode { SECOND, FIRST }\n",

            "org/apache/ignite/api/Tags.java",
            "package org.apache.ignite.api;\n" +
            "import java.lang.annotation.*;\n" +
            "@Target({ElementType.TYPE, ElementType.METHOD})\n" +
            "@Retention(RetentionPolicy.RUNTIME)\n" +
            "@Inherited\n" +
            "public @interface Tags { Tag[] value(); }\n",

            "org/apache/ignite/api/Tag.java",
            "package org.apache.ignite.api;\n" +
            "import java.lang.annotation.*;\n" +
            "@Target({ElementType.TYPE, ElementType.METHOD})\n" +
            "@Retention(RetentionPolicy.RUNTIME)\n" +
            "@Inherited\n" +
            "@Repeatable(Tags.class)\n" +
            "public @interface Tag {\n" +
            "    Mode mode() default Mode.FIRST;\n" +
            "}\n"
        ));

        assertEquals(
            "public @interface Tag @Target{METHOD, TYPE} @Retention(RUNTIME) @Inherited @Repeatable(org.apache.ignite.api.Tags.class)",
            rows.get("org.apache.ignite.api.Tag").value
        );
        assertEquals("public abstract org.apache.ignite.api.Mode mode() default org.apache.ignite.api.Mode.FIRST",
            rows.get("org.apache.ignite.api.Tag#mode()").value);
    }

    /** @Deprecated and @IgniteExperimental set flags and deprecation locations from the member or enclosing type, not packages. */
    private static void deprecatedAndExperimentalMarksSetFlagsAndLocations() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/package-info.java",
            "@Deprecated\n" +
            "package org.apache.ignite.api;\n",

            "org/apache/ignite/api/OldOuter.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.lang.IgniteExperimental;\n" +
            "@Deprecated\n" +
            "public class OldOuter {\n" +
            "    public void inheritedMark() {}\n" +
            "    @Deprecated\n" +
            "    @IgniteExperimental\n" +
            "    public void ownMark() {}\n" +
            "    @Deprecated(forRemoval = true)\n" +
            "    public void terminalMark() {}\n" +
            "}\n",

            "org/apache/ignite/api/Plain.java",
            "package org.apache.ignite.api;\n" +
            "public class Plain {}\n"
        ));

        Row plain = rows.get("org.apache.ignite.api.Plain");
        assertEquals("", plain.flags);
        assertEquals("", plain.deprecation);

        Row inherited = rows.get("org.apache.ignite.api.OldOuter#inheritedMark()");
        assertEquals("public void inheritedMark()", inherited.value);
        assertEquals("deprecated", inherited.flags);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/OldOuter.java:5", inherited.location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/OldOuter.java:3", inherited.deprecation);

        Row own = rows.get("org.apache.ignite.api.OldOuter#ownMark()");
        assertEquals("@Deprecated @IgniteExperimental public void ownMark()", own.value);
        assertEquals("deprecated,experimental", own.flags);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/OldOuter.java:8", own.location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/OldOuter.java:6", own.deprecation);

        Row terminal = rows.get("org.apache.ignite.api.OldOuter#terminalMark()");
        assertEquals("@Deprecated(forRemoval = true) public void terminalMark()", terminal.value);
        assertEquals("deprecated", terminal.flags);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/OldOuter.java:10", terminal.location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/OldOuter.java:9", terminal.deprecation);
    }

    /** Removing a duplicate @IgniteExperimental from a member keeps it experimental until the enclosing type stabilizes. */
    private static void experimentalEnclosingTypeKeepsMembersExperimentalUntilTypeStabilizes() throws Exception {
        Map<String, Row> withDuplicate = describeSingleModule(Map.of(
            "org/apache/ignite/api/ExpOuter.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.lang.IgniteExperimental;\n" +
            "@IgniteExperimental\n" +
            "public class ExpOuter {\n" +
            "    @IgniteExperimental\n" +
            "    public void op() {}\n" +
            "}\n"
        ));
        Map<String, Row> classOnly = describeSingleModule(Map.of(
            "org/apache/ignite/api/ExpOuter.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.lang.IgniteExperimental;\n" +
            "@IgniteExperimental\n" +
            "public class ExpOuter {\n" +
            "    public void op() {}\n" +
            "}\n"
        ));
        Map<String, Row> stabilized = describeSingleModule(Map.of(
            "org/apache/ignite/api/ExpOuter.java",
            "package org.apache.ignite.api;\n" +
            "public class ExpOuter {\n" +
            "    public void op() {}\n" +
            "}\n"
        ));

        assertEquals("@IgniteExperimental public void op()", withDuplicate.get("org.apache.ignite.api.ExpOuter#op()").value);
        assertEquals("experimental", withDuplicate.get("org.apache.ignite.api.ExpOuter#op()").flags);

        assertEquals("public void op()", classOnly.get("org.apache.ignite.api.ExpOuter#op()").value);
        assertEquals("experimental", classOnly.get("org.apache.ignite.api.ExpOuter#op()").flags);

        assertEquals("public class ExpOuter", stabilized.get("org.apache.ignite.api.ExpOuter").value);
        assertEquals("", stabilized.get("org.apache.ignite.api.ExpOuter").flags);
        assertEquals("", stabilized.get("org.apache.ignite.api.ExpOuter#op()").flags);
    }

    /** Classes compiled from generated sources outside the module's sourceDirectory are skipped. */
    private static void generatedTypesWithoutSourceUnderModuleSourceDirAreSkipped() throws Exception {
        Path root = Files.createTempDirectory("describe-gen-test-");

        try {
            writePoms(root, List.of("ignite-core"), Map.of("ignite-core", "modules/core"));

            Path expFile = writeFile(root.resolve("modules/core/src/main/java"),
                "org/apache/ignite/lang/IgniteExperimental.java", EXPERIMENTAL_SRC);
            Path mainFile = writeFile(root.resolve("modules/core/src/main/java"), "org/apache/ignite/api/RealApi.java",
                "package org.apache.ignite.api;\npublic class RealApi {}\n");
            Path genFile = writeFile(root.resolve("modules/core/target/generated-sources"), "org/apache/ignite/api/GeneratedMessage.java",
                "package org.apache.ignite.api;\npublic class GeneratedMessage {}\n");

            compile(List.of(expFile, mainFile, genFile), root.resolve("modules/core/target/classes"));

            Map<String, Row> rows = runJavaApi(root);

            assertTrue(rows.containsKey("org.apache.ignite.api.RealApi"), "real API class missing");
            assertTrue(!rows.containsKey("org.apache.ignite.api.GeneratedMessage"), "generated class must be skipped");
        }
        finally {
            deleteTree(root);
        }
    }

    /** SourceIndex locates members inherited from an auxiliary package-private superclass declared in the same .java file. */
    private static void sourceIndexFindsPackagePrivateSuperclassInSameSourceFile() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/PubInSameFile.java",
            "package org.apache.ignite.api;\n" +
            "class SameFileBase {\n" +
            "    @Deprecated\n" +
            "    public void legacy() {}\n" +
            "}\n" +
            "public class PubInSameFile extends SameFileBase {}\n"
        ));

        Row legacy = rows.get("org.apache.ignite.api.PubInSameFile#legacy()");
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/PubInSameFile.java:4", legacy.location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/PubInSameFile.java:3", legacy.deprecation);
    }

    /** SourceIndex runs type attribution when a record declares a single explicit constructor or equals overload of same arity. */
    private static void sourceIndexDistinguishesSyntheticAndExplicitRecordMembersOfSameArity() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/Box.java",
            "package org.apache.ignite.api;\n" +
            "public record Box(String s) {\n" +
            "    public Box(int id) { this(Integer.toString(id)); }\n" +
            "    public boolean equals(Box other) { return other != null; }\n" +
            "}\n"
        ));

        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Box.java:2",
            rows.get("org.apache.ignite.api.Box#<init>(java.lang.String)").location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Box.java:3",
            rows.get("org.apache.ignite.api.Box#<init>(int)").location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Box.java:2",
            rows.get("org.apache.ignite.api.Box#equals(java.lang.Object)").location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Box.java:4",
            rows.get("org.apache.ignite.api.Box#equals(org.apache.ignite.api.Box)").location);
    }

    /** SourceIndex distinguishes generic overloads by erased bounds, varargs and type-use annotations. */
    private static void sourceIndexTellsApartGenericAndTypeAnnotatedOverloads() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/TypeAnn.java",
            "package org.apache.ignite.api;\n" +
            "import java.lang.annotation.*;\n" +
            "@Target(ElementType.TYPE_USE)\n" +
            "public @interface TypeAnn {}\n",

            "org/apache/ignite/api/Overloads.java",
            "package org.apache.ignite.api;\n" +
            "public class Overloads {\n" +
            "    @Deprecated\n" +
            "    public <T> void reg(short id, T item) {}\n" +
            "    @Deprecated\n" +
            "    public <T extends Number> void reg(short id, T item) {}\n" +
            "    @Deprecated\n" +
            "    public void reg(short id, @TypeAnn String item) {}\n" +
            "    public void bytes(byte @TypeAnn [] arr) {}\n" +
            "    public void bytes(@TypeAnn int... arr) {}\n" +
            "    public void names(java.lang.@TypeAnn String... items) {}\n" +
            "}\n"
        ));

        Row regObj = rows.get("org.apache.ignite.api.Overloads#reg(short,java.lang.Object)");
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Overloads.java:4", regObj.location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Overloads.java:3", regObj.deprecation);

        Row regNum = rows.get("org.apache.ignite.api.Overloads#reg(short,java.lang.Number)");
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Overloads.java:6", regNum.location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Overloads.java:5", regNum.deprecation);

        Row regStr = rows.get("org.apache.ignite.api.Overloads#reg(short,java.lang.String)");
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Overloads.java:8", regStr.location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Overloads.java:7", regStr.deprecation);

        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Overloads.java:9",
            rows.get("org.apache.ignite.api.Overloads#bytes(byte[])").location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Overloads.java:10",
            rows.get("org.apache.ignite.api.Overloads#bytes(int[])").location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Overloads.java:11",
            rows.get("org.apache.ignite.api.Overloads#names(java.lang.String[])").location);
    }

    /** SourceIndex skips constructor type parameters that mention the class name on an earlier line. */
    private static void sourceIndexFindsGenericConstructorLineAfterMultilineTypeBound() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/GenericCtor.java",
            "package org.apache.ignite.api;\n" +
            "public class GenericCtor {\n" +
            "    public <T extends\n" +
            "        GenericCtor>\n" +
            "    GenericCtor(T other) {}\n" +
            "}\n"
        ));

        assertEquals("modules/core/src/main/java/org/apache/ignite/api/GenericCtor.java:5",
            rows.get("org.apache.ignite.api.GenericCtor#<init>(org.apache.ignite.api.GenericCtor)").location);
    }

    /** SourceIndex locates C-style array declarations and skips unbalanced parentheses inside annotation string literals. */
    private static void sourceIndexFindsCStyleArrayDeclarationsAndSkipsAnnotationLiterals() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/ValAnn.java",
            "package org.apache.ignite.api;\n" +
            "import java.lang.annotation.*;\n" +
            "@Target(ElementType.TYPE_USE)\n" +
            "public @interface ValAnn { String value() default \"\"; }\n",

            "org/apache/ignite/api/CStyle.java",
            "package org.apache.ignite.api;\n" +
            "public class CStyle {\n" +
            "    public int\n" +
            "        legacyField @ValAnn(\"a(b\") [];\n" +
            "    public int @ValAnn(\"x)y(\") []\n" +
            "        annotatedReturn() { return null; }\n" +
            "    public int\n" +
            "        cStyleReturn() @ValAnn(\"a(b\") [] { return null; }\n" +
            "}\n"
        ));

        assertEquals("modules/core/src/main/java/org/apache/ignite/api/CStyle.java:4",
            rows.get("org.apache.ignite.api.CStyle#legacyField").location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/CStyle.java:6",
            rows.get("org.apache.ignite.api.CStyle#annotatedReturn()").location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/CStyle.java:8",
            rows.get("org.apache.ignite.api.CStyle#cStyleReturn()").location);
    }

    /** Comments mentioning a member name and custom non-java.lang @Deprecated annotations do not mislead SourceIndex. */
    private static void sourceIndexIgnoresCommentsBeforeNamesAndNonJavaLangDeprecated() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/internal/Deprecated.java",
            "package org.apache.ignite.internal;\n" +
            "import java.lang.annotation.*;\n" +
            "@Retention(RetentionPolicy.RUNTIME)\n" +
            "public @interface Deprecated {}\n",

            "org/apache/ignite/api/Commented.java",
            "package org.apache.ignite.api;\n" +
            "import org.apache.ignite.internal.Deprecated;\n" +
            "public class Commented {\n" +
            "    @Deprecated\n" +
            "    public void\n" +
            "        /* action must not match inside this comment */\n" +
            "        action() {}\n" +
            "    @java.lang.Deprecated\n" +
            "    public void realOld() {}\n" +
            "}\n"
        ));

        Row action = rows.get("org.apache.ignite.api.Commented#action()");
        assertEquals("", action.flags);
        assertEquals("", action.deprecation);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Commented.java:7", action.location);

        Row realOld = rows.get("org.apache.ignite.api.Commented#realOld()");
        assertEquals("deprecated", realOld.flags);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Commented.java:9", realOld.location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Commented.java:8", realOld.deprecation);
    }

    /** Overloads taking types with the same simple name from different packages resolve to their distinct source lines. */
    private static void sourceIndexDisambiguatesOverloadsWithSameSimpleNameFromDifferentPackages() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/Other.java",
            "package org.apache.ignite.api;\n" +
            "public class Other {\n" +
            "    public interface Entry<K, V> {}\n" +
            "}\n",

            "org/apache/ignite/api/Store.java",
            "package org.apache.ignite.api;\n" +
            "import java.util.Map.Entry;\n" +
            "public class Store {\n" +
            "    public void accept(Entry<String, Integer> mapEntry) {}\n" +
            "    public void accept(Other.Entry<String, Integer> otherEntry) {}\n" +
            "    public static class Shadowing {\n" +
            "        public interface Entry<K, V> {}\n" +
            "        public void accept(Entry<String, Integer> ownEntry) {}\n" +
            "        public void accept(java.util.Map.Entry<String, Integer> mapEntry) {}\n" +
            "    }\n" +
            "}\n"
        ));

        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Store.java:4",
            rows.get("org.apache.ignite.api.Store#accept(java.util.Map.Entry)").location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Store.java:5",
            rows.get("org.apache.ignite.api.Store#accept(org.apache.ignite.api.Other.Entry)").location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Store.java:8",
            rows.get("org.apache.ignite.api.Store.Shadowing#accept(org.apache.ignite.api.Store.Shadowing.Entry)").location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/Store.java:9",
            rows.get("org.apache.ignite.api.Store.Shadowing#accept(java.util.Map.Entry)").location);
    }

    /** Wildcard-imported qualified types (Map.Entry) and same-package simple types (Entry) resolve to distinct lines. */
    private static void sourceIndexDisambiguatesWildcardAndSamePackageOverloads() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/Entry.java",
            "package org.apache.ignite.api;\n" +
            "public interface Entry<K, V> {}\n",

            "org/apache/ignite/api/WildcardStore.java",
            "package org.apache.ignite.api;\n" +
            "import java.util.*;\n" +
            "public class WildcardStore {\n" +
            "    public void accept(Entry<String, Integer> samePkg) {}\n" +
            "    public void accept(Map.Entry<String, Integer> utilMap) {}\n" +
            "}\n"
        ));

        assertEquals("modules/core/src/main/java/org/apache/ignite/api/WildcardStore.java:4",
            rows.get("org.apache.ignite.api.WildcardStore#accept(org.apache.ignite.api.Entry)").location);
        assertEquals("modules/core/src/main/java/org/apache/ignite/api/WildcardStore.java:5",
            rows.get("org.apache.ignite.api.WildcardStore#accept(java.util.Map.Entry)").location);
    }

    /** A public class with '$' and digits in its identifier is distinguished from anonymous classes by NestingKind. */
    private static void publicClassWithDollarAndDigitsInNameIsNotTreatedAsAnonymous() throws Exception {
        Map<String, Row> rows = describeSingleModule(Map.of(
            "org/apache/ignite/api/Tuple$1.java",
            "package org.apache.ignite.api;\n" +
            "public class Tuple$1 {\n" +
            "    private final Runnable anon = new Runnable() { @Override public void run() {} };\n" +
            "}\n"
        ));

        assertTrue(rows.containsKey("org.apache.ignite.api.Tuple$1"), "Tuple$1 top-level class was wrongly skipped");
    }

    /** Moving or renaming @IgniteExperimental fails JavaApi fast instead of silently dropping experimental flags. */
    private static void missingIgniteExperimentalAnnotationFailsFast() throws Exception {
        Path root = Files.createTempDirectory("describe-missing-exp-");

        try {
            writePoms(root, List.of("ignite-core"), Map.of("ignite-core", "modules/core"));

            Path src = writeFile(root.resolve("modules/core/src/main/java"), "org/apache/ignite/api/OnlyClass.java",
                "package org.apache.ignite.api;\npublic class OnlyClass {}\n");
            compile(List.of(src), root.resolve("modules/core/target/classes"));

            boolean threw = false;

            try (BuiltTree tree = new BuiltTree(root)) {
                new JavaApi().describe(tree, new Declarations());
            }
            catch (IllegalStateException e) {
                threw = e.getMessage().contains("IgniteExperimental");
            }

            assertTrue(threw, "expected IllegalStateException when IgniteExperimental is missing");
        }
        finally {
            deleteTree(root);
        }
    }

    /** BOM modules nested deeper than three directories are discovered, and source-less BOM modules are allowed. */
    private static void bomModulesNestedDeeperThanThreeDirectoriesAreDiscovered() throws Exception {
        Path root = Files.createTempDirectory("describe-deep-bom-");

        try {
            writePoms(root, List.of("ignite-deep", "ignite-empty", "ignite-missing-in-repo"), Map.of(
                "ignite-deep", "modules/a/b/c/deep",
                "ignite-empty", "modules/empty"
            ));

            Path expSrc = writeFile(root.resolve("modules/a/b/c/deep/src/main/java"),
                "org/apache/ignite/lang/IgniteExperimental.java", EXPERIMENTAL_SRC);
            Path deepSrc = writeFile(root.resolve("modules/a/b/c/deep/src/main/java"), "org/apache/ignite/api/Deep.java",
                "package org.apache.ignite.api;\npublic class Deep {}\n");
            compile(List.of(expSrc, deepSrc), root.resolve("modules/a/b/c/deep/target/classes"));

            Map<String, Row> rows = runJavaApi(root);
            assertTrue(rows.containsKey("org.apache.ignite.api.Deep"), "deep BOM module was not discovered");
        }
        finally {
            deleteTree(root);
        }
    }

    /** MavenTree resolves relocated BOMs, non-modules/ module directories and custom sourceDirectory/outputDirectory paths. */
    private static void mavenTreeResolvesCustomDirectoriesAndRelocatedBom() throws Exception {
        Path root = Files.createTempDirectory("describe-custom-dirs-");

        try {
            writeFile(root, "pom.xml",
                "<project>\n" +
                "  <groupId>org.apache.ignite</groupId>\n" +
                "  <artifactId>ignite-root</artifactId>\n" +
                "  <version>3.0-SNAPSHOT</version>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <modules>\n" +
                "    <module>bom</module>\n" +
                "    <module>top-api</module>\n" +
                "  </modules>\n" +
                "</project>\n");

            writeFile(root, "bom/pom.xml",
                "<project>\n" +
                "  <parent><groupId>org.apache.ignite</groupId><artifactId>ignite-root</artifactId></parent>\n" +
                "  <artifactId>ignite-bom</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <dependencyManagement><dependencies>\n" +
                "    <dependency><groupId>${project.groupId}</groupId><artifactId>ignite-top-api</artifactId></dependency>\n" +
                "  </dependencies></dependencyManagement>\n" +
                "</project>\n");

            writeFile(root, "top-api/pom.xml",
                "<project>\n" +
                "  <parent><groupId>org.apache.ignite</groupId><artifactId>ignite-root</artifactId></parent>\n" +
                "  <artifactId>ignite-top-api</artifactId>\n" +
                "  <build>\n" +
                "    <sourceDirectory>java-src</sourceDirectory>\n" +
                "    <outputDirectory>out/classes</outputDirectory>\n" +
                "  </build>\n" +
                "</project>\n");

            Path exp = writeFile(root.resolve("top-api/java-src"), "org/apache/ignite/lang/IgniteExperimental.java", EXPERIMENTAL_SRC);
            Path pub = writeFile(root.resolve("top-api/java-src"), "org/apache/ignite/spi/PubSpi.java",
                "package org.apache.ignite.spi;\npublic class PubSpi {}\n");
            compile(List.of(exp, pub), root.resolve("top-api/out/classes"));

            Map<String, Row> rows = runJavaApi(root);
            assertEquals("top-api/java-src/org/apache/ignite/spi/PubSpi.java:2", rows.get("org.apache.ignite.spi.PubSpi").location);
        }
        finally {
            deleteTree(root);
        }
    }

    /** MavenTree fails with an explicit ignite-bom error when ignite-bom is missing, instead of picking another *-bom POM. */
    private static void mavenTreeFailsWhenIgniteBomDisappearsEvenIfAnotherBomExists() throws Exception {
        Path root = Files.createTempDirectory("describe-missing-bom-");

        try {
            writeFile(root, "pom.xml",
                "<project>\n" +
                "  <groupId>org.apache.ignite</groupId>\n" +
                "  <artifactId>ignite-root</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <modules><module>other-bom</module></modules>\n" +
                "</project>\n");

            writeFile(root, "other-bom/pom.xml",
                "<project>\n" +
                "  <groupId>org.apache.ignite</groupId>\n" +
                "  <artifactId>other-bom</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <dependencyManagement><dependencies/></dependencyManagement>\n" +
                "</project>\n");

            boolean threw = false;

            try {
                new MavenTree(root).bomModules();
            }
            catch (IllegalStateException e) {
                threw = e.getMessage().contains("ignite-bom");
            }

            assertTrue(threw, "expected IllegalStateException naming ignite-bom");
        }
        finally {
            deleteTree(root);
        }
    }

    /** MavenTree selects the minimal profile set (including nested profile owners) and omits inactive profile directories. */
    private static void mavenTreeSelectsMinimalRequiredProfilesAndExcludesInactiveWatchPaths() throws Exception {
        Path root = Files.createTempDirectory("describe-profiles-");

        try {
            writeFile(root, "pom.xml",
                "<project>\n" +
                "  <groupId>org.apache.ignite</groupId>\n" +
                "  <artifactId>ignite-root</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <modules><module>bom</module></modules>\n" +
                "  <profiles>\n" +
                "    <profile><id>all-heavy</id><modules><module>ext-group</module><module>docs</module></modules></profile>\n" +
                "    <profile><id>ext-group</id><modules><module>ext-group</module></modules></profile>\n" +
                "    <profile><id>docs</id><modules><module>docs</module></modules></profile>\n" +
                "  </profiles>\n" +
                "</project>\n");

            writeFile(root, "bom/pom.xml",
                "<project>\n" +
                "  <groupId>org.apache.ignite</groupId>\n" +
                "  <artifactId>ignite-bom</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <dependencyManagement><dependencies>\n" +
                "    <dependency><groupId>org.apache.ignite</groupId><artifactId>ignite-opt-ext</artifactId></dependency>\n" +
                "  </dependencies></dependencyManagement>\n" +
                "</project>\n");

            writeFile(root, "ext-group/pom.xml",
                "<project>\n" +
                "  <groupId>org.apache.ignite</groupId>\n" +
                "  <artifactId>ignite-ext-group</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <profiles>\n" +
                "    <profile><id>ext-leaf</id><modules><module>opt-ext</module></modules></profile>\n" +
                "  </profiles>\n" +
                "</project>\n");

            writeFile(root, "ext-group/opt-ext/pom.xml",
                "<project><groupId>org.apache.ignite</groupId><artifactId>ignite-opt-ext</artifactId></project>\n");

            writeFile(root, "docs/pom.xml",
                "<project><groupId>org.apache.ignite</groupId><artifactId>ignite-docs</artifactId><packaging>pom</packaging></project>\n");

            MavenTree maven = new MavenTree(root);
            assertEquals(Set.of("ext-leaf", "ext-group"), maven.requiredProfiles());
            assertEquals(Set.of("pom.xml", "bom", "ext-group"), maven.watchPaths());
        }
        finally {
            deleteTree(root);
        }
    }

    /** MavenTree follows multi-level <parent><relativePath> chains even when parent POMs are omitted from <modules>. */
    private static void mavenTreeResolvesTransitiveParentPomsOutsideModulesList() throws Exception {
        Path root = Files.createTempDirectory("describe-parents-");

        try {
            writeFile(root, "pom.xml",
                "<project>\n" +
                "  <groupId>org.apache.ignite</groupId>\n" +
                "  <artifactId>ignite-root</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <modules><module>bom</module><module>core</module></modules>\n" +
                "</project>\n");

            writeFile(root, "top-parent/pom.xml",
                "<project>\n" +
                "  <groupId>org.apache.ignite</groupId>\n" +
                "  <artifactId>top-parent</artifactId>\n" +
                "  <version>3.0-SNAPSHOT</version>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <properties><org.group>org.apache.ignite</org.group></properties>\n" +
                "</project>\n");

            writeFile(root, "mid-parent/pom.xml",
                "<project>\n" +
                "  <parent>\n" +
                "    <groupId>org.apache.ignite</groupId>\n" +
                "    <artifactId>top-parent</artifactId>\n" +
                "    <relativePath>../top-parent/pom.xml</relativePath>\n" +
                "  </parent>\n" +
                "  <artifactId>mid-parent</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "</project>\n");

            writeFile(root, "bom/pom.xml",
                "<project>\n" +
                "  <parent>\n" +
                "    <groupId>org.apache.ignite</groupId>\n" +
                "    <artifactId>mid-parent</artifactId>\n" +
                "    <relativePath>../mid-parent/pom.xml</relativePath>\n" +
                "  </parent>\n" +
                "  <artifactId>ignite-bom</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <dependencyManagement><dependencies>\n" +
                "    <dependency><groupId>${org.group}</groupId><artifactId>ignite-core</artifactId></dependency>\n" +
                "  </dependencies></dependencyManagement>\n" +
                "</project>\n");

            writeFile(root, "core/pom.xml",
                "<project>\n" +
                "  <parent>\n" +
                "    <groupId>org.apache.ignite</groupId>\n" +
                "    <artifactId>mid-parent</artifactId>\n" +
                "    <relativePath>../mid-parent/pom.xml</relativePath>\n" +
                "  </parent>\n" +
                "  <artifactId>ignite-core</artifactId>\n" +
                "</project>\n");

            MavenTree maven = new MavenTree(root);
            assertEquals(1, maven.bomModules().size());
            assertEquals(Set.of("pom.xml", "bom", "mid-parent", "top-parent", "core"), maven.watchPaths());
        }
        finally {
            deleteTree(root);
        }
    }

    /** MavenTree applies aggregate javadoc excludes from parent/root POMs and ignores inactive profiles inside BOM modules. */
    private static void mavenTreeHonorsAggregateJavadocExcludesAndIgnoresBomModuleProfiles() throws Exception {
        Path root = Files.createTempDirectory("describe-javadoc-");

        try {
            writeFile(root, "pom.xml",
                "<project>\n" +
                "  <groupId>org.apache.ignite</groupId>\n" +
                "  <artifactId>ignite-root</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <modules><module>parent</module><module>bom</module><module>schedule</module><module>benchmarks</module></modules>\n" +
                "  <profiles>\n" +
                "    <profile><id>javadoc</id><build><plugins><plugin>\n" +
                "      <artifactId>maven-javadoc-plugin</artifactId>\n" +
                "      <executions><execution><goals><goal>aggregate-no-fork</goal></goals>\n" +
                "        <configuration><excludePackageNames>org.apache.ignite.examples</excludePackageNames></configuration>\n" +
                "      </execution></executions>\n" +
                "    </plugin></plugins></build></profile>\n" +
                "    <profile><id>default-docs</id>\n" +
                "      <activation><activeByDefault>true</activeByDefault></activation>\n" +
                "      <build><plugins><plugin>\n" +
                "        <artifactId>maven-javadoc-plugin</artifactId>\n" +
                "        <configuration><excludePackageNames>org.apache.ignite.compute</excludePackageNames></configuration>\n" +
                "      </plugin></plugins></build>\n" +
                "    </profile>\n" +
                "    <profile><id>private-docs</id><build><plugins><plugin>\n" +
                "      <artifactId>maven-javadoc-plugin</artifactId>\n" +
                "      <executions><execution><goals><goal>aggregate-no-fork</goal></goals>\n" +
                "        <configuration><excludePackageNames>org.apache.ignite.transactions</excludePackageNames></configuration>\n" +
                "      </execution></executions>\n" +
                "    </plugin></plugins></build></profile>\n" +
                "  </profiles>\n" +
                "</project>\n");

            writeFile(root, "parent/pom.xml",
                "<project>\n" +
                "  <groupId>org.apache.ignite</groupId>\n" +
                "  <artifactId>ignite-parent</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <build><plugins><plugin>\n" +
                "    <artifactId>maven-javadoc-plugin</artifactId>\n" +
                "    <configuration><excludePackageNames>*.internal:*.internal.*</excludePackageNames></configuration>\n" +
                "  </plugin></plugins></build>\n" +
                "  <profiles><profile><id>parent-default-docs</id>\n" +
                "    <activation><activeByDefault>true</activeByDefault></activation>\n" +
                "    <build><plugins><plugin>\n" +
                "      <artifactId>maven-javadoc-plugin</artifactId>\n" +
                "      <configuration><excludePackageNames>org.apache.ignite.codegen</excludePackageNames></configuration>\n" +
                "    </plugin></plugins></build>\n" +
                "  </profile></profiles>\n" +
                "</project>\n");

            writeFile(root, "bom/pom.xml",
                "<project>\n" +
                "  <parent><groupId>org.apache.ignite</groupId><artifactId>ignite-parent</artifactId>" +
                "<relativePath>../parent/pom.xml</relativePath></parent>\n" +
                "  <artifactId>ignite-bom</artifactId>\n" +
                "  <packaging>pom</packaging>\n" +
                "  <dependencyManagement><dependencies>\n" +
                "    <dependency><groupId>org.apache.ignite</groupId><artifactId>ignite-schedule</artifactId></dependency>\n" +
                "  </dependencies></dependencyManagement>\n" +
                "</project>\n");

            writeFile(root, "schedule/pom.xml",
                "<project>\n" +
                "  <parent><groupId>org.apache.ignite</groupId><artifactId>ignite-parent</artifactId>" +
                "<relativePath>../parent/pom.xml</relativePath></parent>\n" +
                "  <artifactId>ignite-schedule</artifactId>\n" +
                "  <profiles><profile><id>local-doc</id><build><plugins><plugin>\n" +
                "    <artifactId>maven-javadoc-plugin</artifactId>\n" +
                "    <configuration><excludePackageNames>org.apache.ignite.cache</excludePackageNames></configuration>\n" +
                "  </plugin></plugins></build></profile></profiles>\n" +
                "</project>\n");

            writeFile(root, "benchmarks/pom.xml",
                "<project>\n" +
                "  <groupId>org.apache.ignite</groupId>\n" +
                "  <artifactId>ignite-benchmarks</artifactId>\n" +
                "  <build><plugins><plugin>\n" +
                "    <artifactId>maven-javadoc-plugin</artifactId>\n" +
                "    <configuration><excludePackageNames>org.apache.ignite.*</excludePackageNames></configuration>\n" +
                "  </plugin></plugins></build>\n" +
                "</project>\n");

            MavenTree maven = new MavenTree(root);
            assertTrue(maven.publicPackage("org.apache.ignite.cache"), "BOM module profile exclude leaked into publicPackage");
            assertTrue(maven.publicPackage("org.apache.ignite.compute"),
                "activeByDefault profile in POM with javadoc profile leaked into publicPackage");
            assertTrue(maven.publicPackage("org.apache.ignite.transactions"), "inactive root profile exclude leaked into publicPackage");
            assertTrue(maven.publicPackage("org.apache.ignite.spi"), "non-BOM module exclude leaked into publicPackage");
            assertTrue(!maven.publicPackage("org.apache.ignite.examples"), "root javadoc profile exclude was not applied");
            assertTrue(!maven.publicPackage("org.apache.ignite.codegen"),
                "activeByDefault profile in parent POM without javadoc profile was not applied");
            assertTrue(!maven.publicPackage("org.apache.ignite.spi.internal"), "wildcard *.internal did not match");
            assertTrue(!maven.publicPackage("org.apache.ignite.spi.internal.net"), "wildcard *.internal.* did not match");
        }
        finally {
            deleteTree(root);
        }
    }

    /** A BOM module that has Java sources under its sourceDirectory but no compiled output fails the check. */
    private static void uncompiledBomModuleWithJavaSourcesFailsCheck() throws Exception {
        Path root = Files.createTempDirectory("describe-unbuilt-bom-");

        try {
            writePoms(root, List.of("ignite-unbuilt"), Map.of("ignite-unbuilt", "modules/unbuilt"));
            writeFile(root.resolve("modules/unbuilt/src/main/java"), "org/apache/ignite/api/Unbuilt.java",
                "package org.apache.ignite.api;\npublic class Unbuilt {}\n");

            boolean threw = false;

            try (BuiltTree tree = new BuiltTree(root)) {
                throw new AssertionError("Unexpectedly opened " + tree);
            }
            catch (IllegalStateException e) {
                threw = e.getMessage().contains("ignite-unbuilt") && e.getMessage().contains("modules/unbuilt");
            }

            assertTrue(threw, "expected IllegalStateException for uncompiled BOM module with Java sources");
        }
        finally {
            deleteTree(root);
        }
    }

    /** A BOM module with Java sources whose output directory contains only non-class resources fails the check naming the module. */
    private static void resourceOnlyClassesDirectoryInJavaBomModuleFailsCheckNamingModule() throws Exception {
        Path root = Files.createTempDirectory("describe-resource-only-bom-");

        try {
            writePoms(root, List.of("ignite-core", "ignite-unbuilt"), Map.of(
                "ignite-core", "modules/core",
                "ignite-unbuilt", "modules/unbuilt"
            ));

            Path exp = writeFile(root.resolve("modules/core/src/main/java"),
                "org/apache/ignite/lang/IgniteExperimental.java", EXPERIMENTAL_SRC);
            Path ok = writeFile(root.resolve("modules/core/src/main/java"), "org/apache/ignite/api/Built.java",
                "package org.apache.ignite.api;\npublic class Built {}\n");
            compile(List.of(exp, ok), root.resolve("modules/core/target/classes"));

            writeFile(root.resolve("modules/unbuilt/src/main/java"), "org/apache/ignite/api/Unbuilt.java",
                "package org.apache.ignite.api;\npublic class Unbuilt {}\n");
            writeFile(root.resolve("modules/unbuilt/target/classes"), "META-INF/MANIFEST.MF", "Manifest-Version: 1.0\n");

            boolean threw = false;

            try (BuiltTree tree = new BuiltTree(root)) {
                throw new AssertionError("Unexpectedly opened " + tree);
            }
            catch (IllegalStateException e) {
                threw = e.getMessage().contains("ignite-unbuilt") && e.getMessage().contains("modules/unbuilt");
            }

            assertTrue(threw, "expected IllegalStateException naming ignite-unbuilt when classesDir has only resources");
        }
        finally {
            deleteTree(root);
        }
    }

    /** BuiltTree.where(AnnotatedElement) and deprecationWhere(AnnotatedElement) keep working for reflective collectors. */
    private static void reflectiveWhereStillWorksForReflectiveCollectors() throws Exception {
        Path root = Files.createTempDirectory("describe-reflect-test-");

        try {
            writePoms(root, List.of("ignite-core"), Map.of("ignite-core", "modules/core"));

            Path clsDir = root.resolve("modules/core/target/classes");
            Path src = writeFile(root.resolve("modules/core/src/main/java"), "org/apache/ignite/api/Props.java",
                "package org.apache.ignite.api;\n" +
                "public class Props {\n" +
                "    @Deprecated\n" +
                "    public static final String KEY = \"k\";\n" +
                "}\n");

            compile(List.of(src), clsDir);

            try (
                BuiltTree tree = new BuiltTree(root);
                URLClassLoader loader = new URLClassLoader(new URL[] {clsDir.toUri().toURL()})
            ) {
                Class<?> cls = Class.forName("org.apache.ignite.api.Props", false, loader);
                Field key = cls.getDeclaredField("KEY");

                assertEquals("modules/core/src/main/java/org/apache/ignite/api/Props.java:4", tree.where(key));
                assertEquals("modules/core/src/main/java/org/apache/ignite/api/Props.java:3", tree.deprecationWhere(key));
            }
        }
        finally {
            deleteTree(root);
        }
    }

    /** SystemProperties marks @IgniteExperimental properties experimental while keeping normal properties non-experimental. */
    private static void systemPropertiesPropagateExperimentalFlagAlongsideNormalProperties(Path describeDir) throws Exception {
        Path root = Files.createTempDirectory("describe-sysprops-test-");

        try {
            writePoms(root, List.of("ignite-core"), Map.of("ignite-core", "modules/core"));

            Path srcDir = root.resolve("modules/core/src/main/java");
            Path clsDir = root.resolve("modules/core/target/classes");
            List<Path> files = List.of(
                writeFile(srcDir, "org/apache/ignite/lang/IgniteExperimental.java", EXPERIMENTAL_SRC),
                writeFile(srcDir, "org/apache/ignite/IgniteCheckedException.java",
                    "package org.apache.ignite;\npublic class IgniteCheckedException extends Exception {}\n"),
                writeFile(srcDir, "org/apache/ignite/SystemProperty.java",
                    "package org.apache.ignite;\n" +
                    "import java.lang.annotation.*;\n" +
                    "@Retention(RetentionPolicy.RUNTIME)\n" +
                    "@Target(ElementType.FIELD)\n" +
                    "public @interface SystemProperty {\n" +
                    "    String value();\n" +
                    "    Class<?> type() default Boolean.class;\n" +
                    "    String defaults() default \"\";\n" +
                    "}\n"),
                writeFile(srcDir, "org/apache/ignite/internal/util/typedef/internal/U.java",
                    "package org.apache.ignite.internal.util.typedef.internal;\n" +
                    "import org.apache.ignite.IgniteCheckedException;\n" +
                    "public class U {\n" +
                    "    public static String staticField(Class<?> cls, String name) throws IgniteCheckedException {\n" +
                    "        try { return (String)cls.getField(name).get(null); }\n" +
                    "        catch (ReflectiveOperationException e) { throw new IgniteCheckedException(); }\n" +
                    "    }\n" +
                    "}\n"),
                writeFile(srcDir, "org/apache/ignite/IgniteCommonsSystemProperties.java",
                    "package org.apache.ignite;\n" +
                    "import org.apache.ignite.lang.IgniteExperimental;\n" +
                    "public class IgniteCommonsSystemProperties {\n" +
                    "    @IgniteExperimental\n" +
                    "    @SystemProperty(value = \"dc\", type = String.class)\n" +
                    "    public static final String IGNITE_DATA_CENTER_ID = \"IGNITE_DATA_CENTER_ID\";\n" +
                    "    @Deprecated(forRemoval = true)\n" +
                    "    @SystemProperty(value = \"old\", type = String.class)\n" +
                    "    public static final String IGNITE_OLD_PROP = \"IGNITE_OLD_PROP\";\n" +
                    "    @SystemProperty(value = \"quiet\", type = Boolean.class, defaults = \"true\")\n" +
                    "    public static final String IGNITE_QUIET = \"IGNITE_QUIET\";\n" +
                    "}\n"),
                writeFile(srcDir, "org/apache/ignite/startup/cmdline/CommandLineStartup.java",
                    "package org.apache.ignite.startup.cmdline;\n" +
                    "import java.util.List;\n" +
                    "import org.apache.ignite.IgniteCommonsSystemProperties;\n" +
                    "public class CommandLineStartup {\n" +
                    "    static final List<Class<?>> PROPS_CLS = List.of(IgniteCommonsSystemProperties.class);\n" +
                    "}\n"),
                describeDir.resolve("src/collectors/SystemProperties.java")
            );

            compile(files, clsDir);

            Declarations decls = new Declarations();

            try (
                BuiltTree tree = new BuiltTree(root);
                URLClassLoader loader = new URLClassLoader(new URL[] {clsDir.toUri().toURL()}, DescribeTest.class.getClassLoader())
            ) {
                Collector sysProps = (Collector)Class.forName("collectors.SystemProperties", true, loader)
                    .getDeclaredConstructor().newInstance();

                sysProps.describe(tree, decls);
            }

            Map<String, Row> rows = parseRows(decls);

            Row dc = rows.get("system property IGNITE_DATA_CENTER_ID");
            assertEquals("String, experimental", dc.value);
            assertEquals("experimental", dc.flags);
            assertEquals("modules/core/src/main/java/org/apache/ignite/IgniteCommonsSystemProperties.java:6", dc.location);

            Row old = rows.get("system property IGNITE_OLD_PROP");
            assertEquals("String, deprecated for removal", old.value);
            assertEquals("deprecated", old.flags);
            assertEquals("modules/core/src/main/java/org/apache/ignite/IgniteCommonsSystemProperties.java:9", old.location);
            assertEquals("modules/core/src/main/java/org/apache/ignite/IgniteCommonsSystemProperties.java:7", old.deprecation);

            Row quiet = rows.get("system property IGNITE_QUIET");
            assertEquals("Boolean, default true", quiet.value);
            assertEquals("", quiet.flags);
        }
        finally {
            deleteTree(root);
        }
    }

    /** Parsed row of {@link Declarations} output. */
    private record Row(String area, String key, String value, String flags, String location, String deprecation) {}

    /** Builds a temporary single-module tree, runs {@link JavaApi}, and parses the resulting rows by key. */
    private static Map<String, Row> describeSingleModule(Map<String, String> sources) throws Exception {
        Path root = Files.createTempDirectory("describe-single-");

        try {
            writePoms(root, List.of("ignite-core"), Map.of("ignite-core", "modules/core"));

            Path srcDir = root.resolve("modules/core/src/main/java");
            List<Path> files = new ArrayList<>();

            if (!sources.containsKey("org/apache/ignite/lang/IgniteExperimental.java"))
                files.add(writeFile(srcDir, "org/apache/ignite/lang/IgniteExperimental.java", EXPERIMENTAL_SRC));

            for (Map.Entry<String, String> e : sources.entrySet())
                files.add(writeFile(srcDir, e.getKey(), e.getValue()));

            compile(files, root.resolve("modules/core/target/classes"));

            return runJavaApi(root);
        }
        finally {
            deleteTree(root);
        }
    }

    /** Runs {@link JavaApi} on {@code root} and parses its TSV lines by declaration key. */
    private static Map<String, Row> runJavaApi(Path root) throws Exception {
        Declarations decls = new Declarations();

        try (BuiltTree tree = new BuiltTree(root)) {
            new JavaApi().describe(tree, decls);
        }

        return parseRows(decls);
    }

    /** Parses {@link Declarations} TSV lines by declaration key. */
    private static Map<String, Row> parseRows(Declarations decls) {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        decls.print(new PrintStream(buf, true, StandardCharsets.UTF_8));

        Map<String, Row> rows = new LinkedHashMap<>();

        for (String line : buf.toString(StandardCharsets.UTF_8).split("\n")) {
            if (line.isEmpty())
                continue;

            String[] cols = line.split("\t", -1);
            rows.put(cols[1], new Row(cols[0], cols[1], cols[2], cols[3], cols[4], cols[5]));
        }

        return rows;
    }

    /** Writes minimal reactor root, parent, BOM and module POM files under {@code root}. */
    private static void writePoms(Path root, List<String> bomArtifacts, Map<String, String> modulePaths) throws IOException {
        StringBuilder modulesXml = new StringBuilder("  <modules>\n    <module>parent</module>\n    <module>modules/bom</module>\n");

        for (String path : modulePaths.values())
            modulesXml.append("    <module>").append(path).append("</module>\n");

        modulesXml.append("  </modules>\n");

        writeFile(root, "pom.xml",
            "<project>\n" +
            "  <parent><groupId>org.apache.ignite</groupId><artifactId>ignite-parent</artifactId>" +
            "<relativePath>parent/pom.xml</relativePath></parent>\n" +
            "  <artifactId>apache-ignite</artifactId>\n" +
            "  <packaging>pom</packaging>\n" +
            modulesXml +
            "  <build><plugins><plugin>\n" +
            "    <artifactId>maven-javadoc-plugin</artifactId>\n" +
            "    <configuration><excludePackageNames>org.apache.ignite.internal:org.apache.ignite.internal.*</excludePackageNames>" +
            "</configuration>\n" +
            "  </plugin></plugins></build>\n" +
            "</project>\n");

        writeFile(root, "parent/pom.xml",
            "<project>\n" +
            "  <groupId>org.apache.ignite</groupId>\n" +
            "  <artifactId>ignite-parent</artifactId>\n" +
            "  <packaging>pom</packaging>\n" +
            "  <properties><maven.flatten.file.name>pom-installed.xml</maven.flatten.file.name></properties>\n" +
            "  <build><plugins><plugin>\n" +
            "    <artifactId>flatten-maven-plugin</artifactId>\n" +
            "    <configuration><flattenedPomFilename>${maven.flatten.file.name}</flattenedPomFilename></configuration>\n" +
            "  </plugin></plugins></build>\n" +
            "</project>\n");

        StringBuilder deps = new StringBuilder("<dependencyManagement><dependencies>\n");

        for (String art : bomArtifacts)
            deps.append("<dependency><groupId>org.apache.ignite</groupId><artifactId>").append(art).append("</artifactId></dependency>\n");

        deps.append("</dependencies></dependencyManagement>\n");

        writeFile(root, "modules/bom/pom.xml",
            "<project>\n" +
            "  <parent><groupId>org.apache.ignite</groupId><artifactId>ignite-parent</artifactId>" +
            "<relativePath>../../parent/pom.xml</relativePath></parent>\n" +
            "  <artifactId>ignite-bom</artifactId>\n" +
            "  <packaging>pom</packaging>\n" +
            deps +
            "</project>\n");
        writeFile(root, "modules/bom/pom-installed.xml", "<project>\n" + deps + "</project>\n");

        for (Map.Entry<String, String> e : modulePaths.entrySet()) {
            writeFile(root, e.getValue() + "/pom.xml",
                "<project><groupId>org.apache.ignite</groupId><artifactId>" + e.getKey() + "</artifactId></project>\n");
        }
    }

    /** Writes {@code content} to {@code base/rel}. */
    private static Path writeFile(Path base, String rel, String content) throws IOException {
        Path p = base.resolve(rel.replace('/', File.separatorChar));

        Files.createDirectories(p.getParent());
        Files.writeString(p, content);

        return p;
    }

    /** Compiles {@code files} into {@code outDir} with the current test JVM class path. */
    private static void compile(List<Path> files, Path outDir) throws IOException {
        Files.createDirectories(outDir);

        String cp = System.getProperty("java.class.path", "");

        try (StandardJavaFileManager fm = JAVAC.getStandardFileManager(null, null, StandardCharsets.UTF_8)) {
            Boolean ok = JAVAC.getTask(
                null, fm, null, List.of("-proc:none", "-cp", cp, "-d", outDir.toString()),
                null, fm.getJavaFileObjectsFromPaths(files)
            ).call();

            if (!Boolean.TRUE.equals(ok))
                throw new IllegalStateException("Compilation failed for " + files);
        }
    }

    /** Deletes {@code dir} recursively. */
    private static void deleteTree(Path dir) throws IOException {
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : (Iterable<Path>)walk.sorted(Comparator.reverseOrder())::iterator)
                Files.deleteIfExists(p);
        }
    }

    /** Asserts equality. */
    private static void assertEquals(Object expected, Object actual) {
        if (!expected.equals(actual))
            throw new AssertionError("Expected <" + expected + "> but got <" + actual + ">");
    }

    /** Asserts condition. */
    private static void assertTrue(boolean cond, String msg) {
        if (!cond)
            throw new AssertionError(msg);
    }
}
