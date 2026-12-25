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

package org.apache.ignite.internal.codegen;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.processing.Processor;
import javax.tools.JavaFileObject;
import com.google.testing.compile.Compilation;
import com.google.testing.compile.Compiler;
import com.google.testing.compile.JavaFileObjects;
import org.apache.ignite.cache.QueryIndex;
import org.apache.ignite.cache.QueryIndexType;
import org.apache.ignite.internal.MessageProcessor;
import org.apache.ignite.internal.Order;
import org.apache.ignite.internal.cache.query.QueryIndexMessage;
import org.apache.ignite.internal.processors.cache.GridCacheIdMessage;
import org.apache.ignite.internal.util.CommonUtils;
import org.apache.ignite.internal.util.IgniteUtils;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.lang.IgniteUuid;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.plugin.extensions.communication.mappers.DefaultEnumMapper;
import org.apache.ignite.transactions.TransactionIsolation;
import org.junit.Test;

import static com.google.testing.compile.CompilationSubject.assertThat;
import static javax.tools.StandardLocation.CLASS_OUTPUT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** */
public class MessageProcessorTest {
    /** Custom mapper error. */
    public static final String CUSTOM_MAPPER_ERROR = "Annotation @CustomMapper must only be used for enum fields or " +
        "enum collections and maps, including nested ones.";

    /** Directory of the representations in the class output. */
    private static final String WIRE_DIR = "META-INF/ignite-wire/";

    /** */
    @Test
    public void testMarshalledObjectsMessage() {
        Compilation compilation = compile("TestMarshalledObjectsMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(2, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshalledObjectsMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestMarshalledObjectsMessageSerializer.java"));

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshalledObjectsMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestMarshalledObjectsMessageMarshaller.java"));

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.TestMarshalledObjectsMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("TestMarshalledObjectsMessage.json"));
    }

    /** */
    @Test
    public void testProcessorGeneratesSerializer() {
        Compilation compilation = compile("TestMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(2, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestMessageSerializer.java"));

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestMessageMarshaller.java"));

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.TestMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("TestMessage.json"));
    }

    /** */
    @Test
    public void testRollingUpgradeAwareMessage() {
        Compilation compilation = compile("TestFeatureRegistry.java", "TestRollingUpgradeAwareMessage.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestRollingUpgradeAwareMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestRollingUpgradeAwareMessageSerializer.java"));

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.TestRollingUpgradeAwareMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("TestRollingUpgradeAwareMessage.json"));
    }

    /** */
    @Test
    public void testFeatureGatingFieldsOfDifferentMessagesAllowed() {
        Compilation compilation = compile(
            "TestFeatureRegistry.java",
            "TestRollingUpgradeAwareMessage.java",
            "TestSharedFeaturesMessage.java");

        assertThat(compilation).succeeded();
    }

    /** */
    @Test
    public void testUnknownFeatureConstantRejected() {
        Compilation compilation = compile("TestUnknownFeatureMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("Failed to resolve feature in the registry by its name [reg=");
        assertThat(compilation).hadErrorContaining(", feature=NO_SUCH_FEATURE]");
    }

    /** */
    @Test
    public void testImmutableSchemaMessageHasNoRawFields() {
        Compilation compilation = compile("TestImmutableSchemaMessage.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestImmutableSchemaMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestImmutableSchemaMessageSerializer.java"));
    }

    /** */
    @Test
    public void testIntroducedFieldOnImmutableSchemaRejected() {
        Compilation compilation = compile("TestFeatureRegistry.java", "TestImmutableSchemaIntroducedFieldMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("A message with an immutable schema must not have fields gated by features");
    }

    /** */
    @Test
    public void testDeprecatedFieldOnImmutableSchemaSubclassRejected() {
        Compilation compilation = compile("TestImmutableSchemaMessage.java", "TestImmutableSchemaDeprecatedFieldMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("A message with an immutable schema must not have fields gated by features");
    }

    /** */
    @Test
    public void testGatedFieldsOfDifferentRegistriesRejected() {
        Compilation compilation = compile(
            "TestFeatureRegistry.java",
            "TestSecondFeatureRegistry.java",
            "TestMixedRegistryBaseMessage.java",
            "TestMixedRegistryMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("must resolve to the same feature registry");
    }

    /** */
    @Test
    public void testFeatureIntroducingTwoFieldsRejected() {
        Compilation compilation = compile("TestFeatureRegistry.java", "TestTwoIntroducedFieldsMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("A feature can gate only one field of a message class hierarchy [cls=");
        assertThat(compilation).hadErrorContaining(", feature=FIRST_FEATURE, field=otherNewFld, otherField=newFld]");
    }

    /** */
    @Test
    public void testFeatureDeprecatingTwoFieldsRejected() {
        Compilation compilation = compile(
            "TestFeatureRegistry.java",
            "TestTwoDeprecatedFieldsBaseMessage.java",
            "TestTwoDeprecatedFieldsMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("A feature can gate only one field of a message class hierarchy [cls=");
        assertThat(compilation).hadErrorContaining(", feature=SECOND_FEATURE, field=otherOldFld, otherField=oldFld]");
    }

    /** */
    @Test
    public void testFeatureDeprecatingAndIntroducingFieldsRejected() {
        Compilation compilation = compile("TestFeatureRegistry.java", "TestIntroducedAndDeprecatedFieldsMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("A feature can gate only one field of a message class hierarchy [cls=");
        assertThat(compilation).hadErrorContaining(", feature=FIRST_FEATURE, field=newFld, otherField=oldFld]");
    }

    /** */
    @Test
    public void testIntroducedAndDeprecatedFieldRejected() {
        Compilation compilation = compile("TestFeatureRegistry.java", "TestIntroducedAndDeprecatedFieldMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining(
            "A field must not be introduced and deprecated at once, deprecate it after the feature that introduced it is retired [cls=");
        assertThat(compilation).hadErrorContaining(", field=fld, introducedBy=FIRST_FEATURE, deprecatedBy=SECOND_FEATURE]");
    }

    /** */
    @Test
    public void testGatedFieldInitialValueAssertedOnCreate() {
        Compilation compilation = compile("TestFeatureRegistry.java", "TestGatedFieldInitializerMessage.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestGatedFieldInitializerMessageSerializer")
            .contentsAsUtf8String()
            .contains("assert msg.oldCnt == 0 : \"A field gated by a feature must have no initial value [field=oldCnt]\";");

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestGatedFieldInitializerMessageSerializer")
            .contentsAsUtf8String()
            .doesNotContain("msg.plain == 0");
    }

    /** */
    @Test
    public void testFeatureConstantOfWrongTypeRejected() {
        Compilation compilation = compile("TestInvalidFeatureRegistry.java", "TestInvalidFeatureMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("must be of type IgniteFeature [reg=");
    }

    /** */
    @Test
    public void testCollectionsMessage() {
        Compilation compilation = compile("TestCollectionsMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(2, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestCollectionsMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestCollectionsMessageSerializer.java"));

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestCollectionsMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestCollectionsMessageMarshaller.java"));
    }

    /** */
    @Test
    public void testEnumSetMessage() {
        Compilation compilation = compile("TestEnumSetMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(1, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestEnumSetMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestEnumSetMessageSerializer.java"));

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.TestEnumSetMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("TestEnumSetMessage.json"));

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "enums/org.apache.ignite.transactions.TransactionIsolation.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("TransactionIsolation.json"));
    }

    /** */
    @Test
    public void testEnumSetOfTypeVariableFailed() {
        Compilation compilation = compile("WrongEnumSetMessage.java");

        assertThat(compilation).failed();

        assertThat(compilation).hadErrorContaining(
            "Unexpected Enum Set element type [itemType=E, colType=java.util.EnumSet<E>");
    }

    /** */
    @Test
    public void testMapMessage() {
        Compilation compilation = compile("TestMapMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(2, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMapMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestMapMessageSerializer.java"));

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMapMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestMapMessageMarshaller.java"));
    }

    /** */
    @Test
    public void testIncorrectEmptyMessage() {
        Compilation compilation = compile("IncorrectEmptyMessage.java");

        assertThat(compilation).succeeded();
        assertTrue(compilation.generatedSourceFiles().isEmpty());
    }

    /** */
    @Test
    public void testCorrectEmptyMessage() {
        Compilation compilation = compile("CorrectEmptyMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(1, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.CorrectEmptyMessageSerializer")
            .hasSourceEquivalentTo(javaFile("CorrectEmptyMessageSerializer.java"));

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.CorrectEmptyMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("CorrectEmptyMessage.json"));
    }

    /** */
    @Test
    public void testWrongClassUseOrder() {
        Compilation compilation = compile("WrongClassUseOrder.java");

        assertThat(compilation).failed();
    }

    /** */
    @Test
    public void testStaticFieldOrderFailed() {
        Compilation compilation = compile("StaticFieldOrder.java");

        assertThat(compilation).failed();
    }

    /** */
    @Test
    public void testWrongOrderEnumerationFailed() {
        Compilation compilation = compile("WrongOrderEnumeration.java");

        assertThat(compilation).failed();
    }

    /** */
    @Test
    public void testInheritedMessages() {
        Compilation compilation = compile("AbstractTestMessage.java", "ChildMessage.java");

        assertThat(compilation).succeeded();

        // No marshaller: the messages have nothing to marshal, so its generation is skipped.
        assertEquals(1, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.ChildMessageSerializer")
            .hasSourceEquivalentTo(javaFile("ChildMessageSerializer.java"));

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.ChildMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("ChildMessage.json"));

        assertTrue(compilation
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.AbstractMessage.json").isEmpty());
    }

    /** */
    @Test
    public void testMultipleMessages() {
        Compilation compilation = compile("TestMessage.java", "AbstractTestMessage.java", "ChildMessage.java");

        assertThat(compilation).succeeded();

        // No ChildMessageMarshaller: the message has nothing to marshal, so its generation is skipped.
        assertEquals(3, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.ChildMessageSerializer")
            .hasSourceEquivalentTo(javaFile("ChildMessageSerializer.java"));

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestMessageSerializer.java"));

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestMessageMarshaller.java"));
    }

    /** */
    @Test
    public void testMatrixMessageFailed() {
        Compilation compilation = compile("MatrixMessageMessage.java");

        assertThat(compilation).failed();
    }

    /** */
    @Test
    public void testPojoFieldFailed() {
        Compilation compilation = compile("PojoFieldMessage.java");

        assertThat(compilation).failed();
    }

    /** Tests {@link QueryIndexMessage} that copies {@link QueryIndex}. */
    @Test
    public void testQueryIndex() {
        Field[] fields0 = QueryIndex.class.getDeclaredFields();

        Map<String, Field> fields = CommonUtils.newHashMap(fields0.length);

        for (Field f : fields0) {
            if (!Modifier.isStatic(f.getModifiers()))
                fields.put(f.getName(), f);
        }

        assertEquals(4, fields.size());

        assertEquals(String.class, fields.get("name").getType());
        assertEquals(LinkedHashMap.class, fields.get("fields").getType());
        assertEquals(QueryIndexType.class, fields.get("type").getType());
        assertEquals(int.class, fields.get("inlineSize").getType());

        QueryIndex idx = new QueryIndex("fld0", QueryIndexType.GEOSPATIAL, false, "testIdx");

        QueryIndexMessage msg = new QueryIndexMessage(idx);

        QueryIndex idx1 = QueryIndexMessage.queryIndex(msg);

        assertEquals(idx, idx1);
    }

    /** */
    @Test
    public void testExceptionFailed() {
        Compilation compilation = compile("ExceptionMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("You should use ErrorMessage for serialization of throwables.");
    }

    /**
     * Positive test for default enum mapper for enum fields.
     */
    @Test
    public void testDefaultMapperEnumFields() {
        Compilation compilation = compile("DefaultMapperEnumFieldsMessage.java");

        assertThat(compilation).succeeded();

        // No marshaller: enum fields need no marshalling, so its generation is skipped.
        assertEquals(1, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.DefaultMapperEnumFieldsMessageSerializer")
            .hasSourceEquivalentTo(javaFile("DefaultMapperEnumFieldsMessageSerializer.java"));
    }

    /**
     * Negative test for CustomMapper annotation verifying an error is thrown by codegeneration tool if
     * the annotation is used with a field of a primitive type.
     */
    @Test
    public void testCustomMapperCannotBeUsedOnPrimitiveField() {
        Compilation compilation = compile("CustomEnumMapperOnPrimitiveFieldMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining(CUSTOM_MAPPER_ERROR);
    }

    /**
     * Negative test for CustomMapper annotation verifying an error is thrown by codegeneration tool if
     * the annotation is used with a field of an array type.
     */
    @Test
    public void testCustomMapperCannotBeUsedOnArrayField() {
        Compilation compilation = compile("CustomEnumMapperOnArrayFieldMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining(CUSTOM_MAPPER_ERROR);
    }

    /**
     * Negative test for CustomMapper annotation verifying an error is thrown by codegeneration tool if
     * the annotation is used with a collection, which does not store enums.
     */
    @Test
    public void testCustomMapperCannotBeUsedOnNonEnumCollection() {
        Compilation compilation = compile("CustomEnumMapperOnNonEnumCollectionMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining(CUSTOM_MAPPER_ERROR);
    }

    /**
     * Negative test for CustomMapper annotation verifying an error is thrown by codegeneration tool if
     * the annotation is used with a collection, which does not store enums.
     */
    @Test
    public void testCustomMapperCannotBeUsedOnNonEnumMap() {
        Compilation compilation = compile("CustomEnumMapperOnNonEnumMapMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining(CUSTOM_MAPPER_ERROR);
    }

    /**
     * Negative test for enum mapper verifying an error is thrown by codegeneration tool if
     * the annotation is used with a collection with nested enums of different type.
     */
    @Test
    public void testEnumMapperCannotBeTwoEnums() {
        Compilation compilation = compile("TwoDifferentEnumsInCollectionMessage.java");

        assertThat(compilation).failed();

        String oai = "org.apache.ignite.";

        assertThat(compilation).hadErrorContaining(String.format("Multiple enums of different types are not supported " +
            "for a single field [msgClsName=%s, field=%s, existingEnumType=%s, otherEnumType=%s]",
            oai + "internal.TwoDifferentEnumsInCollectionMessage", "col",
            oai + "transactions.TransactionIsolation",
            oai + "internal.processors.cache.GridCacheOperation"));
    }

    /**
     * Positive test for custom EnumMapper implementation for enum field: codegeneration tool
     * generates a serializer using provided EnumMapper implementation.
     * Generated serializer compiles successfully.
     */
    @Test
    public void testCustomMapperEnumFieldsMessage() {
        Compilation compilation = compile("CustomMapperEnumFieldsMessage.java", "TransactionIsolationEnumMapper.java");

        assertThat(compilation).succeeded();

        // No marshaller: enum fields need no marshalling, so its generation is skipped.
        assertEquals(1, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.CustomMapperEnumFieldsMessageSerializer")
            .hasSourceEquivalentTo(javaFile("CustomMapperEnumFieldsMessageSerializer.java"));

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.CustomMapperEnumFieldsMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("CustomMapperEnumFieldsMessage.json"));
    }

    /** */
    @Test
    public void testMarshallableMessage() {
        Compilation compilation = compile("TestMarshallableMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(2, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshallableMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestMarshallableMessageSerializer.java"));

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshallableMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestMarshallableMessageMarshaller.java"));
    }

    /**
     * Negative test for a coflict situation when two enum mappers are used for the same enum in different messages.
     */
    @Test
    public void testDifferentMappersForTheSameEnumAreProhibited() {
        Compilation compilation = compile("DefaultMapperEnumFieldsMessage.java",
            "CustomMapperEnumFieldsMessage.java",
            "TransactionIsolationEnumMapper.java");

        assertThat(compilation).failed();

        String errMsg = "Enum " + TransactionIsolation.class.getName() + " is declared with different mappers: " +
            DefaultEnumMapper.class.getName() + " in org.apache.ignite.internal.DefaultMapperEnumFieldsMessage" +
            " and org.apache.ignite.internal.TransactionIsolationEnumMapper in org.apache.ignite.internal.CustomMapperEnumFieldsMessage.";

        assertThat(compilation).hadErrorContaining(errMsg);
    }

    /**
     * Negative test for a conflict situation when two enum mappers are used for the same enum in different messages.
     * Tests conflict between ordinary enum field and collection of enums.
     */
    @Test
    public void testDifferentMappersForTheSameEnumAreProhibitedWithCollection() {
        Compilation compilation = compile("DefaultMapperEnumMapCollectionMessage.java",
            "CustomMapperEnumFieldsMessage.java",
            "TransactionIsolationEnumMapper.java");

        assertThat(compilation).failed();

        String errMsg = "Enum " + TransactionIsolation.class.getName() + " is declared with different mappers: " +
            DefaultEnumMapper.class.getName() + " in org.apache.ignite.internal.DefaultMapperEnumMapCollectionMessage" +
            " and org.apache.ignite.internal.TransactionIsolationEnumMapper in org.apache.ignite.internal.CustomMapperEnumFieldsMessage.";

        assertThat(compilation).hadErrorContaining(errMsg);
    }

    /**
     * Positive test verifies that codegeneration is successful when two messages use DefaultEnumMapper for the same enum type.
     */
    @Test
    public void testDefaultMapperForSameEnumTypeInDifferentMessagesIsAllowed() {
        Compilation compilation = compile("DefaultMapperEnumFieldsMessage.java",
            "DefaultMapperEnumFieldsSecondMessage.java");

        assertThat(compilation).succeeded();
    }

    /**
     * Positive test verifies that codegeneration is successful when two messages use
     * the same custom EnumMapper for the same enum type.
     */
    @Test
    public void testSameCustomMapperForSameEnumTypeInDifferentMessagesIsAllowed() {
        Compilation compilation = compile("CustomMapperEnumFieldsMessage.java",
            "CustomMapperEnumFieldsSecondMessage.java",
            "TransactionIsolationEnumMapper.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "enums/org.apache.ignite.transactions.TransactionIsolation.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("TransactionIsolation.json"));
    }

    /**
     * Negative test that verifies the compilation failed if the CompressedMessage type is used in Message.
     */
    @Test
    public void testCompressedMessageExplicitUsageFails() {
        String errMsg = "CompressedMessage should not be used explicitly. To compress the required field use the @Compress annotation.";

        Compilation compilation = compile("TestCompressedMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining(errMsg);

        compilation = compile("TestCollectionsCompressedMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining(errMsg);

        compilation = compile("TestMapCompressedMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining(errMsg);
    }

    /**
     * Negative test that verifies the compilation failed if the Compress annotation is used for unsupported types.
     */
    @Test
    public void testCompressAnnotationFailsForUnsupportedTypes() {
        Compilation compilation = compile("TestCompressUnsupportedTypeMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("Compress annotation is used for an unsupported type: java.util.List");
    }

    /** Verifies that {@code @NioField} on a non-{@link Message}-typed field is a compilation error. */
    @Test
    public void testNioFieldOnNonMessageTypeFails() {
        Compilation compilation = compile("NioFieldOnNonMessageMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("@NioField has no effect on non-Message field");
    }

    /** Verifies that {@code @NioField} on a message needing a cache object context is a compilation error. */
    @Test
    public void testNioFieldNeedingCacheContextFails() {
        Compilation compilation = compile("NioFieldNeedsCtxMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("needs a cache object context to unmarshal");
    }

    /** Verifies that {@code @Marshalled} generates {@code U.unmarshal} with a blank line before the null-out. */
    @Test
    public void testMarshalledMessage() {
        Compilation compilation = compile("TestMarshalledMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(2, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshalledMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestMarshalledMessageSerializer.java"));

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshalledMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestMarshalledMessageMarshaller.java"));
    }

    /** Verifies the companions generated for a {@code @Marshalled} field whose logical form is a Set. */
    @Test
    public void testMarshalledCollectionMessage() {
        Compilation compilation = compile("TestMarshalledCollectionMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(2, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshalledCollectionMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestMarshalledCollectionMessageSerializer.java"));

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshalledCollectionMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestMarshalledCollectionMessageMarshaller.java"));
    }

    /** Verifies the companions generated for a {@code @Marshalled} field whose logical form is a Map. */
    @Test
    public void testMarshalledMapMessage() {
        Compilation compilation = compile("TestMarshalledMapMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(2, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshalledMapMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestMarshalledMapMessageSerializer.java"));

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshalledMapMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestMarshalledMapMessageMarshaller.java"));

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.TestMarshalledMapMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("TestMarshalledMapMessage.json"));
    }

    /** Verifies array-backed Map reconstruction of {@code @Marshalled} fields, both rebuilt and final maps. */
    @Test
    public void testMarshalledArrayMapMessage() {
        Compilation compilation = compile("TestMarshalledArrayMapMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(2, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshalledArrayMapMessageSerializer")
            .hasSourceEquivalentTo(javaFile("TestMarshalledArrayMapMessageSerializer.java"));

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMarshalledArrayMapMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestMarshalledArrayMapMessageMarshaller.java"));
    }

    /** Verifies a deployable {@link GridCacheIdMessage} gets a generated deployer that bridges tx-entry fields. */
    @Test
    public void testDeployerGeneration() {
        Compilation compilation = compile("TestCacheIdMessage.java");

        assertThat(compilation).succeeded();

        assertEquals(3, compilation.generatedSourceFiles().size());

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestCacheIdMessageDeployer")
            .hasSourceEquivalentTo(javaFile("TestCacheIdMessageDeployer.java"));
    }

    /** Verifies {@code @Deployable} fields are deployed by the generated deployer while they are not marshalled. */
    @Test
    public void testDeployerHandlesDeployableFields() {
        Compilation compilation = compile("TestDeployableMessage.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestDeployableMessageDeployer")
            .hasSourceEquivalentTo(javaFile("TestDeployableMessageDeployer.java"));
    }

    /** Verifies a deployer of a subclass deploys its own {@code @Deployable} fields first, then the inherited ones. */
    @Test
    public void testDeployerHandlesInheritedDeployableFields() {
        Compilation compilation = compile("TestDeployableMessage.java", "TestDeployableChildMessage.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestDeployableChildMessageDeployer")
            .hasSourceEquivalentTo(javaFile("TestDeployableChildMessageDeployer.java"));
    }

    /** Verifies a {@code @Deployable} field that names no companion and is not {@code @Marshalled} is rejected. */
    @Test
    public void testDeployableFieldWithoutCompanionRejected() {
        Compilation compilation = compile("TestDeployableNoCompanionMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("@Deployable field 'obj' of ");
        assertThat(compilation).hadErrorContaining(" must name its companion wire field or be @Marshalled with a single companion");
    }

    /** Verifies a {@code @Deployable} field that names a companion the message does not have is rejected. */
    @Test
    public void testDeployableFieldWithUnknownCompanionRejected() {
        Compilation compilation = compile("TestDeployableUnknownCompanionMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("@Deployable companion field 'noSuchField' not found in ");
    }

    /** Verifies a {@code @Deployable} field of a message that is not a {@link GridCacheMessage} is rejected. */
    @Test
    public void testDeployableFieldOfNotCacheMessageRejected() {
        Compilation compilation = compile("TestDeployableNotCacheMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("@Deployable is supported only for GridCacheMessage subclasses: ");
    }

    /** Verifies a deployer with several deployable parts deploys every part and combines their results. */
    @Test
    public void testDeployerCombinesSeveralParts() {
        Compilation compilation = compile("TestMultiDeployMessage.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestMultiDeployMessageDeployer")
            .hasSourceEquivalentTo(javaFile("TestMultiDeployMessageDeployer.java"));
    }

    /** Verifies a nested {@link GridCacheMessage} field is deployed by delegating to the static facade entry point. */
    @Test
    public void testDeployerHandlesNestedMessage() {
        Compilation compilation = compile("TestNestedDeployMessage.java", "TestCacheIdMessage.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestNestedDeployMessageDeployer")
            .hasSourceEquivalentTo(javaFile("TestNestedDeployMessageDeployer.java"));
    }

    /** Verifies the processor rejects a {@code NonMarshallableMessage} with declared marshalling logic. */
    @Test
    public void testNonMarshallableWithMarshalledFieldFailed() {
        Compilation compilation = compile("WrongNonMarshallableMessage.java");

        assertThat(compilation).failed();

        assertThat(compilation).hadErrorContaining("NonMarshallableMessage must not implement MarshallableMessage, " +
            "nor declare @Marshalled fields");
    }

    /** Test that {@code @Marshalled} annotation on {@link Message} field will fail generation. */
    @Test
    public void testMarshalledOnMessageFieldFailGeneration() {
        List<String> cases = Arrays.asList(
            "IncorrectMarshalledOnMessage.java",
            "IncorrectMarshalledOnMessageCollection.java",
            "IncorrectMarshalledOnMessageCollection2.java",
            "IncorrectMarshalledOnMessageCollection3.java",
            "IncorrectMarshalledOnMessageCollection4.java",
            "IncorrectMarshalledOnMessageMap.java",
            "IncorrectMarshalledOnMessageMap2.java",
            "IncorrectMarshalledOnMessageMap3.java",
            "IncorrectMarshalledOnMessageMap4.java",
            "IncorrectMarshalledOnMessageArray.java",
            "IncorrectMarshalledOnMessageCollectionArray.java",
            "IncorrectMarshalledOnMessageSet.java",
            "IncorrectMarshalledOnMessageList.java",
            "IncorrectMarshalledOnMessageList2.java"
        );

        for (String file : cases) {
            Compilation compilation = compile("TestMessage.java", file);

            assertThat(compilation).failed();
            assertThat(compilation).hadErrorContaining("Message must be written by dedicated message serializers");
        }
    }

    /** Test that {@code @Marshalled} annotation on raw {@link Collection} or {@link Map} fail generation. */
    @Test
    public void testRawClassesFailGeneration() {
        List<String> cases = Arrays.asList("IncorrectRawListMessage.java", "IncorrectRawCollectionMessage.java");

        for (String file : cases) {
            Compilation compilation = compile("TestMessage.java", file);

            assertThat(compilation).failed();
            assertThat(compilation).hadErrorContaining("Raw collection not supported");
        }

        cases = Arrays.asList("IncorrectRawListMessage2.java", "IncorrectRawCollectionMessage2.java", "IncorrectRawMapMessage2.java");

        for (String file : cases) {
            Compilation compilation = compile("TestMessage.java", file);

            assertThat(compilation).failed();
            assertThat(compilation).hadErrorContaining("Raw types not supported");
        }

        Compilation compilation = compile("TestMessage.java", "IncorrectRawMapMessage.java");

        assertThat(compilation).failed();
        assertThat(compilation).hadErrorContaining("Raw Map not supported");
    }

    /** */
    @Test
    public void testCompressFieldsMessage() {
        Compilation compilation = compile("TestCompressFieldsMessage.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.TestCompressFieldsMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("TestCompressFieldsMessage.json"));
    }

    /** */
    @Test
    public void testWildcardFieldsMessage() {
        Compilation compilation = compile("TestWildcardFieldsMessage.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.TestWildcardFieldsMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("TestWildcardFieldsMessage.json"));
    }

    /** */
    @Test
    public void testTypeVariableMessage() {
        Compilation compilation = compile("TestTypeVariableMessage.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.TestTypeVariableMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("TestTypeVariableMessage.json"));
    }

    /** */
    static String jsonFile(String name) {
        return content(javaFile(name));
    }

    /** */
    private static String content(JavaFileObject file) {
        try {
            return file.getCharContent(false).toString();
        }
        catch (IOException e) {
            throw new RuntimeException("Unable to read: " + file.getName(), e);
        }
    }

    /** */
    private Compilation compile(String... srcFiles) {
        return compile(new MessageProcessor(), srcFiles);
    }

    /** */
    static Compilation compile(Processor proc, String... srcFiles) {
        return compile(F.asList(proc), srcFiles);
    }

    /** */
    static Compilation compile(Iterable<? extends Processor> procs, String... srcFiles) {
        List<JavaFileObject> input = new ArrayList<>();

        for (String srcFile: srcFiles)
            input.add(javaFile(srcFile));

        File igniteCoreJar = jarForClass(IgniteUtils.class);
        File igniteCodegenJar = jarForClass(Order.class);
        File igniteBinaryApiJar = jarForClass(IgniteUuid.class);
        File igniteCommonsJar = jarForClass(CommonUtils.class);
        File igniteNioJar = jarForClass(Message.class);

        return Compiler.javac()
            .withClasspath(F.asList(igniteCoreJar, igniteCodegenJar, igniteBinaryApiJar, igniteCommonsJar, igniteNioJar))
            .withProcessors(procs)
            .compile(input);
    }

    /** */
    static JavaFileObject javaFile(String srcName) {
        return JavaFileObjects.forResource("codegen/" + srcName);
    }

    /** */
    private static File jarForClass(Class<?> clazz) {
        try {
            URI jar = clazz
                .getProtectionDomain()
                .getCodeSource()
                .getLocation()
                .toURI();

            return new File(jar);
        }
        catch (Exception e) {
            throw new RuntimeException("Unable to locate JAR for: " + clazz.getName(), e);
        }
    }

    /** Verifies that {@code @JdkMarshalled} makes the generated companion take the JDK marshaller of the node. */
    @Test
    public void testJdkMarshalledMessage() {
        Compilation compilation = compile("TestJdkMarshalledMessage.java", "TestJdkMarshalledChildMessage.java");

        assertThat(compilation).succeeded();

        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestJdkMarshalledMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestJdkMarshalledMessageMarshaller.java"));

        // The pin belongs to the message, so a subclass marshals the inherited fields the same way.
        assertThat(compilation)
            .generatedSourceFile("org.apache.ignite.internal.TestJdkMarshalledChildMessageMarshaller")
            .hasSourceEquivalentTo(javaFile("TestJdkMarshalledChildMessageMarshaller.java"));

        assertThat(compilation)
            .generatedFile(CLASS_OUTPUT, WIRE_DIR + "messages/org.apache.ignite.internal.TestJdkMarshalledChildMessage.json")
            .contentsAsUtf8String().isEqualTo(jsonFile("TestJdkMarshalledChildMessage.json"));
    }
}
