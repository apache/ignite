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

package collectors;

import java.io.IOException;
import java.lang.annotation.Inherited;
import java.lang.annotation.Retention;
import java.lang.annotation.Target;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.lang.model.element.AnnotationMirror;
import javax.lang.model.element.AnnotationValue;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.NestingKind;
import javax.lang.model.element.RecordComponentElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.TypeParameterElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.ArrayType;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.ExecutableType;
import javax.lang.model.type.IntersectionType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.type.TypeVariable;
import javax.lang.model.type.WildcardType;
import javax.lang.model.util.Elements;
import javax.lang.model.util.Types;
import framework.BuiltTree;
import framework.Collector;
import framework.Declarations;

/**
 * Describes the public and protected declarations of the packages published in javadoc, in the modules of
 * {@code ignite-bom}, reading compiled class files through the javac model without loading or initializing classes in the
 * JVM. Types generated during the build have no source file in the source directory of their module and are skipped: they
 * serialize node-to-node messages, which are outside the public contract.
 */
public class JavaApi implements Collector {
    /** */
    private static final String AREA = "Java API";

    /** */
    private static final String DEPRECATED_ANN = "java.lang.Deprecated";

    /** */
    private static final String EXPERIMENTAL_ANN = "org.apache.ignite.lang.IgniteExperimental";

    /** */
    private static final String REPEATABLE_ANN = "java.lang.annotation.Repeatable";

    /** Modifiers shown on classes and records. */
    private static final List<Modifier> CLASS_MODS = List.of(
        Modifier.PUBLIC, Modifier.PROTECTED, Modifier.ABSTRACT, Modifier.STATIC, Modifier.FINAL, Modifier.SEALED
    );

    /** Modifiers shown on interfaces and annotation types. */
    private static final List<Modifier> IFACE_MODS = List.of(
        Modifier.PUBLIC, Modifier.PROTECTED, Modifier.STATIC, Modifier.SEALED
    );

    /** Modifiers shown on enums (enums with constant bodies carry an implicit bytecode {@code sealed} flag that users cannot write). */
    private static final List<Modifier> ENUM_MODS = List.of(
        Modifier.PUBLIC, Modifier.PROTECTED, Modifier.STATIC
    );

    /** Modifiers shown on methods, constructors and fields. */
    private static final List<Modifier> MEMBER_MODS = List.of(
        Modifier.PUBLIC, Modifier.PROTECTED, Modifier.ABSTRACT, Modifier.STATIC, Modifier.FINAL, Modifier.DEFAULT
    );

    /**
     * Member of a public type.
     *
     * @param elem Field, enum constant, method or constructor.
     * @param text Contract description.
     */
    private record Member(Element elem, String text) {}

    /** Candidate method inherited by or declared on a public type. */
    private record MethodCandidate(ExecutableElement elem, ExecutableType viewed, int priority) {}

    /** {@inheritDoc} */
    @Override public void describe(BuiltTree tree, Declarations out) throws Exception {
        if (tree.elements().getTypeElement(EXPERIMENTAL_ANN) == null)
            throw new IllegalStateException("Annotation " + EXPERIMENTAL_ANN + " not found in the built tree");

        Set<TypeElement> apiTypes = new LinkedHashSet<>();

        for (TypeElement cls : tree.bomTypes()) {
            try {
                if (accessibleApiType(tree, cls))
                    apiTypes.add(cls);
            }
            catch (Exception e) {
                throw new IllegalStateException("Failed to inspect " + cls.getQualifiedName(), e);
            }
        }

        if (apiTypes.isEmpty())
            throw new IllegalStateException("No public types found in the modules of ignite-bom");

        for (TypeElement cls : apiTypes) {
            try {
                javaType(
                    tree, apiTypes, out, cls, (DeclaredType)cls.asType(), cls.getQualifiedName().toString(),
                    visibleEnclosingChain(cls), false, false, "", new LinkedHashSet<>()
                );
            }
            catch (Exception e) {
                throw new IllegalStateException("Failed to describe " + cls.getQualifiedName(), e);
            }
        }
    }

    /** @return Lexical enclosing type chain starting at {@code cls} for a direct {@code apiTypes} declaration. */
    private static List<TypeElement> visibleEnclosingChain(TypeElement cls) {
        List<TypeElement> chain = new ArrayList<>();

        for (Element e = cls; e instanceof TypeElement; e = e.getEnclosingElement()) {
            TypeElement te = (TypeElement)e;

            chain.add(te);

            if (te.getModifiers().contains(Modifier.STATIC))
                break;
        }

        return chain;
    }

    /** @return {@code True} if users can reference {@code cls} from a published package and it has a source file. */
    private static boolean accessibleApiType(BuiltTree tree, TypeElement cls) throws IOException {
        NestingKind nk = cls.getNestingKind();

        if (nk != NestingKind.TOP_LEVEL && nk != NestingKind.MEMBER)
            return false;

        String pkg = tree.elements().getPackageOf(cls).getQualifiedName().toString();

        if (!tree.publicPackage(pkg) || tree.where(cls).isEmpty())
            return false;

        Element owner = cls.getEnclosingElement();

        return !(owner instanceof TypeElement)
            ? cls.getModifiers().contains(Modifier.PUBLIC)
            : accessible(cls.getModifiers(), (TypeElement)owner) && accessibleApiType(tree, (TypeElement)owner);
    }

    /** @return {@code True} if users can reach a member with these modifiers on {@code owner}. */
    private static boolean accessible(Set<Modifier> mods, TypeElement owner) {
        return mods.contains(Modifier.PUBLIC)
            || mods.contains(Modifier.PROTECTED)
                && !owner.getModifiers().contains(Modifier.FINAL)
                && owner.getKind() != ElementKind.ENUM;
    }

    /** @return {@code True} if {@code cls} belongs to the Ignite build tree but is not part of the described public API. */
    private static boolean internalType(BuiltTree tree, Set<TypeElement> apiTypes, TypeElement cls) {
        return tree.treeType(cls) && !apiTypes.contains(cls);
    }

    /** Describes a public type (or an accessible member type inherited from an internal supertype) and its reachable members. */
    private static void javaType(
        BuiltTree tree,
        Set<TypeElement> apiTypes,
        Declarations out,
        TypeElement cls,
        DeclaredType apiType,
        String name,
        List<TypeElement> visibleChain,
        boolean outerDeprecated,
        boolean outerExperimental,
        String outerDeprecation,
        Set<TypeElement> activePath
    ) throws IOException {
        if (!activePath.add(cls))
            return;

        try {
            Elements elements = tree.elements();
            Types types = tree.types();
            boolean isDeprecated = outerDeprecated || marked(apiTypes, cls, DEPRECATED_ANN);
            boolean isExperimental = outerExperimental || marked(apiTypes, cls, EXPERIMENTAL_ANN);
            Map<Element, String> vars = classTypeVars(apiType, visibleChain, types);

            Set<String> supers = new TreeSet<>();

            collectSupertypes(tree, apiTypes, types, cls.getKind(), apiType, vars, supers);

            ElementKind ek = cls.getKind();
            String kind = ek == ElementKind.ANNOTATION_TYPE ? "@interface"
                : ek == ElementKind.INTERFACE ? "interface"
                : ek == ElementKind.ENUM ? "enum"
                : ek == ElementKind.RECORD ? "record" : "class";
            List<Modifier> allowedMods = ek == ElementKind.ENUM ? ENUM_MODS : ek.isInterface() ? IFACE_MODS : CLASS_MODS;
            List<TypeVariable> clsParams = cls.getTypeParameters().stream()
                .map(p -> (TypeVariable)p.asType())
                .collect(Collectors.toList());
            String ownTypeDep = typeDeprecation(tree, apiTypes, cls);
            String typeDeprecation = !ownTypeDep.isEmpty() ? ownTypeDep : outerDeprecation;

            out.add(
                AREA,
                name,
                markers(cls) + modifiers(cls.getModifiers(), allowedMods) + kind + ' ' + cls.getSimpleName()
                    + typeParams(clsParams, vars).stripTrailing()
                    + recordComponents(cls, types, vars)
                    + (supers.isEmpty() ? "" : " : " + String.join(", ", supers))
                    + permittedSubtypes(cls, vars)
                    + annotationUse(cls),
                Declarations.flags(isDeprecated, isExperimental),
                tree.where(cls),
                typeDeprecation
            );

            Set<TypeElement> internalSupers = new LinkedHashSet<>();
            List<? extends Element> allMembers = elements.getAllMembers(cls);
            Map<String, Member> members = new LinkedHashMap<>();

            collectInternalSupertypes(tree, apiTypes, types, cls, internalSupers);
            describeConstructors(cls, apiType, types, vars, members);
            describeMethods(cls, apiType, internalSupers, allMembers, elements, types, vars, members);
            describeFields(cls, apiType, internalSupers, allMembers, elements, types, vars, members);

            for (Map.Entry<String, Member> e : members.entrySet()) {
                Member m = e.getValue();
                boolean ownDeprecated = hasAnnotation(m.elem, DEPRECATED_ANN);
                boolean exp = isExperimental || hasAnnotation(m.elem, EXPERIMENTAL_ANN);

                out.add(
                    AREA,
                    name + '#' + e.getKey(),
                    m.text,
                    Declarations.flags(isDeprecated || ownDeprecated, exp),
                    tree.where(m.elem),
                    ownDeprecated ? tree.deprecationWhere(m.elem) : typeDeprecation
                );
            }

            describeInheritedMemberTypes(
                tree, apiTypes, out, cls, apiType, name, visibleChain, internalSupers, allMembers, elements, types,
                isDeprecated, isExperimental, typeDeprecation, activePath
            );
        }
        finally {
            activePath.remove(cls);
        }
    }

    /** Collects public and external supertypes, looking through internal Ignite supertypes. */
    private static void collectSupertypes(
        BuiltTree tree,
        Set<TypeElement> apiTypes,
        Types types,
        ElementKind originKind,
        TypeMirror cur,
        Map<Element, String> vars,
        Set<String> res
    ) {
        for (TypeMirror sup : types.directSupertypes(cur)) {
            if (!(sup instanceof DeclaredType))
                continue;

            TypeElement supElem = (TypeElement)((DeclaredType)sup).asElement();

            if (implicitSupertype(originKind, supElem.getQualifiedName().toString()))
                continue;

            if (internalType(tree, apiTypes, supElem))
                collectSupertypes(tree, apiTypes, types, originKind, sup, vars, res);
            else
                res.add(typeText(sup, vars));
        }
    }

    /** @return {@code True} if {@code qualifiedName} is the implicit JLS base type of {@code kind}. */
    private static boolean implicitSupertype(ElementKind kind, String qualifiedName) {
        return "java.lang.Object".equals(qualifiedName)
            || kind == ElementKind.ENUM && "java.lang.Enum".equals(qualifiedName)
            || kind == ElementKind.ANNOTATION_TYPE && "java.lang.annotation.Annotation".equals(qualifiedName)
            || kind == ElementKind.RECORD && "java.lang.Record".equals(qualifiedName);
    }

    /** Collects internal Ignite supertypes reachable from {@code cur} without crossing a public API supertype. */
    private static void collectInternalSupertypes(
        BuiltTree tree,
        Set<TypeElement> apiTypes,
        Types types,
        TypeElement cur,
        Set<TypeElement> res
    ) {
        for (TypeMirror sup : types.directSupertypes(cur.asType())) {
            if (!(sup instanceof DeclaredType))
                continue;

            TypeElement supElem = (TypeElement)((DeclaredType)sup).asElement();

            if (internalType(tree, apiTypes, supElem) && res.add(supElem))
                collectInternalSupertypes(tree, apiTypes, types, supElem, res);
        }
    }

    /** Describes accessible constructors declared on {@code api}. */
    private static void describeConstructors(
        TypeElement api,
        DeclaredType apiType,
        Types types,
        Map<Element, String> classVars,
        Map<String, Member> out
    ) {
        for (Element enc : api.getEnclosedElements()) {
            if (enc.getKind() != ElementKind.CONSTRUCTOR || !accessible(enc.getModifiers(), api))
                continue;

            ExecutableElement c = (ExecutableElement)enc;
            ExecutableType viewed = (ExecutableType)types.asMemberOf(apiType, c);
            Map<Element, String> v = methodTypeVars(viewed.getTypeVariables(), classVars);
            List<String> thrown = viewed.getThrownTypes().stream()
                .map(t -> typeText(t, v)).distinct().sorted().collect(Collectors.toList());

            out.put("<init>" + erasedParams(viewed, types), new Member(
                c,
                markers(c) + modifiers(c.getModifiers(), MEMBER_MODS)
                    + typeParams(viewed.getTypeVariables(), v) + api.getSimpleName() + signature(c, viewed, thrown, v)
            ));
        }
    }

    /** Describes accessible non-overridden methods declared on {@code api} or inherited from {@code internalSupers}. */
    private static void describeMethods(
        TypeElement api,
        DeclaredType apiType,
        Set<TypeElement> internalSupers,
        List<? extends Element> allMembers,
        Elements elements,
        Types types,
        Map<Element, String> classVars,
        Map<String, Member> out
    ) {
        List<ExecutableElement> allMethods = new ArrayList<>();

        for (Element m : allMembers) {
            if (m.getKind() != ElementKind.METHOD)
                continue;

            TypeElement owner = (TypeElement)m.getEnclosingElement();

            if (!owner.equals(api) && owner.getKind().isInterface() && m.getModifiers().contains(Modifier.STATIC))
                continue;

            allMethods.add((ExecutableElement)m);
        }

        Map<String, List<MethodCandidate>> byKey = new LinkedHashMap<>();

        for (ExecutableElement m : allMethods) {
            TypeElement owner = (TypeElement)m.getEnclosingElement();

            if (!owner.equals(api) && !internalSupers.contains(owner))
                continue;

            if (!accessible(m.getModifiers(), api)
                || isOverridden(m, allMethods, api, elements)
                || isHidden(m, allMethods, elements))
                continue;

            ExecutableType viewed = (ExecutableType)types.asMemberOf(apiType, m);
            String key = m.getSimpleName() + erasedParams(viewed, types);

            byKey.computeIfAbsent(key, k -> new ArrayList<>())
                .add(new MethodCandidate(m, viewed, methodPriority(owner, api, m)));
        }

        for (Map.Entry<String, List<MethodCandidate>> entry : byKey.entrySet()) {
            List<MethodCandidate> candidates = entry.getValue();
            MethodCandidate win = pickMostSpecificMethod(candidates, types);
            ExecutableElement m = win.elem;
            ExecutableType viewed = win.viewed;
            Map<Element, String> v = methodTypeVars(viewed.getTypeVariables(), classVars);
            List<String> thrown = effectiveThrownTypes(win, candidates, api, elements, types, v);
            String dflt = m.getDefaultValue() == null ? "" : " default " + annotationValue(m.getDefaultValue());

            out.put(entry.getKey(), new Member(
                m,
                markers(m) + modifiers(m.getModifiers(), MEMBER_MODS)
                    + typeParams(viewed.getTypeVariables(), v)
                    + typeText(viewed.getReturnType(), v) + ' ' + m.getSimpleName() + signature(m, viewed, thrown, v) + dflt
            ));
        }
    }

    /**
     * Picks the winning declaration among override-equivalent candidates: highest owner priority first, then most specific
     * return type per JLS 8.4.8.4 / 9.4.1.3, and finally deterministic owner name order so parent listing order never matters.
     */
    private static MethodCandidate pickMostSpecificMethod(List<MethodCandidate> candidates, Types types) {
        int maxPrio = candidates.stream().mapToInt(MethodCandidate::priority).max().orElse(0);
        MethodCandidate best = null;

        for (MethodCandidate cand : candidates) {
            if (cand.priority != maxPrio)
                continue;

            if (best == null || isMoreSpecificMethod(cand, best, types))
                best = cand;
        }

        return best;
    }

    /** @return {@code True} if {@code a} has a strictly narrower return type than {@code b}, or ties with an earlier owner name. */
    private static boolean isMoreSpecificMethod(MethodCandidate a, MethodCandidate b, Types types) {
        TypeMirror ra = a.viewed.getReturnType();
        TypeMirror rb = alignTypeVars(b.viewed.getReturnType(), b.viewed.getTypeVariables(), a.viewed.getTypeVariables(), types);

        boolean aDirect = isReturnSubtype(ra, rb, types, false);
        boolean bDirect = isReturnSubtype(rb, ra, types, false);

        if (aDirect != bDirect)
            return aDirect;

        boolean aErased = isReturnSubtype(ra, rb, types, true);
        boolean bErased = isReturnSubtype(rb, ra, types, true);

        if (aErased != bErased)
            return aErased;

        String ownerA = ((TypeElement)a.elem.getEnclosingElement()).getQualifiedName().toString();
        String ownerB = ((TypeElement)b.elem.getEnclosingElement()).getQualifiedName().toString();

        return ownerA.compareTo(ownerB) < 0;
    }

    /** @return {@code True} if {@code sub} is assignable to {@code sup} (or to {@code erasure(sup)} when {@code allowErasure}). */
    private static boolean isReturnSubtype(TypeMirror sub, TypeMirror sup, Types types, boolean allowErasure) {
        if (sub.getKind() == TypeKind.VOID || sup.getKind() == TypeKind.VOID)
            return sub.getKind() == sup.getKind();

        return types.isSubtype(sub, sup) || (allowErasure && types.isSubtype(sub, types.erasure(sup)));
    }

    /** @return Effective {@code throws} types on {@code api}, intersecting checked exceptions across inherited declarations. */
    private static List<String> effectiveThrownTypes(
        MethodCandidate win,
        List<MethodCandidate> candidates,
        TypeElement api,
        Elements elements,
        Types types,
        Map<Element, String> vars
    ) {
        if (candidates.size() == 1 || win.elem.getEnclosingElement().equals(api)) {
            return win.viewed.getThrownTypes().stream()
                .map(t -> typeText(t, vars))
                .distinct()
                .sorted()
                .collect(Collectors.toList());
        }

        List<? extends TypeVariable> winVars = win.viewed.getTypeVariables();
        List<List<TypeMirror>> alignedThrown = candidates.stream()
            .map(c -> c.viewed.getThrownTypes().stream()
                .map(t -> alignTypeVars(t, c.viewed.getTypeVariables(), winVars, types))
                .collect(Collectors.toList()))
            .collect(Collectors.toList());
        TypeMirror runtimeEx = elements.getTypeElement("java.lang.RuntimeException").asType();
        TypeMirror error = elements.getTypeElement("java.lang.Error").asType();
        List<String> res = new ArrayList<>();

        for (List<TypeMirror> thrownList : alignedThrown) {
            for (TypeMirror t : thrownList) {
                boolean unchecked = types.isSubtype(t, runtimeEx) || types.isSubtype(t, error);
                boolean allowedByAll = unchecked || alignedThrown.stream().allMatch(
                    otherList -> otherList.stream().anyMatch(ct -> types.isSubtype(t, ct))
                );

                if (allowedByAll)
                    res.add(typeText(t, vars));
            }
        }

        return res.stream().distinct().sorted().collect(Collectors.toList());
    }

    /** Substitutes positional method type variables {@code fromVars} with {@code toVars} inside {@code t}. */
    private static TypeMirror alignTypeVars(
        TypeMirror t,
        List<? extends TypeVariable> fromVars,
        List<? extends TypeVariable> toVars,
        Types types
    ) {
        if (fromVars.isEmpty() || fromVars.size() != toVars.size())
            return t;

        if (t instanceof TypeVariable) {
            Element el = ((TypeVariable)t).asElement();

            for (int i = 0; i < fromVars.size(); i++) {
                if (fromVars.get(i).asElement().equals(el))
                    return toVars.get(i);
            }

            return t;
        }

        if (t instanceof ArrayType)
            return types.getArrayType(alignTypeVars(((ArrayType)t).getComponentType(), fromVars, toVars, types));

        if (t instanceof WildcardType) {
            WildcardType w = (WildcardType)t;
            TypeMirror ext = w.getExtendsBound() == null ? null : alignTypeVars(w.getExtendsBound(), fromVars, toVars, types);
            TypeMirror sup = w.getSuperBound() == null ? null : alignTypeVars(w.getSuperBound(), fromVars, toVars, types);

            return types.getWildcardType(ext, sup);
        }

        if (t instanceof DeclaredType && hasTypeArgs(t)) {
            DeclaredType dt = (DeclaredType)t;
            TypeElement te = (TypeElement)dt.asElement();
            TypeMirror[] args = dt.getTypeArguments().stream()
                .map(a -> alignTypeVars(a, fromVars, toVars, types))
                .toArray(TypeMirror[]::new);
            TypeMirror enc = dt.getEnclosingType();

            return enc instanceof DeclaredType
                ? types.getDeclaredType((DeclaredType)alignTypeVars(enc, fromVars, toVars, types), te, args)
                : types.getDeclaredType(te, args);
        }

        return t;
    }

    /** @return Precedence of {@code m} when multiple supertypes contribute the same erased signature on {@code api}. */
    private static int methodPriority(TypeElement owner, TypeElement api, ExecutableElement m) {
        if (owner.equals(api))
            return 3;

        if (!owner.getKind().isInterface())
            return 2;

        return m.getModifiers().contains(Modifier.DEFAULT) ? 1 : 0;
    }

    /** @return {@code True} if any method in {@code allMethods} overrides {@code target} on {@code api}. */
    private static boolean isOverridden(
        ExecutableElement target,
        List<ExecutableElement> allMethods,
        TypeElement api,
        Elements elements
    ) {
        for (ExecutableElement other : allMethods) {
            if (other != target && elements.overrides(other, target, api))
                return true;
        }

        return false;
    }

    /** Describes accessible, non-hidden, unambiguous fields and enum constants of {@code api} and {@code internalSupers}. */
    private static void describeFields(
        TypeElement api,
        DeclaredType apiType,
        Set<TypeElement> internalSupers,
        List<? extends Element> allMembers,
        Elements elements,
        Types types,
        Map<Element, String> classVars,
        Map<String, Member> out
    ) {
        Map<VariableElement, Integer> enumOrdinals = new HashMap<>();
        int ordinal = 0;

        for (Element enc : api.getEnclosedElements()) {
            if (enc.getKind() == ElementKind.ENUM_CONSTANT)
                enumOrdinals.put((VariableElement)enc, ordinal++);
        }

        Map<String, VariableElement> fields = visibleMembersByName(
            api, internalSupers, allMembers, elements, VariableElement.class,
            e -> e.getKind() == ElementKind.FIELD || e.getKind() == ElementKind.ENUM_CONSTANT
        );

        for (Map.Entry<String, VariableElement> entry : fields.entrySet()) {
            String key = entry.getKey();
            VariableElement f = entry.getValue();
            TypeMirror fieldType = types.asMemberOf(apiType, f);

            out.put(key, new Member(
                f,
                markers(f) + modifiers(f.getModifiers(), MEMBER_MODS)
                    + typeText(fieldType, classVars) + ' ' + key + constantOrOrdinal(f, enumOrdinals)
            ));
        }
    }

    /** Describes accessible, non-hidden, unambiguous member types inherited from {@code internalSupers}. */
    private static void describeInheritedMemberTypes(
        BuiltTree tree,
        Set<TypeElement> apiTypes,
        Declarations out,
        TypeElement api,
        DeclaredType apiType,
        String apiPublicName,
        List<TypeElement> visibleChain,
        Set<TypeElement> internalSupers,
        List<? extends Element> allMembers,
        Elements elements,
        Types types,
        boolean outerDeprecated,
        boolean outerExperimental,
        String outerDeprecation,
        Set<TypeElement> activePath
    ) throws IOException {
        Map<String, TypeElement> memberTypes = visibleMembersByName(
            api, internalSupers, allMembers, elements, TypeElement.class, e -> e instanceof TypeElement
        );

        for (Map.Entry<String, TypeElement> entry : memberTypes.entrySet()) {
            TypeElement mt = entry.getValue();

            if (apiTypes.contains(mt) || tree.where(mt).isEmpty())
                continue;

            DeclaredType viewedType = (DeclaredType)types.asMemberOf(apiType, mt);
            List<TypeElement> childChain = new ArrayList<>();

            childChain.add(mt);

            if (!mt.getModifiers().contains(Modifier.STATIC))
                childChain.addAll(visibleChain);

            javaType(
                tree, apiTypes, out, mt, viewedType, apiPublicName + '.' + entry.getKey(), childChain,
                outerDeprecated, outerExperimental, outerDeprecation, activePath
            );
        }
    }

    /**
     * Selects accessible, non-hidden, unambiguous members matching {@code kindFilter} declared on {@code api} or
     * {@code internalSupers}, applying JLS hiding and ambiguity rules across the full supertype hierarchy.
     */
    private static <E extends Element> Map<String, E> visibleMembersByName(
        TypeElement api,
        Set<TypeElement> internalSupers,
        List<? extends Element> allMembers,
        Elements elements,
        Class<E> type,
        Predicate<Element> kindFilter
    ) {
        Set<E> hierarchy = new LinkedHashSet<>();

        for (Element enc : api.getEnclosedElements()) {
            if (kindFilter.test(enc))
                hierarchy.add(type.cast(enc));
        }

        for (TypeElement sup : internalSupers) {
            for (Element enc : sup.getEnclosedElements()) {
                if (kindFilter.test(enc))
                    hierarchy.add(type.cast(enc));
            }
        }

        for (Element e : allMembers) {
            if (kindFilter.test(e))
                hierarchy.add(type.cast(e));
        }

        Map<String, Set<E>> byName = new LinkedHashMap<>();

        for (Element e : allMembers) {
            if (!kindFilter.test(e) || !(e.getEnclosingElement() instanceof TypeElement))
                continue;

            if (!accessible(e.getModifiers(), api) || isHidden(e, hierarchy, elements))
                continue;

            byName.computeIfAbsent(e.getSimpleName().toString(), k -> new LinkedHashSet<>()).add(type.cast(e));
        }

        Map<String, E> res = new LinkedHashMap<>();

        for (Map.Entry<String, Set<E>> entry : byName.entrySet()) {
            if (entry.getValue().size() != 1)
                continue;

            E single = entry.getValue().iterator().next();
            TypeElement owner = (TypeElement)single.getEnclosingElement();

            if (owner.equals(api) || internalSupers.contains(owner))
                res.put(entry.getKey(), single);
        }

        return res;
    }

    /** @return {@code True} if any member in {@code candidates} hides {@code target}. */
    private static boolean isHidden(Element target, Collection<? extends Element> candidates, Elements elements) {
        for (Element other : candidates) {
            if (other != target && elements.hides(other, target))
                return true;
        }

        return false;
    }

    /**
     * @return Positional names of the type parameters visible on {@code visibleChain} plus concrete or parameterized outer
     *      type arguments substituted along {@code apiType}: renaming a type parameter does not change what users can write.
     */
    private static Map<Element, String> classTypeVars(DeclaredType apiType, List<TypeElement> visibleChain, Types types) {
        Map<Element, String> res = new HashMap<>();

        for (int depth = 0; depth < visibleChain.size(); depth++) {
            List<? extends TypeParameterElement> params = visibleChain.get(depth).getTypeParameters();

            for (int i = 0; i < params.size(); i++)
                res.put(params.get(i), "#" + (depth == 0 ? "" : depth + ".") + (i + 1));
        }

        List<DeclaredType> encChain = new ArrayList<>();

        for (TypeMirror cur = apiType; cur instanceof DeclaredType; cur = ((DeclaredType)cur).getEnclosingType())
            encChain.add((DeclaredType)cur);

        for (int d = encChain.size() - 1; d >= 0; d--) {
            DeclaredType dt = encChain.get(d);
            List<? extends TypeParameterElement> params = ((TypeElement)dt.asElement()).getTypeParameters();
            List<? extends TypeMirror> args = dt.getTypeArguments();

            for (int i = 0; i < params.size(); i++) {
                TypeParameterElement p = params.get(i);

                if (!res.containsKey(p)) {
                    TypeMirror actual = i < args.size() ? args.get(i) : types.erasure(p.asType());

                    res.put(p, typeText(actual, res));
                }
            }
        }

        return res;
    }

    /** @return Positional names of a method or constructor's type parameters added to {@code classVars}. */
    private static Map<Element, String> methodTypeVars(List<? extends TypeVariable> params, Map<Element, String> classVars) {
        Map<Element, String> res = new HashMap<>(classVars);

        for (int i = 0; i < params.size(); i++)
            res.put(params.get(i).asElement(), "#m" + (i + 1));

        return res;
    }

    /** @return Type parameters formatted with their non-{@code Object} bounds. */
    private static String typeParams(List<? extends TypeVariable> params, Map<Element, String> vars) {
        if (params.isEmpty())
            return "";

        return params.stream().map(p -> {
            TypeMirror upper = p.getUpperBound();
            List<? extends TypeMirror> rawBounds = upper instanceof IntersectionType
                ? ((IntersectionType)upper).getBounds() : List.of(upper);
            List<String> bounds = rawBounds.stream()
                .filter(b -> !isJavaLangObject(b))
                .map(b -> typeText(b, vars))
                .collect(Collectors.toList());

            return vars.get(p.asElement()) + (bounds.isEmpty() ? "" : " extends " + String.join(" & ", bounds));
        }).collect(Collectors.joining(", ", "<", "> "));
    }

    /** @return Erased parameter types that identify an overload on the public type. */
    private static String erasedParams(ExecutableType viewed, Types types) {
        return viewed.getParameterTypes().stream()
            .map(p -> typeText(types.erasure(p), Map.of()))
            .collect(Collectors.joining(",", "(", ")"));
    }

    /** @return Generic parameter and sorted exception types. */
    private static String signature(ExecutableElement decl, ExecutableType viewed, List<String> thrown, Map<Element, String> vars) {
        List<? extends TypeMirror> params = viewed.getParameterTypes();
        List<String> names = new ArrayList<>();

        for (int i = 0; i < params.size(); i++) {
            String n = typeText(params.get(i), vars);

            names.add(decl.isVarArgs() && i == params.size() - 1 && n.endsWith("[]")
                ? n.substring(0, n.length() - 2) + "..." : n);
        }

        return '(' + String.join(", ", names) + ')' + (thrown.isEmpty() ? "" : " throws " + String.join(", ", thrown));
    }

    /** @return Type as users write it, with type parameters named by position. */
    private static String typeText(TypeMirror t, Map<Element, String> vars) {
        if (t.getKind() == TypeKind.ERROR)
            throw new IllegalStateException("Unresolved type: " + t);

        if (t instanceof ArrayType)
            return typeText(((ArrayType)t).getComponentType(), vars) + "[]";

        if (t instanceof TypeVariable) {
            Element el = ((TypeVariable)t).asElement();

            return vars.getOrDefault(el, el.getSimpleName().toString());
        }

        if (t instanceof WildcardType) {
            WildcardType w = (WildcardType)t;

            if (w.getSuperBound() != null)
                return "? super " + typeText(w.getSuperBound(), vars);

            TypeMirror ext = w.getExtendsBound();

            return ext == null || isJavaLangObject(ext) ? "?" : "? extends " + typeText(ext, vars);
        }

        if (t instanceof DeclaredType) {
            DeclaredType dt = (DeclaredType)t;
            TypeElement te = (TypeElement)dt.asElement();
            String args = dt.getTypeArguments().isEmpty() ? ""
                : dt.getTypeArguments().stream().map(a -> typeText(a, vars)).collect(Collectors.joining(", ", "<", ">"));
            String base = hasTypeArgs(dt.getEnclosingType())
                ? typeText(dt.getEnclosingType(), vars) + '.' + te.getSimpleName()
                : te.getQualifiedName().toString();

            return base + args;
        }

        if (t.getKind().isPrimitive() || t.getKind() == TypeKind.VOID)
            return t.getKind().name().toLowerCase(Locale.ROOT);

        return t.toString();
    }

    /** @return {@code True} if {@code t} or an enclosing {@link DeclaredType} carries generic type arguments. */
    private static boolean hasTypeArgs(TypeMirror t) {
        return t instanceof DeclaredType
            && (!((DeclaredType)t).getTypeArguments().isEmpty() || hasTypeArgs(((DeclaredType)t).getEnclosingType()));
    }

    /** @return {@code True} if {@code t} is {@code java.lang.Object}. */
    private static boolean isJavaLangObject(TypeMirror t) {
        return t instanceof DeclaredType
            && ((TypeElement)((DeclaredType)t).asElement()).getQualifiedName().contentEquals("java.lang.Object");
    }

    /** @return {@code True} if {@code elem} has the annotation {@code qualifiedName} directly on itself. */
    private static boolean hasAnnotation(Element elem, String qualifiedName) {
        for (AnnotationMirror am : elem.getAnnotationMirrors()) {
            if (((TypeElement)am.getAnnotationType().asElement()).getQualifiedName().contentEquals(qualifiedName))
                return true;
        }

        return false;
    }

    /**
     * @return {@code True} if {@code cls} or a public enclosing type in {@code apiTypes} has the annotation. Marks on
     *      packages or non-public enclosing types are not read, because users do not see them on the public type.
     */
    private static boolean marked(Set<TypeElement> apiTypes, TypeElement cls, String qualifiedName) {
        for (Element e = cls; e instanceof TypeElement && (e == cls || apiTypes.contains(e)); e = e.getEnclosingElement()) {
            if (hasAnnotation(e, qualifiedName))
                return true;
        }

        return false;
    }

    /**
     * @return Source location of the {@code @Deprecated} annotation that deprecates {@code cls}: its own, or that of a
     *      public enclosing type in {@code apiTypes}. Empty if {@code cls} is not deprecated there.
     */
    private static String typeDeprecation(BuiltTree tree, Set<TypeElement> apiTypes, TypeElement cls) throws IOException {
        for (Element e = cls; e instanceof TypeElement && (e == cls || apiTypes.contains(e)); e = e.getEnclosingElement()) {
            if (hasAnnotation(e, DEPRECATED_ANN))
                return tree.deprecationWhere(e);
        }

        return "";
    }

    /** @return Annotations directly on {@code elem} that change what users may rely on. */
    private static String markers(Element elem) {
        Deprecated dep = elem.getAnnotation(Deprecated.class);
        String depText = dep == null ? "" : dep.forRemoval() ? "@Deprecated(forRemoval = true) " : "@Deprecated ";

        return depText + (hasAnnotation(elem, EXPERIMENTAL_ANN) ? "@IgniteExperimental " : "");
    }

    /** @return Ordered record components {@code (Type name, ...)} of a {@code record}, or empty for other types. */
    private static String recordComponents(TypeElement cls, Types types, Map<Element, String> vars) {
        if (cls.getKind() != ElementKind.RECORD)
            return "";

        List<? extends RecordComponentElement> comps = cls.getRecordComponents();
        String compErased = comps.stream()
            .map(rc -> typeText(types.erasure(rc.asType()), Map.of()))
            .collect(Collectors.joining(",", "(", ")"));
        boolean varArgs = cls.getEnclosedElements().stream()
            .filter(e -> e.getKind() == ElementKind.CONSTRUCTOR)
            .map(e -> (ExecutableElement)e)
            .anyMatch(c -> c.isVarArgs() && erasedParams((ExecutableType)c.asType(), types).equals(compErased));
        List<String> parts = new ArrayList<>(comps.size());

        for (int i = 0; i < comps.size(); i++) {
            RecordComponentElement rc = comps.get(i);
            String t = typeText(rc.asType(), vars);

            if (varArgs && i == comps.size() - 1 && t.endsWith("[]"))
                t = t.substring(0, t.length() - 2) + "...";

            parts.add(t + ' ' + rc.getSimpleName());
        }

        return '(' + String.join(", ", parts) + ')';
    }

    /** @return Space-suffixed modifiers of {@code mods} present in {@code order}. */
    private static String modifiers(Set<Modifier> mods, List<Modifier> order) {
        StringBuilder res = new StringBuilder();

        for (Modifier m : order) {
            if (mods.contains(m))
                res.append(m.toString()).append(' ');
        }

        return res.toString();
    }

    /** @return Sorted permitted subtypes of a {@code sealed} class or interface, or empty if not sealed or an enum. */
    private static String permittedSubtypes(TypeElement cls, Map<Element, String> vars) {
        if (cls.getKind() == ElementKind.ENUM)
            return "";

        List<? extends TypeMirror> permitted = cls.getPermittedSubclasses();

        return permitted.isEmpty() ? ""
            : permitted.stream().map(p -> typeText(p, vars)).sorted().collect(Collectors.joining(", ", " permits ", ""));
    }

    /** @return Where an annotation type may be used and how long it is kept, or empty for other types. */
    private static String annotationUse(TypeElement cls) {
        if (cls.getKind() != ElementKind.ANNOTATION_TYPE)
            return "";

        Target target = cls.getAnnotation(Target.class);
        Retention retention = cls.getAnnotation(Retention.class);
        String repeatable = "";

        for (AnnotationMirror am : cls.getAnnotationMirrors()) {
            if (((TypeElement)am.getAnnotationType().asElement()).getQualifiedName().contentEquals(REPEATABLE_ANN)) {
                String container = am.getElementValues().values().stream()
                    .findFirst()
                    .map(JavaApi::annotationValue)
                    .orElse("");

                repeatable = container.isEmpty() ? " @Repeatable" : " @Repeatable(" + container + ')';
            }
        }

        return " @Target" + (target == null ? "(default)"
            : Arrays.stream(target.value()).map(Enum::name).sorted().collect(Collectors.joining(", ", "{", "}")))
            + " @Retention(" + (retention == null ? "CLASS" : retention.value()) + ')'
            + (cls.getAnnotation(Inherited.class) != null ? " @Inherited" : "")
            + repeatable;
    }

    /** @return Enum ordinal or compile-time {@code ConstantValue} that compilers inline into user code. */
    private static String constantOrOrdinal(VariableElement f, Map<VariableElement, Integer> enumOrdinals) {
        if (f.getKind() == ElementKind.ENUM_CONSTANT)
            return " #" + enumOrdinals.get(f);

        Object val = f.getConstantValue();

        return val == null ? "" : " = " + literalValue(val);
    }

    /** @return Compile-time constant value formatted as Java source. */
    private static String literalValue(Object val) {
        if (val instanceof String)
            return '"' + escapeJavaText((String)val, '"') + '"';

        if (val instanceof Character)
            return "'" + escapeJavaText(val.toString(), '\'') + "'";

        return String.valueOf(val);
    }

    /** Escapes backslashes, {@code quote} and common control characters inside a Java literal. */
    private static String escapeJavaText(String s, char quote) {
        String escaped = s.replace("\\", "\\\\")
            .replace("\n", "\\n")
            .replace("\r", "\\r")
            .replace("\t", "\\t");

        return escaped.replace(String.valueOf(quote), "\\" + quote);
    }

    /** @return Annotation element value formatted deterministically as Java source. */
    private static String annotationValue(AnnotationValue av) {
        Object val = av.getValue();

        if (val instanceof String || val instanceof Character)
            return literalValue(val);

        if (val instanceof TypeMirror)
            return typeText((TypeMirror)val, Map.of()) + ".class";

        if (val instanceof VariableElement) {
            VariableElement ve = (VariableElement)val;

            return ((TypeElement)ve.getEnclosingElement()).getQualifiedName() + "." + ve.getSimpleName();
        }

        if (val instanceof AnnotationMirror) {
            AnnotationMirror am = (AnnotationMirror)val;
            String args = am.getElementValues().entrySet().stream()
                .sorted(Comparator.comparing(e -> e.getKey().getSimpleName().toString()))
                .map(e -> e.getKey().getSimpleName() + " = " + annotationValue(e.getValue()))
                .collect(Collectors.joining(", "));

            return '@' + ((TypeElement)am.getAnnotationType().asElement()).getQualifiedName().toString()
                + (args.isEmpty() ? "" : '(' + args + ')');
        }

        if (val instanceof List) {
            @SuppressWarnings("unchecked")
            List<? extends AnnotationValue> list = (List<? extends AnnotationValue>)val;

            return list.stream().map(JavaApi::annotationValue).collect(Collectors.joining(", ", "{", "}"));
        }

        return String.valueOf(val);
    }
}
