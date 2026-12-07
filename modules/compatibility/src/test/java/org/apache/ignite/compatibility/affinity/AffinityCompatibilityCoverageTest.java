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

package org.apache.ignite.compatibility.affinity;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import com.google.common.base.Defaults;
import com.google.common.reflect.ClassPath;
import org.apache.ignite.Ignite;
import org.apache.ignite.cache.affinity.AffinityFunction;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.internal.IgniteVersionUtils;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

/**
 * Checks that {@link AffinityCompatibilityTest} covers the affinity package: some case uses each class of the package, and
 * some case gives each setting of such a class a value other than the default. A new class or setting fails a test here
 * until a case for it is in the block of the first version that has it.
 */
public class AffinityCompatibilityCoverageTest extends GridCommonAbstractTest {
    /** {@inheritDoc} */
    @Override protected void beforeTestsStarted() throws Exception {
        super.beforeTestsStarted();

        startGrid(0);
    }

    /**
     * {@link AffinityCompatibilityTest} compares only the classes that its cases use. A class without a case can change
     * its distribution unnoticed.
     */
    @Test
    public void testEachClassHasCase() throws Exception {
        Map<Class<?>, List<Object>> used = affinityObjectsOfCases(grid(0));
        Set<String> withoutCase = new TreeSet<>();

        for (Class<?> cls : affinityClasses()) {
            if (!used.containsKey(cls))
                withoutCase.add(cls.getSimpleName());
        }

        assertTrue("No case of AffinityCompatibilityTest uses these classes. " +
            "Add a case to the block of the first version that has the class: " + withoutCase, withoutCase.isEmpty());
    }

    /**
     * A setting with the default value in all cases is compared only with that value. A change in how other values work
     * goes unnoticed.
     */
    @Test
    public void testEachSettingChangedInSomeCase() throws Exception {
        Set<String> onlyDflt = new TreeSet<>();

        for (Map.Entry<Class<?>, List<Object>> e : affinityObjectsOfCases(grid(0)).entrySet())
            onlyDflt.addAll(settingsWithDefaultValueOnly(e.getKey(), e.getValue()));

        assertTrue("All cases of AffinityCompatibilityTest keep the default value of these settings. " +
            "Add a case with another value to the block of the first version that has the setting: " + onlyDflt,
            onlyDflt.isEmpty());
    }

    /**
     * @param ign Node to build binary keys on.
     * @return Objects of the affinity package classes that the cases use, by the class.
     */
    private static Map<Class<?>, List<Object>> affinityObjectsOfCases(Ignite ign) {
        Map<Class<?>, List<Object>> res = new HashMap<>();

        for (Object obj : caseObjects(ign)) {
            if (isAffinityClass(obj.getClass()))
                res.computeIfAbsent(obj.getClass(), cls -> new ArrayList<>()).add(obj);
        }

        return res;
    }

    /**
     * @param ign Node to build binary keys on.
     * @return Keys, affinity functions and backup filters of all cases of the current version, including the cases
     *      that no release has yet.
     */
    private static List<Object> caseObjects(Ignite ign) {
        List<Object> res = new ArrayList<>(AffinityCompatibilityTest.keys(ign, IgniteVersionUtils.VER).values());

        for (int backups : AffinityCompatibilityTest.BACKUPS) {
            for (RendezvousAffinityFunction aff : AffinityCompatibilityTest.functions(backups, IgniteVersionUtils.VER).values()) {
                res.add(aff);

                if (aff.getAffinityBackupFilter() != null)
                    res.add(aff.getAffinityBackupFilter());
            }
        }

        return res;
    }

    /** @return Classes of the affinity package that have objects: neither interfaces nor abstract classes. */
    private static List<Class<?>> affinityClasses() throws IOException {
        List<Class<?>> res = new ArrayList<>();

        for (ClassPath.ClassInfo info : ClassPath.from(AffinityFunction.class.getClassLoader())
            .getTopLevelClassesRecursive(AffinityFunction.class.getPackage().getName())) {
            Class<?> cls = info.load();

            if (!cls.isInterface() && !Modifier.isAbstract(cls.getModifiers()) && isAffinityClass(cls))
                res.add(cls);
        }

        return res;
    }

    /**
     * Tests of the affinity package are in the same package, but in another jar or directory.
     *
     * @param cls Class.
     * @return {@code true} if the class is in the affinity package of the product.
     */
    private static boolean isAffinityClass(Class<?> cls) {
        return cls.getName().startsWith(AffinityFunction.class.getPackage().getName() + '.') &&
            location(cls).equals(location(AffinityFunction.class));
    }

    /**
     * @param cls Class.
     * @return Jar or directory of the class.
     */
    private static URL location(Class<?> cls) {
        return cls.getProtectionDomain().getCodeSource().getLocation();
    }

    /**
     * @param cls Class.
     * @param objs Objects of the class.
     * @return Settings of the class that have the default value in all objects. The default value is the value of a new object
     *      if the class has a public constructor without parameters, and {@code null}, 0 or {@code false} otherwise.
     */
    private static List<String> settingsWithDefaultValueOnly(Class<?> cls, List<Object> objs) throws Exception {
        Object dflt = null;

        for (Constructor<?> ctor : cls.getConstructors()) {
            if (ctor.getParameterCount() == 0)
                dflt = ctor.newInstance();
        }

        List<String> res = new ArrayList<>();

        for (Class<?> c = cls; c != Object.class; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                if (Modifier.isStatic(f.getModifiers()) || Modifier.isTransient(f.getModifiers()))
                    continue;

                f.setAccessible(true);

                Object dfltVal = dflt != null ? f.get(dflt) : Defaults.defaultValue(f.getType());

                boolean changed = false;

                for (Object obj : objs)
                    changed |= !Objects.deepEquals(f.get(obj), dfltVal);

                if (!changed)
                    res.add(cls.getSimpleName() + "." + f.getName());
            }
        }

        return res;
    }
}
