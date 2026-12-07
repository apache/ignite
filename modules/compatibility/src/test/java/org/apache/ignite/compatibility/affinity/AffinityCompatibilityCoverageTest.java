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
import java.util.List;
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
 * Fails when no case of {@link AffinityCompatibilityTest} uses a class of the affinity package, or when a setting of such a class
 * has the default value in all cases. Either way, {@link AffinityCompatibilityTest} does not compare the class or the setting.
 */
public class AffinityCompatibilityCoverageTest extends GridCommonAbstractTest {
    /** */
    @Test
    public void testAllClassesAndSettingsChecked() throws Exception {
        List<Object> caseObjs = caseObjects(startGrid(0));
        Set<String> notChecked = new TreeSet<>();

        for (Class<?> cls : affinityClasses()) {
            List<Object> objs = objectsOf(cls, caseObjs);

            if (objs.isEmpty())
                notChecked.add(cls.getSimpleName());
            else
                notChecked.addAll(defaultSettings(cls, objs));
        }

        assertTrue("Add a case to AffinityCompatibilityTest in the block of the first version that has the class or setting: " +
            notChecked, notChecked.isEmpty());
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

    /**
     * @return Classes of the affinity package that have objects: neither interfaces nor abstract classes. Tests of the package
     *      are in the same package, but in another jar or directory.
     */
    private static List<Class<?>> affinityClasses() throws IOException {
        URL productLocation = location(AffinityFunction.class);
        List<Class<?>> res = new ArrayList<>();

        for (ClassPath.ClassInfo info : ClassPath.from(AffinityFunction.class.getClassLoader())
            .getTopLevelClassesRecursive(AffinityFunction.class.getPackage().getName())) {
            Class<?> cls = info.load();

            if (!cls.isInterface() && !Modifier.isAbstract(cls.getModifiers()) && productLocation.equals(location(cls)))
                res.add(cls);
        }

        return res;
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
     * @param objs Objects.
     * @return Objects of exactly this class, without subclasses.
     */
    private static List<Object> objectsOf(Class<?> cls, List<Object> objs) {
        List<Object> res = new ArrayList<>();

        for (Object obj : objs) {
            if (obj.getClass() == cls)
                res.add(obj);
        }

        return res;
    }

    /**
     * @param cls Class.
     * @param objs Objects of the class.
     * @return Settings of the class that have the default value in all objects. The default value is the value of a new object
     *      if the class has a public constructor without parameters, and {@code null}, 0 or {@code false} otherwise.
     */
    private static List<String> defaultSettings(Class<?> cls, List<Object> objs) throws Exception {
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
