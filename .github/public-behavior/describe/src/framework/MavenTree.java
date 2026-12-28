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

package framework;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.SAXException;

/**
 * Resolves the Maven reactor structure, parent inheritance, properties, BOM modules, required build profiles and
 * {@code maven-javadoc-plugin} package filters from {@code pom.xml} files without hardcoding directory paths.
 */
public final class MavenTree {
    /** Placeholder pattern {@code ${name}} in Maven POM text. */
    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([^}]+)}");

    /** Tree root. */
    private final Path root;

    /** Root reactor POM. */
    private final Pom rootPom;

    /** All reactor POMs keyed by their normalized {@code pom.xml} path. */
    private final Map<Path, Pom> pomsByFile = new LinkedHashMap<>();

    /** All reactor POMs keyed by {@code groupId:artifactId}. */
    private final Map<String, Pom> pomsByCoords = new LinkedHashMap<>();

    /** Profiles declared across reactor POMs that activate additional modules. */
    private final List<ProfileModules> profiles = new ArrayList<>();

    /** Compiled regexes of {@code maven-javadoc-plugin} {@code excludePackageNames}. */
    private final List<Pattern> excludedPackages = new ArrayList<>();

    /** @param root Tree root containing the root {@code pom.xml}. */
    public MavenTree(Path root) throws IOException {
        this.root = root.toRealPath();
        this.rootPom = loadPom(this.root.resolve("pom.xml"));

        if (this.rootPom == null)
            throw new IllegalStateException("Root pom.xml not found in " + this.root);

        traverseModules(this.rootPom, true);

        Set<Pom> resolvedParents = new HashSet<>();

        for (Pom pom : new ArrayList<>(pomsByFile.values()))
            resolveParent(pom, resolvedParents);

        for (Pom pom : pomsByFile.values())
            pomsByCoords.put(pom.coordinates(), pom);

        for (Pom pom : pomsByFile.values()) {
            if (pom.parent == null && pom.parentCoords != null)
                pom.parent = pomsByCoords.get(pom.parentCoords);
        }

        collectJavadocExcludes();
    }

    /**
     * CLI entry point used by {@code describe.sh} and the GitHub Actions workflow before or after the Maven build.
     *
     * @param args Command ({@code profiles}, {@code classpath} or {@code watch-paths}) followed by one or more tree roots.
     */
    public static void main(String[] args) throws Exception {
        if (args.length < 2)
            throw new IllegalArgumentException("Usage: MavenTree <profiles|classpath|watch-paths> <root>...");

        switch (args[0]) {
            case "profiles" -> System.out.print(String.join(",", new MavenTree(Path.of(args[1])).requiredProfiles()));
            case "classpath" -> System.out.print(String.join(File.pathSeparator, new MavenTree(Path.of(args[1])).buildClasspath()));
            case "watch-paths" -> {
                Set<String> paths = new LinkedHashSet<>();

                for (int i = 1; i < args.length; i++)
                    paths.addAll(new MavenTree(Path.of(args[i])).watchPaths());

                paths.forEach(System.out::println);
            }
            default -> throw new IllegalArgumentException("Unknown command: " + args[0]);
        }
    }

    /** @return All modules in the Maven reactor. */
    public List<Module> modules() {
        List<Module> res = new ArrayList<>();

        for (Pom pom : pomsByFile.values())
            res.add(toModule(pom));

        return res;
    }

    /** @return Reactor modules whose main JAR is published in the project BOM. */
    public List<Module> bomModules() throws IOException {
        Pom bom = findBomPom();
        List<Module> res = new ArrayList<>();

        for (Dep dep : readBomDependencies(bom)) {
            Pom target = pomsByCoords.get(dep.groupId + ':' + dep.artifactId);

            if (target != null && (dep.type == null || "jar".equals(dep.type)) && dep.classifier == null)
                res.add(toModule(target));
        }

        return res;
    }

    /** @return Minimal set of Maven profile IDs needed so every BOM module in the reactor is built. */
    public Set<String> requiredProfiles() throws IOException {
        Pom bom = findBomPom();
        List<Path> queue = new ArrayList<>();
        Set<Path> queued = new HashSet<>();

        for (Dep dep : readBomDependencies(bom)) {
            Pom target = pomsByCoords.get(dep.groupId + ':' + dep.artifactId);

            if (target != null && !target.defaultActive && (dep.type == null || "jar".equals(dep.type))
                && dep.classifier == null && queued.add(target.dir))
                queue.add(target.dir);
        }

        Set<String> selected = new LinkedHashSet<>();

        for (int i = 0; i < queue.size(); i++) {
            Path dir = queue.get(i);
            ProfileModules chosen = profiles.stream()
                .filter(p -> p.moduleDirs.contains(dir))
                .min(Comparator.comparingInt(p -> p.moduleDirs.size()))
                .orElse(null);

            if (chosen != null) {
                selected.add(chosen.id);

                if (!chosen.owner.defaultActive && queued.add(chosen.owner.dir))
                    queue.add(chosen.owner.dir);
            }
        }

        return selected;
    }

    /** @return Deduplicated class path of compiled reactor output directories and {@code target/classpath.txt} entries. */
    public Set<String> buildClasspath() throws IOException {
        Set<String> entries = new LinkedHashSet<>();

        for (Module m : modules()) {
            if (Files.isDirectory(m.classesDir()))
                entries.add(m.classesDir().toString());

            Path cpFile = m.dir().resolve("target/classpath.txt");

            if (Files.isRegularFile(cpFile)) {
                for (String item : Files.readString(cpFile).split(Pattern.quote(File.pathSeparator))) {
                    String trimmed = item.trim();

                    if (!trimmed.isEmpty())
                        entries.add(trimmed);
                }
            }
        }

        return entries;
    }

    /** @return Relative reactor POM and top-level directories of modules active in the check's build and their parents. */
    public Set<String> watchPaths() throws IOException {
        Set<String> activeProfiles = requiredProfiles();
        Set<Path> activeDirs = new HashSet<>();

        for (ProfileModules pm : profiles) {
            if (activeProfiles.contains(pm.id))
                activeDirs.addAll(pm.moduleDirs);
        }

        Set<Pom> watched = new LinkedHashSet<>();

        for (Pom pom : pomsByFile.values()) {
            if (pom.defaultActive || activeDirs.contains(pom.dir))
                addWithParents(pom, watched);
        }

        Set<String> res = new LinkedHashSet<>();

        res.add("pom.xml");

        for (Pom pom : watched) {
            if (pom == rootPom)
                continue;

            Path rel = root.relativize(pom.dir);

            if (rel.getNameCount() > 0)
                res.add(rel.getName(0).toString());
        }

        return res;
    }

    /** @return {@code True} if {@code maven-javadoc-plugin} publishes {@code pkg}. */
    public boolean publicPackage(String pkg) {
        for (Pattern pat : excludedPackages) {
            if (pat.matcher(pkg).matches())
                return false;
        }

        return true;
    }

    /** Resolved Maven reactor module. */
    public record Module(String artifactId, Path dir, Path sourceDir, Path classesDir) {}

    /** Dependency entry inside {@code dependencyManagement}. */
    private record Dep(String groupId, String artifactId, String type, String classifier) {}

    /** Maven profile declared in {@code owner} that activates a set of module directories. */
    private record ProfileModules(Pom owner, String id, Set<Path> moduleDirs) {}

    /** Converts a {@link Pom} into its resolved {@link Module} directories. */
    private static Module toModule(Pom pom) {
        String src = pom.inheritedBuildSetting("sourceDirectory", "src/main/java");
        String out = pom.inheritedBuildSetting("outputDirectory", "target/classes");

        return new Module(pom.artifactId, pom.dir, resolvePath(pom.dir, src), resolvePath(pom.dir, out));
    }

    /** Resolves a path that may already be absolute (after {@code ${project.basedir}} interpolation) or module-relative. */
    private static Path resolvePath(Path base, String pathText) {
        Path p = Path.of(pathText);

        return p.isAbsolute() ? p.normalize() : base.resolve(p).normalize();
    }

    /** Recursively follows {@code <modules>} and {@code <profiles>/<profile>/<modules>} from {@code pom}. */
    private void traverseModules(Pom pom, boolean activeByDefault) throws IOException {
        if (activeByDefault)
            pom.defaultActive = true;

        for (String sub : moduleNames(childElement(pom.xml, "modules"))) {
            Pom child = loadModulePom(pom.dir, sub);

            if (child != null)
                traverseModules(child, activeByDefault);
        }

        Element profilesEl = childElement(pom.xml, "profiles");

        if (profilesEl == null)
            return;

        for (Element profile : childElements(profilesEl, "profile")) {
            String id = childText(profile, "id");
            List<String> mods = moduleNames(childElement(profile, "modules"));

            if (id == null || mods.isEmpty())
                continue;

            Set<Path> activated = new LinkedHashSet<>();

            for (String sub : mods) {
                Pom child = loadModulePom(pom.dir, sub);

                if (child != null) {
                    collectSubtreeDirs(child, activated);
                    traverseModules(child, false);
                }
            }

            if (!activated.isEmpty())
                profiles.add(new ProfileModules(pom, id, activated));
        }
    }

    /** Collects {@code pom.dir} and the directories of its default submodules into {@code out}. */
    private void collectSubtreeDirs(Pom pom, Set<Path> out) throws IOException {
        if (!out.add(pom.dir))
            return;

        for (String sub : moduleNames(childElement(pom.xml, "modules"))) {
            Pom child = loadModulePom(pom.dir, sub);

            if (child != null)
                collectSubtreeDirs(child, out);
        }
    }

    /** Loads a submodule's {@code pom.xml} relative to {@code baseDir}, or returns {@code null} if absent. */
    private Pom loadModulePom(Path baseDir, String moduleEntry) throws IOException {
        Path candidate = baseDir.resolve(moduleEntry);
        Path pomFile = Files.isDirectory(candidate) ? candidate.resolve("pom.xml") : candidate;

        return loadPom(pomFile);
    }

    /** Parses and registers {@code pomFile} if it lies within {@link #root} and exists. */
    private Pom loadPom(Path pomFile) throws IOException {
        if (!Files.isRegularFile(pomFile))
            return null;

        Path real = pomFile.toRealPath();

        if (!real.startsWith(root))
            return null;

        Pom existing = pomsByFile.get(real);

        if (existing != null)
            return existing;

        Pom parsed = new Pom(real, xml(real).getDocumentElement());

        pomsByFile.put(real, parsed);

        return parsed;
    }

    /** Recursively links {@code pom.parent} using Maven's {@code <parent><relativePath>} rule (default {@code ../pom.xml}). */
    private void resolveParent(Pom pom, Set<Pom> visited) throws IOException {
        if (!visited.add(pom) || pom.parentCoords == null)
            return;

        String rel = pom.parentRelativePath;

        if (rel != null && rel.isEmpty())
            return;

        Path target = pom.dir.resolve(rel == null ? "../pom.xml" : rel);
        Path pomFile = Files.isDirectory(target) ? target.resolve("pom.xml") : target;
        Pom candidate = loadPom(pomFile);

        if (candidate != null && candidate != pom) {
            resolveParent(candidate, visited);

            if (pom.parentCoords.equals(candidate.coordinates()) || pom.parentCoords.equals(candidate.rawCoordinates()))
                pom.parent = candidate;
        }
    }

    /** @return {@code ignite-bom} module in the reactor, or {@code null} if absent. */
    private Pom findBomPomOrNull() {
        for (Pom pom : pomsByFile.values()) {
            if ("pom".equals(pom.packaging) && "ignite-bom".equals(pom.artifactId))
                return pom;
        }

        return null;
    }

    /** Finds {@code ignite-bom} in the reactor without hardcoding its directory path, failing clearly if it is absent. */
    private Pom findBomPom() {
        Pom bom = findBomPomOrNull();

        if (bom == null)
            throw new IllegalStateException("Module ignite-bom not found in Maven reactor rooted at " + root);

        return bom;
    }

    /**
     * Reads BOM dependencies from the flattened POM produced by {@code flatten-maven-plugin} if present, otherwise directly
     * from the BOM {@code pom.xml} with Maven property interpolation.
     */
    private List<Dep> readBomDependencies(Pom bom) throws IOException {
        Element sourceXml = bom.xml;
        String flattenedName = bom.flattenedPomFilename();

        if (flattenedName != null) {
            Path flattened = resolvePath(bom.dir, flattenedName);

            if (Files.isRegularFile(flattened))
                sourceXml = xml(flattened).getDocumentElement();
        }

        Element depMgmt = childElement(sourceXml, "dependencyManagement");
        Element depsEl = depMgmt == null ? null : childElement(depMgmt, "dependencies");
        List<Dep> res = new ArrayList<>();

        if (depsEl == null)
            return res;

        for (Element dep : childElements(depsEl, "dependency")) {
            String group = bom.interpolate(childText(dep, "groupId"));
            String artifact = bom.interpolate(childText(dep, "artifactId"));
            String type = bom.interpolate(childText(dep, "type"));
            String classifier = bom.interpolate(childText(dep, "classifier"));

            res.add(new Dep(group, artifact, type, classifier));
        }

        return res;
    }

    /** Collects aggregate Javadoc {@code excludePackageNames} from the root POM and shared parent POMs. */
    private void collectJavadocExcludes() throws IOException {
        Set<Pom> relevant = new LinkedHashSet<>();

        addWithParents(rootPom, relevant);

        Pom bom = findBomPomOrNull();

        if (bom != null) {
            addWithParents(bom.parent, relevant);

            for (Dep dep : readBomDependencies(bom)) {
                Pom target = pomsByCoords.get(dep.groupId + ':' + dep.artifactId);

                if (target != null && (dep.type == null || "jar".equals(dep.type)) && dep.classifier == null)
                    addWithParents(target.parent, relevant);
            }
        }

        Set<String> patterns = new LinkedHashSet<>();

        for (Pom pom : relevant) {
            collectBuildJavadocExcludes(pom, childElement(pom.xml, "build"), patterns);

            Element profilesEl = childElement(pom.xml, "profiles");

            if (profilesEl == null)
                continue;

            List<Element> pomProfiles = childElements(profilesEl, "profile");

            // Ignite builds aggregate docs with -Pjavadoc, which deactivates activeByDefault profiles in the same POM.
            boolean hasJavadoc = pomProfiles.stream().anyMatch(p -> "javadoc".equals(childText(p, "id")));

            for (Element profile : pomProfiles) {
                if (hasJavadoc ? "javadoc".equals(childText(profile, "id")) : isActiveByDefaultProfile(profile))
                    collectBuildJavadocExcludes(pom, childElement(profile, "build"), patterns);
            }
        }

        for (String pat : patterns)
            excludedPackages.add(javadocPatternToRegex(pat));
    }

    /** @return {@code True} if {@code profile} has {@code <activation><activeByDefault>true</activeByDefault></activation>}. */
    private static boolean isActiveByDefaultProfile(Element profile) {
        Element act = childElement(profile, "activation");

        return act != null && "true".equals(childText(act, "activeByDefault"));
    }

    /** Extracts {@code excludePackageNames} tokens from {@code maven-javadoc-plugin} inside {@code build}. */
    private static void collectBuildJavadocExcludes(Pom pom, Element build, Set<String> out) {
        if (build == null)
            return;

        NodeList plugins = build.getElementsByTagName("plugin");

        for (int i = 0; i < plugins.getLength(); i++) {
            Element plugin = (Element)plugins.item(i);

            if (!"maven-javadoc-plugin".equals(childText(plugin, "artifactId")))
                continue;

            NodeList excludes = plugin.getElementsByTagName("excludePackageNames");

            for (int j = 0; j < excludes.getLength(); j++) {
                Node excNode = excludes.item(j);

                if (isTestJavadocExecution(excNode, plugin))
                    continue;

                String raw = pom.interpolate(excNode.getTextContent());

                for (String token : raw.split("[:;,\\s]+")) {
                    if (!token.isEmpty())
                        out.add(token);
                }
            }
        }
    }

    /** @return {@code True} if {@code node} sits inside an {@code <execution>} whose goals are all {@code test-*}. */
    private static boolean isTestJavadocExecution(Node node, Element plugin) {
        for (Node cur = node.getParentNode(); cur != null && cur != plugin; cur = cur.getParentNode()) {
            if (cur instanceof Element && "execution".equals(cur.getNodeName())) {
                NodeList goals = ((Element)cur).getElementsByTagName("goal");

                if (goals.getLength() == 0)
                    return false;

                for (int i = 0; i < goals.getLength(); i++) {
                    if (!goals.item(i).getTextContent().trim().startsWith("test-"))
                        return false;
                }

                return true;
            }
        }

        return false;
    }

    /** Adds {@code pom} and its {@code <parent>} chain into {@code out}. */
    private static void addWithParents(Pom pom, Set<Pom> out) {
        for (Pom cur = pom; cur != null && out.add(cur); cur = cur.parent) {
            // Walk parent chain.
        }
    }

    /** Converts a {@code maven-javadoc-plugin} wildcard package pattern (where {@code *} may appear anywhere) to a regex. */
    private static Pattern javadocPatternToRegex(String pat) {
        StringBuilder regex = new StringBuilder("^");

        for (int i = 0; i < pat.length(); i++) {
            char c = pat.charAt(i);

            if (c == '*')
                regex.append(".*");
            else if ("\\.[]{}()+-?^$|".indexOf(c) >= 0)
                regex.append('\\').append(c);
            else
                regex.append(c);
        }

        return Pattern.compile(regex.append('$').toString());
    }

    /** Single parsed {@code pom.xml} node in the reactor. */
    private final class Pom {
        /** Real path to {@code pom.xml}. */
        final Path file;

        /** Directory containing {@code pom.xml}. */
        final Path dir;

        /** Root {@code <project>} XML element. */
        final Element xml;

        /** Own {@code <groupId>}, or {@code null} if inherited from {@code <parent>}. */
        final String ownGroupId;

        /** Own {@code <artifactId>}. */
        final String artifactId;

        /** Own {@code <version>}, or {@code null} if inherited from {@code <parent>}. */
        final String ownVersion;

        /** Packaging (defaults to {@code jar} per Maven Super POM). */
        final String packaging;

        /** Declared {@code parentGroupId:parentArtifactId}, or {@code null}. */
        final String parentCoords;

        /** Declared {@code <parent><version>}, or {@code null}. */
        final String parentVersion;

        /** Declared {@code <parent><relativePath>}: {@code null} if omitted, {@code ""} if explicitly empty. */
        final String parentRelativePath;

        /** Own {@code <properties>} map. */
        final Map<String, String> properties = new HashMap<>();

        /** Resolved parent POM in this repository, if any. */
        Pom parent;

        /** Whether this module is active in the default build without {@code -P} profiles. */
        boolean defaultActive;

        /** Parses basic coordinates, parent link and properties from {@code xml}. */
        Pom(Path file, Element xml) {
            this.file = file;
            this.dir = file.getParent();
            this.xml = xml;
            this.ownGroupId = childText(xml, "groupId");
            this.artifactId = childText(xml, "artifactId");
            this.ownVersion = childText(xml, "version");

            String pkg = childText(xml, "packaging");
            this.packaging = pkg == null ? "jar" : pkg;

            Element parentEl = childElement(xml, "parent");

            if (parentEl != null) {
                String pg = childText(parentEl, "groupId");
                String pa = childText(parentEl, "artifactId");

                this.parentCoords = pg != null && pa != null ? pg + ':' + pa : null;
                this.parentVersion = childText(parentEl, "version");

                Element relEl = childElement(parentEl, "relativePath");
                this.parentRelativePath = relEl == null ? null : relEl.getTextContent().trim();
            }
            else {
                this.parentCoords = null;
                this.parentVersion = null;
                this.parentRelativePath = null;
            }

            Element propsEl = childElement(xml, "properties");

            if (propsEl != null) {
                for (Node n = propsEl.getFirstChild(); n != null; n = n.getNextSibling()) {
                    if (n instanceof Element)
                        properties.put(n.getNodeName(), n.getTextContent().trim());
                }
            }
        }

        /** @return Raw {@code groupId:artifactId} using own or declared parent groupId before parent linking. */
        String rawCoordinates() {
            String g = ownGroupId != null ? ownGroupId : parentCoords == null ? null : parentCoords.split(":", 2)[0];

            return g + ':' + artifactId;
        }

        /** @return Effective {@code groupId:artifactId}. */
        String coordinates() {
            return groupId() + ':' + artifactId;
        }

        /** @return Effective {@code groupId} walking up the {@code <parent>} chain. */
        String groupId() {
            Set<Pom> seen = new HashSet<>();

            for (Pom cur = this; cur != null && seen.add(cur); cur = cur.parent) {
                if (cur.ownGroupId != null)
                    return interpolate(cur.ownGroupId);

                if (cur.parent == null && cur.parentCoords != null)
                    return interpolate(cur.parentCoords.split(":", 2)[0]);
            }

            return "";
        }

        /** @return Effective {@code version} walking up the {@code <parent>} chain. */
        String version() {
            Set<Pom> seen = new HashSet<>();

            for (Pom cur = this; cur != null && seen.add(cur); cur = cur.parent) {
                if (cur.ownVersion != null)
                    return interpolate(cur.ownVersion);

                if (cur.parent == null && cur.parentVersion != null)
                    return interpolate(cur.parentVersion);
            }

            return "";
        }

        /** Interpolates Maven {@code ${...}} placeholders against this POM and its {@code <parent>} chain. */
        String interpolate(String raw) {
            if (raw == null || !raw.contains("${"))
                return raw;

            String cur = raw;

            for (int depth = 0; depth < 16 && cur.contains("${"); depth++) {
                Matcher m = PLACEHOLDER.matcher(cur);
                StringBuilder sb = new StringBuilder();
                boolean changed = false;

                while (m.find()) {
                    String val = lookupProperty(m.group(1));

                    if (val != null) {
                        m.appendReplacement(sb, Matcher.quoteReplacement(val));
                        changed = true;
                    }
                    else
                        m.appendReplacement(sb, Matcher.quoteReplacement(m.group(0)));
                }

                m.appendTail(sb);
                cur = sb.toString();

                if (!changed)
                    break;
            }

            return cur;
        }

        /** Looks up a single property name in built-in {@code project.*} fields, parent chain, or reactor root. */
        private String lookupProperty(String name) {
            return switch (name) {
                case "project.groupId", "pom.groupId" -> groupId();
                case "project.artifactId", "pom.artifactId" -> artifactId;
                case "project.version", "pom.version" -> version();
                case "project.basedir", "basedir" -> dir.toString();
                default -> {
                    Set<Pom> seen = new HashSet<>();

                    for (Pom p = this; p != null && seen.add(p); p = p.parent) {
                        if (p.properties.containsKey(name))
                            yield p.properties.get(name);
                    }

                    yield rootPom.properties.get(name);
                }
            };
        }

        /** @return Inherited {@code <build>} directory setting, or {@code defaultRel} if unset. */
        String inheritedBuildSetting(String tagName, String defaultRel) {
            Set<Pom> seen = new HashSet<>();

            for (Pom cur = this; cur != null && seen.add(cur); cur = cur.parent) {
                Element build = childElement(cur.xml, "build");
                String val = build == null ? null : childText(build, tagName);

                if (val != null && !val.isEmpty())
                    return interpolate(val);
            }

            return defaultRel;
        }

        /** @return Configured {@code flattenedPomFilename} of {@code flatten-maven-plugin} along the parent chain, or default. */
        String flattenedPomFilename() {
            Set<Pom> seen = new HashSet<>();

            for (Pom cur = this; cur != null && seen.add(cur); cur = cur.parent) {
                NodeList plugins = cur.xml.getElementsByTagName("plugin");

                for (int i = 0; i < plugins.getLength(); i++) {
                    Element plugin = (Element)plugins.item(i);

                    if (!"flatten-maven-plugin".equals(childText(plugin, "artifactId")))
                        continue;

                    NodeList names = plugin.getElementsByTagName("flattenedPomFilename");

                    if (names.getLength() > 0)
                        return interpolate(names.item(0).getTextContent().trim());
                }
            }

            return ".flattened-pom.xml";
        }
    }

    /** @return Parsed XML document with {@code DOCTYPE} disabled against XXE from untrusted PR files. */
    private static Document xml(Path file) throws IOException {
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();

            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);

            return factory.newDocumentBuilder().parse(file.toFile());
        }
        catch (ParserConfigurationException | SAXException e) {
            throw new IOException("Cannot parse " + file, e);
        }
    }

    /** @return Direct child {@link Element} with {@code name}, or {@code null}. */
    private static Element childElement(Element parent, String name) {
        for (Node n = parent.getFirstChild(); n != null; n = n.getNextSibling()) {
            if (n instanceof Element && n.getNodeName().equals(name))
                return (Element)n;
        }

        return null;
    }

    /** @return All direct child {@link Element}s with {@code name}. */
    private static List<Element> childElements(Element parent, String name) {
        List<Element> res = new ArrayList<>();

        for (Node n = parent.getFirstChild(); n != null; n = n.getNextSibling()) {
            if (n instanceof Element && n.getNodeName().equals(name))
                res.add((Element)n);
        }

        return res;
    }

    /** @return Trimmed text of the direct child element {@code name}, or {@code null}. */
    private static String childText(Element parent, String name) {
        Element el = childElement(parent, name);

        return el == null ? null : el.getTextContent().trim();
    }

    /** @return Trimmed {@code <module>} entries inside a {@code <modules>} element. */
    private static List<String> moduleNames(Element modulesEl) {
        if (modulesEl == null)
            return List.of();

        List<String> res = new ArrayList<>();

        for (Element m : childElements(modulesEl, "module")) {
            String text = m.getTextContent().trim();

            if (!text.isEmpty())
                res.add(text);
        }

        return res;
    }
}
