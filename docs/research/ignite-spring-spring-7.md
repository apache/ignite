# Using ignite-spring with Spring Framework 7

Research date: 2026-11-06. Scope: checkout `71dfc5e3ba438d5721734167f13a234da1fefb62`, whose parent declares Ignite `2.20.0-SNAPSHOT` and Spring `6.2.19`. This is an assessment of this checkout, not a blanket compatibility statement about every released Ignite artifact. [Parent POM](../../parent/pom.xml)

## Conclusion

You can consume the ordinary `org.apache.ignite:ignite-spring` JAR, exclude its Spring dependencies, and supply Spring Framework 7 in the consuming application. Dependency replacement is supported by Maven. The module's production code uses a small set of Spring container, XML, lifecycle, AOP, and expression APIs; source review found no obvious reliance on the removed APIs called out by Spring 7. This makes the approach technically reasonable, but the default build here targets Spring 6.2.19, so dependency exclusion alone does not establish tested or officially supported Spring 7 compatibility. [Maven exclusions](https://maven.apache.org/guides/introduction/introduction-to-optional-and-excludes-dependencies.html), [module POM](../../modules/spring/pom.xml), [parent POM](../../parent/pom.xml), [Spring 7 release notes](https://github.com/spring-projects/spring-framework/wiki/Spring-Framework-7.0-Release-Notes)

## What the module actually depends on

Its non-test dependencies are `ignite-core`, `spring-context`, and `commons-logging`. `spring-context` is its only direct Spring artifact. The package-phase `copy-dependencies` execution copies Spring/logging dependency JARs separately; it is not a shade execution embedding Spring classes into the module JAR. Consequently, the ordinary Maven artifact can use the application's Spring classes. Do not copy the old Spring JARs from an Ignite binary distribution into the application as well. [Module POM](../../modules/spring/pom.xml), [parent JAR configuration](../../parent/pom.xml)

The parent pins Spring to `6.2.19` and Commons Logging to `1.4.0`. Keep `ignite-core` and `ignite-spring` on the same Ignite version: the Spring adapter calls Ignite internals such as `IgnitionEx` and resource-injection implementations. The local snapshot version must first be built/published to a repository available to the consuming project; its presence in this checkout does not imply availability from Maven Central. [Parent POM](../../parent/pom.xml), [IgniteSpring](../../modules/spring/src/main/java/org/apache/ignite/IgniteSpring.java), [resource context](../../modules/spring/src/main/java/org/apache/ignite/internal/processors/resource/GridSpringResourceContextImpl.java)

## Compatibility surface

| Function | Spring APIs used | Assessment |
| --- | --- | --- |
| XML configuration and bean loading | `GenericApplicationContext`, `XmlBeanDefinitionReader`, `DefaultListableBeanFactory`, resource classes, bean definitions | Requires Spring beans/context/core. Ordinary beans XML remains supported in Spring 7. |
| Embedded Ignite lifecycle | `ApplicationContextAware`, `SmartInitializingSingleton`, `DisposableBean` | Requires lifecycle startup and shutdown validation in the consuming application. |
| Thin-client lifecycle | `SmartLifecycle`, `DisposableBean` | Spring 7 adds default `isPauseable()`; it does not impose a new abstract method on this implementation. Test pause/restart if using that feature. |
| Ignite resource injection and proxies | `ApplicationContext.getBean(...)`, `Advised.getTargetSource().getTarget()` | Retain Spring AOP in the replacement dependency graph. |
| Expression restrictions | `SpelExpressionParser`, `LiteralExpression`, `ParserContext.TEMPLATE_EXPRESSION` | Retain Spring expression in the replacement dependency graph. |

Sources: [XML/expression implementation](../../modules/spring/src/main/java/org/apache/ignite/internal/util/spring/IgniteSpringHelperImpl.java), [embedded bean](../../modules/spring/src/main/java/org/apache/ignite/IgniteSpringBean.java), [client bean](../../modules/spring/src/main/java/org/apache/ignite/IgniteClientSpringBean.java), [bean injector](../../modules/spring/src/main/java/org/apache/ignite/internal/processors/resource/GridResourceSpringBeanInjector.java), [proxy handling](../../modules/spring/src/main/java/org/apache/ignite/internal/processors/resource/GridSpringResourceContextImpl.java), [Spring 7 SmartLifecycle API](https://docs.spring.io/spring-framework/docs/7.0.x/javadoc-api/org/springframework/context/SmartLifecycle.html), [Spring 7 release notes](https://github.com/spring-projects/spring-framework/wiki/Spring-Framework-7.0-Release-Notes).

Spring 7 retains Java 17 as its minimum. It removes `spring-jcl` in favor of Commons Logging and removes Spring's support for `javax.annotation`/`javax.inject` annotations. This module's production sources do not import those annotation packages. User beans may still need migration. Spring's wider Jakarta EE 11 changes matter if the consuming application uses web/JPA/validation integrations; they are not direct dependencies of this adapter. [Spring 7 release notes](https://github.com/spring-projects/spring-framework/wiki/Spring-Framework-7.0-Release-Notes), [module production sources](../../modules/spring/src/main/java)

## Consumer Maven configuration

If the other project already manages Spring 7, retain its existing dependency management. Otherwise, import a Spring Framework 7 BOM. `7.0.10` below is a concrete version inspected for this research, not a recommendation to override a framework-managed version.

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>org.springframework</groupId>
            <artifactId>spring-framework-bom</artifactId>
            <version>7.0.10</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>

<dependencies>
    <dependency>
        <groupId>org.apache.ignite</groupId>
        <artifactId>ignite-spring</artifactId>
        <version>${ignite.version}</version>
        <exclusions>
            <exclusion>
                <groupId>org.springframework</groupId>
                <artifactId>*</artifactId>
            </exclusion>
        </exclusions>
    </dependency>
    <dependency>
        <groupId>org.springframework</groupId>
        <artifactId>spring-context</artifactId>
    </dependency>
</dependencies>
```

The wildcard excludes the `org.springframework` group on the Ignite dependency path. For this module, an exact `spring-context` exclusion is also sufficient: it removes that whole transitive subtree, including the old Spring support modules. The explicit Spring 7 context dependency brings its matching support modules back. Exclusions apply to a particular dependency path, so check other dependencies for old Spring versions too. Dependency management controls transitive versions; setting a similarly named `spring.version` property in an unrelated consumer does not rewrite a published dependency's POM. [Maven exclusions](https://maven.apache.org/guides/introduction/introduction-to-optional-and-excludes-dependencies.html), [Maven dependency management](https://maven.apache.org/guides/introduction/introduction-to-dependency-mechanism.html)

The locally cached published Spring `7.0.10` POMs confirm that `spring-context` brings `spring-aop`, `spring-beans`, `spring-core`, `spring-expression`, and Micrometer observation; `spring-core` brings Commons Logging and JSpecify. Keep those normal transitive dependencies. Spring 7 has no `spring-jcl` replacement artifact to add. [Spring context POM](https://repo.maven.apache.org/maven2/org/springframework/spring-context/7.0.10/spring-context-7.0.10.pom), [Spring core POM](https://repo.maven.apache.org/maven2/org/springframework/spring-core/7.0.10/spring-core-7.0.10.pom), [Spring 7 release notes](https://github.com/spring-projects/spring-framework/wiki/Spring-Framework-7.0-Release-Notes)

## Verification before adoption

A limited binary smoke test passed during this research: five of the module's six production classes were compiled against Spring `6.2.19` with `--release 17`, then those unchanged class files were run with Spring `7.0.10` and Commons Logging `1.4.0`. `IgniteSpringHelperImpl.applicationContext(InputStream, "unusedProperty")` parsed ordinary beans XML, executed the excluded-property postprocessor, refreshed the context, returned the expected string bean, and closed successfully. Test source: `/var/folders/n9/g3tpky_53h19f74ncm51xhpc0000gn/T/ignite-spring7-go3qffw4/Smoke.java` (temporary local evidence).

Limits: the available supporting `ignite-core` JAR was `2.17.0`, not this checkout's snapshot. `IgniteSpringBean` was excluded from compilation because the older core lacks the newer `Ignite.withApplicationAttributes` API. The test ran on JDK 27 with `--add-opens java.base/java.nio=ALL-UNNAMED`; this does not establish the intended deployment JDK's behavior. No complete reactor build, embedded-node lifecycle, thin-client lifecycle, or full integration suite ran. The smoke test is evidence for the XML/helper path, not certification of the complete artifact or application.

Run `mvn dependency:tree` in the consuming project and ensure that Spring Framework modules resolve consistently to the intended 7.x version and old `spring-jcl` is absent. Then test the exact consumed Ignite artifact with the application's real configuration: XML loading if used, context startup/shutdown, cache operations, `@SpringResource` injection, proxy unwrapping, and thin-client reconnection/lifecycle where applicable. These checks exercise the integration points visible in the source above. The module's existing suite is [IgniteSpringTestSuite](../../modules/spring/src/test/java/org/apache/ignite/testsuites/IgniteSpringTestSuite.java).

This assessment does not automatically cover separate Spring Data, caching, transaction, or Boot integration artifacts, nor OSGi deployment. The module has an OSGi `Require-Bundle` declaration for a ServiceMix Spring context bundle, so OSGi needs separate bundle-resolution validation. [Module POM](../../modules/spring/pom.xml), [Spring integration documentation](../_docs/extensions-and-integrations/spring)
