# Ignite Spring extensions with Spring Framework 7

Research date: 2026-11-06. Inspected sibling checkout `/Users/shendur/Applications/IntelliJ/ignite-extensions` at `4ce1d7cdd14dacd8d7d5b5d0fbcb7d84e6cc9c16`. No files in that checkout were modified. These findings describe its source, not every previously published extension version.

## Decision

| Artifact | Can the unchanged integration use Spring 7 by replacing dependencies? |
| --- | --- |
| `ignite-spring-cache-ext` | **Conditionally yes for synchronous caching.** Source/API inspection and a limited binary smoke test passed; real Ignite and annotation-driven integration still need validation. Async cache retrieval is not implemented. |
| `ignite-spring-data-ext` | **No for the inspected implementation.** Keeping Spring Data Commons 3.5.13 fails against Spring 7; replacing it with Spring Data Commons 4.x encounters removed classes and repository SPI methods. A source migration and rebuilt extension are needed. |

Both extensions already declare their Spring dependencies with Maven `provided` scope. Those declarations do not transitively supply Spring to a consuming project, so exclusions on these paths are mostly redundant. The application must supply compatible runtime dependencies. [Cache POM](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-cache-ext/pom.xml), [Data POM](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-data-ext/spring-data/pom.xml), [Maven scope rules](https://maven.apache.org/guides/introduction/introduction-to-dependency-mechanism.html)

## Baseline and dependency graph

The cache extension is `2.0.0-SNAPSHOT`; the Data extension is `3.2.0-SNAPSHOT`. Their internal parent inherits `org.apache.ignite:ignite-parent:2.20.0-SNAPSHOT` from a repository and pins Spring Data Commons to `3.5.13`. The matching Ignite checkout's parent pins Spring Framework `6.2.19`. These snapshot coordinates are not evidence of public repository availability. [Cache POM](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-cache-ext/pom.xml), [Data parent](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-data-ext/pom.xml), [extensions parent](/Users/shendur/Applications/IntelliJ/ignite-extensions/parent-internal/pom.xml), [Ignite parent](../../parent/pom.xml)

| Extension | Dependencies declared provided | Normal non-test dependencies |
| --- | --- | --- |
| Cache | `ignite-core`, `ignite-spring`, Spring `spring-context` | `org.apache.ignite:ignite-spring-data-commons:1.1.0` |
| Data | `ignite-core`, `ignite-indexing`, Spring `spring-context`, `spring-tx`, `org.springframework.data:spring-data-commons:3.5.13` | Ignite's `ignite-spring-data-commons:1.1.0`, Apache Commons Lang |

Sources: the module POMs linked above. **Ignite's `ignite-spring-data-commons` is not Spring's `spring-data-commons`.** The sibling module with that Ignite name contains shared Ignite adapters and declares only provided `ignite-core`; its current source version is `1.2.0-SNAPSHOT`, while the extension POMs select release `1.1.0`. It does not, by its name alone, bring Spring Data repositories into the cache extension. [Ignite commons POM](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-data-commons/pom.xml)

## Cache: viable with a scope limitation

`SpringCache` implements Spring's synchronous `Cache` operations: get, typed get, loader get, put, put-if-absent, evict, and clear. The cache managers use ordinary application-context lifecycle interfaces. The embedded manager calls `IgniteSpring.start(...)`, so its deployment also needs a compatible `ignite-spring` JAR, assessed in the [earlier research](ignite-spring-spring-7.md). [SpringCache source](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-cache-ext/src/main/java/org/apache/ignite/cache/spring/SpringCache.java), [SpringCacheManager source](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-cache-ext/src/main/java/org/apache/ignite/cache/spring/SpringCacheManager.java)

Spring's `Cache.retrieve(...)` asynchronous methods exist as default interface methods, so their absence from this implementation does not itself cause a missing-abstract-method linkage failure. However, the inherited implementation rejects retrieval with `UnsupportedOperationException`. Do not infer that async/CompletableFuture/reactive caching works from successful synchronous calls; that integration requires implementation and tests. This limitation predates Spring 7: the retrieve APIs were introduced in Spring 6.1. [Spring 7 Cache API](https://docs.spring.io/spring-framework/docs/7.0.x/javadoc-api/org/springframework/cache/Cache.html), [SpringCache source](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-cache-ext/src/main/java/org/apache/ignite/cache/spring/SpringCache.java)

**Executed smoke test:** all cache-extension production sources and local Ignite commons sources were compiled with `--release 17` against Spring `6.2.19`; unchanged class files then ran against Spring `7.0.10` and Commons Logging `1.4.0`. An in-memory dynamic proxy implementing `IgniteCacheProxy` exercised get/put, null wrapping, put-if-absent, Callable loading, eviction, and clear successfully. Calling `retrieve("x")` raised the expected `UnsupportedOperationException`. Temporary test source: `/var/folders/n9/g3tpky_53h19f74ncm51xhpc0000gn/T/ignite-cache7-pwtdmx46/CacheSmoke.java`.

**Limits:** this was an adapter-level test using supporting Ignite core `2.17.0`, previously compiled Ignite Spring helper classes, and local Ignite commons `1.2.0-SNAPSHOT` sources instead of declared release `1.1.0`. No real Ignite node/client, manager lifecycle, or `@Cacheable` interceptor integration was tested. It supports the conditional recommendation, not official support or complete application certification.

For a consumer already managing Spring Framework 7, use the cache extension plus explicit runtime dependencies for the chosen manager. An embedded-manager example is:

```xml
<!-- Spring versions are managed by the consumer's Spring 7 BOM/platform. -->
<dependency>
    <groupId>org.apache.ignite</groupId>
    <artifactId>ignite-spring-cache-ext</artifactId>
    <version>${ignite.cache.extension.version}</version>
</dependency>
<dependency>
    <groupId>org.apache.ignite</groupId>
    <artifactId>ignite-core</artifactId>
    <version>${ignite.version}</version>
</dependency>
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
```

Select actual available, mutually compatible Ignite artifact versions. Check the entire resolved dependency graph for Spring 6 and old `spring-jcl`, not just this extension's path. Exclusions are path-specific. [Maven exclusions](https://maven.apache.org/guides/introduction/introduction-to-optional-and-excludes-dependencies.html), [earlier Ignite Spring research](ignite-spring-spring-7.md)

## Data: dependency exclusion cannot fix the APIs

Spring Data 4.0 is part of the generation whose baseline is Spring Framework 7. This extension uses Spring Data's repository implementation SPI, which changed incompatibly. [Spring Data 2025.1 release notes](https://github.com/spring-projects/spring-data-commons/wiki/Spring-Data-2025.1-Release-Notes)

| Existing extension reference | Spring Data 4 change and consequence |
| --- | --- |
| `IgniteRepositoryFactory.getQueryLookupStrategy(Key, QueryMethodEvaluationContextProvider)` and `IgniteRepositoryQuery` provider field/constructor | `QueryMethodEvaluationContextProvider` was removed. The factory SPI now accepts `ValueExpressionDelegate`; the existing override cannot serve the new SPI. |
| `StringQuery` imports/calls `SpelQueryContext` and `SpelExtractor` | Removed in favor of `ValueExpressionQueryRewriter`. Query parsing needs migration. |
| `IgniteRepositoryFactory` calls `getTargetRepositoryViaReflection(...)` | Removed; the replacement is `instantiateClass(...)`. Existing bytecode references the removed method. |
| `IgniteQueryGenerator` imports `org.springframework.data.mapping.PropertyPath` and `PropertyReferenceException` | Moved to `org.springframework.data.core`. Existing class references target absent packages. |

Sources: [factory lines 145–150](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-data-ext/spring-data/src/main/java/org/apache/ignite/springdata/repository/support/IgniteRepositoryFactory.java:145), [repository query](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-data-ext/spring-data/src/main/java/org/apache/ignite/springdata/repository/query/IgniteRepositoryQuery.java:249), [StringQuery](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-data-ext/spring-data/src/main/java/org/apache/ignite/springdata/repository/query/StringQuery.java:34), [query generator](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-data-ext/spring-data/src/main/java/org/apache/ignite/springdata/repository/query/IgniteQueryGenerator.java:23), [official removal list](https://github.com/spring-projects/spring-data-commons/wiki/Spring-Data-2025.1-Release-Notes). Local `javap` inspection of the published Data Commons `4.1.1` JAR confirmed the new `getQueryLookupStrategy(Key, ValueExpressionDelegate)` signature.

Keeping **Spring Data Commons 3.5.13 while upgrading only Spring Framework to 7 also fails**. Data Commons' `QueryExecutionConverters` static initializer directly references Spring's `ListenableFuture`, removed in Framework 7. This is not conditional on the application actually declaring asynchronous query methods. [Data Commons 3.5.13 source](https://raw.githubusercontent.com/spring-projects/spring-data-commons/3.5.13/src/main/java/org/springframework/data/repository/util/QueryExecutionConverters.java), [Spring 7 removal notes](https://github.com/spring-projects/spring-framework/wiki/Spring-Framework-7.0-Release-Notes)

**Executed failure reproduction:** a Java probe calling `Class.forName("org.springframework.data.repository.util.QueryExecutionConverters")`, with Data Commons `3.5.13`, Spring `7.0.10` (core, beans, context, expression, AOP), and Commons Logging `1.4.0`, failed with:

```text
java.lang.NoClassDefFoundError: org/springframework/util/concurrent/ListenableFuture
    at org.springframework.data.repository.util.QueryExecutionConverters.<clinit>(QueryExecutionConverters.java:95)
```

Temporary source: `/var/folders/n9/g3tpky_53h19f74ncm51xhpc0000gn/T/ignite-data7-d8fvzqoi/Probe.java`. This directly confirms an incompatible core repository-infrastructure path without requiring an Ignite cluster.

The practical route is to use a version of the extension explicitly migrated to Spring Data 4, or port and rebuild this module: migrate the evaluation/query-rewriting SPI, update repository instantiation and moved types, then run repository creation, CRUD, derived/custom queries, SpEL parameters, pagination, and projections against the intended Ignite runtime. Merely excluding `org.springframework:*` cannot remove or update `org.springframework.data:*` APIs; those are different Maven group IDs. A dependency exclusion also cannot rewrite compiled bytecode. [Module dependency declarations](/Users/shendur/Applications/IntelliJ/ignite-extensions/modules/spring-data-ext/spring-data/pom.xml), [Spring Data migration notes](https://github.com/spring-projects/spring-data-commons/wiki/Spring-Data-2025.1-Release-Notes)
