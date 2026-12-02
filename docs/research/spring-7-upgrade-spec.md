# Upgrade Ignite and Ignite Extensions to Spring Framework 7

Status: `ready-for-agent`.

Publication: local Markdown specification, as selected by the user. Test scope approved by the user on 2026-11-16.

## Problem Statement

Applications adopting Spring Framework 7 cannot reliably use the current Spring integrations across the Ignite and Ignite Extensions workspace. The projects currently target Framework 6.2, Spring Data 3.5, and Boot 3.5. Overriding Framework dependencies alone breaks the repository integration, and independent version pins can leave applications with incompatible dependencies.

We need a coordinated upgrade with the smallest practical implementation and maintenance cost, preserving existing application behavior and Java 17 compatibility. Consumers that do not use Boot must not acquire a Boot requirement.

## Solution

Upgrade the current integration release line to Spring Framework 7.0, migrate the Ignite repository adapter to Spring Data 4.0, and align Spring Session and Security. Upgrade both existing Boot autoconfiguration extensions and their examples to Boot 4.0 while keeping standalone integrations independent of Boot.

Deliver in increments: core Spring and URI deployment; cache and transactions; Data repositories; Boot integration; Session and broader dependency validation. The first increment is useful independently, but completion of this specification requires all listed integrations and acceptance checks.

## User Stories

1. As an application developer, I want to use Ignite with Spring Framework 7, so that I can upgrade my application framework.
2. As a standalone Spring user, I want Ignite integration without Spring Boot, so that my application architecture remains unchanged.
3. As a Java 17 user, I want the upgraded integrations to retain that baseline, so that a framework upgrade does not force a JDK migration.
4. As an XML configuration user, I want my existing bean configuration to load, so that I do not need to rewrite it as Java configuration.
5. As an embedded-node user, I want Spring context startup and shutdown to manage Ignite correctly, so that resources are initialized and released predictably.
6. As a thin-client user, I want the same supported lifecycle and connection behavior after upgrading, so that remote cache access continues to work.
7. As an Ignite application developer, I want Spring resource injection and proxy handling preserved, so that existing managed objects continue to receive their dependencies.
8. As a URI deployment user, I want Spring-based deployment descriptors to keep working, so that deployed tasks remain discoverable and executable.
9. As a cache user, I want synchronous annotation-driven caching, eviction, and cache clearing preserved, so that my application retains its caching behavior.
10. As a transaction user, I want successful work committed and failing work rolled back, so that the upgrade preserves consistency.
11. As a transaction user, I want supported propagation, suspension, and cleanup behavior preserved, so that nested application operations remain correct.
12. As a cache-store user, I want JDBC store operations to retain their existing transaction participation, so that cache-store behavior does not regress.
13. As a repository user, I want existing repository interfaces and CRUD operations to work with Spring Data 4, so that application code needs minimal changes.
14. As a repository user, I want derived queries and compound-key operations preserved, so that existing data access remains correct.
15. As a repository user, I want declared queries, named and positional parameters, and expression-based bindings preserved, so that query results remain consistent.
16. As a repository user, I want pagination, sorting, projections, and custom conversions preserved, so that existing result handling continues to work.
17. As a repository user, I want embedded and thin-client repositories validated, so that either deployment model remains usable.
18. As a Boot application developer, I want Ignite autoconfiguration to work with Boot 4, so that application startup remains automatic.
19. As a Boot application developer, I want my custom Ignite beans to take precedence, so that autoconfiguration does not replace explicit application choices.
20. As a Boot application developer, I want optional repository integration to activate only when its dependencies and conditions are met, so that applications without repositories still start.
21. As a Boot example user, I want the supplied examples to compile and start with the upgraded dependencies, so that they demonstrate a working configuration.
22. As a Session user, I want session creation, access, expiration, and deletion preserved, so that HTTP session behavior survives the upgrade.
23. As a Session user, I want principal indexing and session events preserved for embedded and client repositories, so that authentication-related session workflows keep working.
24. As a maintainer, I want one compatible dependency generation selected in each application, so that runtime linkage errors do not emerge from mixed Spring versions.
25. As a maintainer, I want validation to exercise the newly built Ignite artifacts, so that stale published extensions cannot produce misleading test results.
26. As a maintainer, I want existing behavior-level tests reused, so that the upgrade does not introduce unnecessary test infrastructure.
27. As a release maintainer, I want packaged startup and affected-module checks, so that compatibility extends beyond isolated source compilation.

## Implementation Decisions

- Preserve Java 17 as the compilation and runtime acceptance baseline. Use a suitable JDK for the build; JDK 27 compatibility remediation is separate work.
- Use the research's aligned candidate set: Framework 7.0.10, Boot 4.0.9, Data Commons 4.0.8, Session 4.0.5, Security 7.0.8, and Servlet 6.1. Verify artifact availability and maintenance status when implementation starts; if necessary choose a maintained aligned patch set and record the final versions. Do not silently widen the migration to another minor generation.
- Keep the existing dependency-property model where sufficient. Do not import Boot dependency management across the entire Ignite parent. Limit Boot-specific dependency management to the Boot integrations if needed.
- Build and install the updated Ignite parent and matching artifacts before building extensions. The extensions resolve their parent through Maven repositories rather than directly from the sibling checkout. Keep Ignite core and its Spring adapter matched.
- Update core Spring dependencies and validate Spring XML, lifecycle, resource injection, and URI deployment. Preserve implementations that already compile and behave correctly.
- Preserve synchronous cache behavior and existing transaction contracts. Change production code only where compilation or behavior checks demonstrate incompatibility.
- Migrate the Spring Data repository factory and query implementation to `ValueExpressionDelegate`, replace removed expression parsing APIs with `ValueExpressionQueryRewriter`, replace removed repository-instantiation helpers with supported instantiation APIs, and adopt the moved property-path types. Preserve expression evaluation extensions, binding semantics, and quoted query text.
- Upgrade Spring Data itself rather than combining Data 3.5 with Framework 7. That combination references the removed `ListenableFuture` API.
- Select the migrated Ignite Data extension in both Boot integrations. Do not leave the release-coordinate property pointing at the older published extension. Distinguish Ignite's shared adapter artifact from Spring Data Commons.
- Upgrade both embedded and thin-client Boot autoconfiguration modules. Preserve their existing autoconfiguration registration and property contracts. Adjust the examples' JDBC autoconfiguration exclusion: remove it when unnecessary, or use the Boot 4 type and required module when necessary. Do not add a JDBC starter solely to retain an unnecessary exclusion.
- Align Session, Security, and Jakarta Servlet dependencies; remove the obsolete javax Servlet declaration. Preserve Java SE `javax.sql` and JCache `javax.cache` APIs.
- Align Jupiter with Spring 7's test integration where used. Retain existing JUnit 4 suites and ensure the configured test runner executes both styles as applicable.
- Keep Commons Logging aligned and remove obsolete `spring-jcl` from the target dependency graph and packaging. Verify effective dependencies and assembled artifacts, not only declared properties.
- Review other modules that consume the changed Spring dependencies, including AOP, cloud integrations, yardstick, ML, Hibernate, and geospatial modules. Validate affected production, test, and example paths without broad unrelated dependency modernization.
- Preserve existing public application configuration and behavior unless a verified upstream breaking change makes an adjustment unavoidable; document any required consumer migration.
- Target the new Spring 7 release line. Do not introduce reflection-based compatibility with Spring 6 or Boot 3 in the same artifacts.

## Testing Decisions

The primary seam is an application Spring context using the actual Ignite integration and real embedded nodes or thin clients. Extend existing integration suites rather than create a new cross-repository harness. Use the existing Boot context runner for conditional autoconfiguration and the Session HTTP/filter boundary for request/session behavior. These are necessary variants of the application boundary, not new production abstractions.

Tests should assert externally observable state, returned values, startup conditions, committed data, emitted session events, and resource cleanup. Avoid assertions about private helpers, exact internal call sequences, or replacement API names. Add focused lower-level query tests only when important parsing edge cases cannot be covered clearly through repository execution.

Acceptance checks:

1. **Core Spring and URI deployment:** existing Spring suite plus deployment coverage verifies XML loading, excluded-property handling, context startup/shutdown, resource injection, proxy handling, and deployed task execution. Exercise actual node/client lifecycle rather than only a plain string bean.
2. **Cache:** reuse embedded and thin-client cache-manager tests to verify annotation-driven cache hits, loader behavior, writes, eviction, clearing, and context cleanup with actual caches.
3. **Transactions:** reuse transaction-manager and cache-store listener tests to verify commit, rollback, supported propagation/suspension, cleanup after exceptions, and JDBC participation.
4. **Data:** reuse repository CRUD, query, compound-key, conversion, and expression suites with embedded and thin-client implementations. Verify declared and derived queries, quoted text, named/positional binding, evaluation-context extensions, pagination, sorting, and projections.
5. **Boot:** reuse `ApplicationContextRunner` coverage for property binding, custom-bean backoff, optional repository conditions, and missing optional classes. Run the examples and lifecycle coverage with the newly migrated Data extension and Boot 4 dependency graph.
6. **Session:** reuse indexed-session repository and HTTP configuration tests for both storage modes; exercise the servlet filter for creation/access, expiry/deletion, principal indexing, and listeners.
7. **Build and dependency acceptance:** compile production and tests, run the relevant suites on Java 17, verify nonzero expected test discovery, and inspect effective dependency graphs. Framework modules must use the selected aligned 7.x version; Data/Boot/Session/Security must use their compatible generation where present. No stale Spring JCL or Servlet 6.0 may remain in the target runtime graph.
8. **Artifact acceptance:** prove extensions resolve the intended freshly built parent, core, Spring adapter, and migrated Data artifact. Validate representative packaged startup. Check affected surrounding modules after the focused suites pass.
9. **Compatibility matrix:** add current-Ignite/Spring-7 coverage. Do not automatically pair Spring 7 with every historical Ignite release in the existing Cartesian test matrices.

Completion requires passing the applicable behavior and packaging checks with recorded versions, JDK, commands, and test counts. Any unavailable environment or unrelated baseline failure must be reported explicitly; compilation probes alone do not satisfy acceptance. If OSGi support is claimed for this release, bundle resolution requires a separate deployment check.

The user approved these existing test seams: Spring-context integration suites with real Ignite nodes/clients, Boot's context runner, and Session HTTP/filter tests.

## Out of Scope

- Converting Ignite into a Boot application or imposing Boot on standalone consumers.
- A repository-wide JDK upgrade or fixing unrelated JDK 27 removals.
- Supporting Spring 6 and 7, or Boot 3 and 4, within the same integration artifacts.
- Async/reactive cache retrieval, native-image/AOT support, Jackson modernization, or an Ignite major-version migration.
- General refactoring, new repository features, changes to persistence schemas or wire protocols, and unrelated extension modernization.
- Certification of historical Ignite releases or OSGi compatibility based only on Maven classpath tests.

## Further Notes

The [research plan](spring-7-upgrade-plan.md) contains the supporting source references and detailed compatibility findings. It is evidence and implementation guidance, not proof that the full upgrade has passed acceptance.

Observed probes compiled all six core Spring classes and all five cache classes unchanged against Framework 7.0.10, and all thirteen transaction classes against 7.0.9. A basic XML context smoke passed. These probes used cached Ignite snapshot artifacts. The reactor build stopped before Spring on JDK 27 because Ignite core calls the removed `Thread.stop()` API. No complete Data, Boot, Session, node-lifecycle, or full integration validation was performed during research.

No domain glossary, ADR convention, or agent tracker/label configuration was found in either checkout. The user selected local Markdown for this cross-repository specification. This document is the authoritative specification for the task and carries the local `ready-for-agent` status; no remote issue is required or has been created. This selection applies to this specification and does not change repository-wide tracker conventions.
