<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Spring 7 implementation results

Validation date: 2026-11-16. Migrated on 2026-12-02 to branch `IGNITE-29373` in both repositories; the original `IGNITE-0-Spring7` branches are retained.

## Delivered

- Ignite parent: Spring Framework 7.0.10, retaining Java 17.
- Extensions: Spring Data Commons 4.0.8, Boot 4.0.9, Session 4.0.5, Security 7.0.8, Servlet 6.1, and Session Jupiter 6.0.3.
- Migrated repository factory and expression/query APIs, preserving parsed value expressions through argument binding.
- Boot examples adjusted for modularized autoconfiguration; both Boot integrations back off without Spring Data and select the migrated Ignite Data artifact.
- Added regression coverage for expressions mixed with indexed parameters and quoted literals, missing optional Spring Data, HTTP session persistence/invalidation, and current-Ignite/current-Spring compatibility.
- Consumer guidance: `ignite-extensions/docs/spring-7-migration.md`.

Original implementation commits: Ignite `f0320328d8`; Ignite Extensions `a1de40d`, plus documentation license header `ba8f492`. The migration consolidates the implementation into one commit per repository under `IGNITE-29373` and includes the previously local research and specification files. Production and test sources are unchanged by this branch migration; the validation below describes the original implementation run.

## Validation

Validation used a temporary Temurin JDK 17.0.21 under `/tmp/ignite-spring7-jdk17/Contents/Home`; the system JDK configuration was not changed.

| Check | Result |
| --- | --- |
| Entire Ignite reactor, `mvn -B -ntp -DskipTests -Dcheckstyle.skip install` | Passed, including production/test compilation and packaging |
| Affected extension modules and examples, reactor `install` with tests | 331 tests; zero failures/errors/skips |
| `IgniteSpringTestSuite` | 134 tests; zero failures/errors; 3 existing skips |
| `IgniteUriDeploymentTestSuite` | 57 tests; zero failures/errors/skips |
| Current-Ignite/Spring-7 cache compatibility case | 1 test passed |
| Current-Ignite/Spring-7 transaction compatibility case | 1 test passed |
| Changed extension modules, Checkstyle check goal | Zero violations |
| Secondary affected extension production/test/example compilation | Passed |
| Resolved primary-integration dependency trees | Framework 7.0.10 consistently; no old Spring JCL or Servlet 6.0 |
| Production-JAR XML startup/cache/shutdown smoke | Passed |

The extension run selected Data and its examples, cache, transactions and examples, Session, and both Boot integrations and examples, with reactor prerequisites. It excluded the historical cache/transaction compatibility matrices using `-Dtest=*,!IgniteSpringCacheCompatibilityTest,!IgniteSpringTransactionsCompatibilityTest -Dsurefire.failIfNoSpecifiedTests=false`. Each newly added current-version matrix entry was separately executed through a temporary JUnit filter that asserted exactly one test ran. An initial Surefire parameter filter selected zero cases; that was not accepted as validation.

Core suites used `-Psurefire-fork-count-1` with `-Dtest=IgniteSpringTestSuite` or `-Dtest=IgniteUriDeploymentTestSuite` in the appropriate module. Peer-deployment fixtures were built before the successful Spring run. Earlier failures from an unforked JVM's missing module opens and absent peer-deployment fixtures were resolved through the existing build/profile setup; no unrelated production changes were made.

Secondary compilation covered AOP, cloud/AWS/Azure/GCE, yardstick, ML, Hibernate and geospatial integrations and their selected examples using reactor `test-compile`. External-service integration tests for those unrelated modules were not run. The full historical compatibility matrices and all unrelated workspace test suites were not run. OSGi, AOT, and native-image certification remain outside scope.

The packaged-runtime smoke used only built production JARs and copied runtime libraries, without test JARs or `target/classes`. It loaded an `IgniteSpringBean` through XML, started an isolated node, wrote/read a cache entry, closed the context, and verified that no nodes remained. It certifies this representative runtime path, not every binary distribution mode.

## Standards review

No actionable standards findings in either repository. The changes follow adjacent implementation conventions and reuse existing test seams. Similar additions in the two independent Boot modules and compatibility suites do not warrant a new shared abstraction.

Standards: **0 findings**; no documented-standard violations or material baseline smells identified.

## Specification review

No findings. The implementation matches the specification's dependency alignment, Data API migration, optional Boot behavior, Session integration, and focused compatibility coverage.

The review's initial request for explicit packaged-startup evidence was resolved by the successful production-JAR smoke. The final URI suite subsequently passed as well.

Specification: **0 findings**; no implementation discrepancy identified.

## Local execution evidence

Temporary logs are retained for inspection, but are not portable repository artifacts:

- `/tmp/ignite-spring7-all-core-build.log`
- `/tmp/ignite-spring7-extensions-full-tests.log`
- `/tmp/ignite-spring7-spring-tests.log`
- `/tmp/ignite-spring7-uri-tests.log`
- `/tmp/ignite-spring7-cache-compat-direct.log`
- `/tmp/ignite-spring7-tx-compat-direct.log`
- `/tmp/ignite-spring7-checkstyle.log`
- `/tmp/ignite-spring7-secondary-compile.log`
- `/tmp/ignite-spring7-dependencies.log`
- `/tmp/ignite-spring7-packaged-smoke.log`
- `/tmp/ignite-spring7-packaged-classpath.txt`
- `/tmp/PackagedSpring7Smoke.java`
